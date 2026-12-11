# go-event-detection

`go-event-detection` is a typed, transport-neutral toolkit for turning observations into events. It provides deterministic count-and-time windows, composable predicates, ordered correlation, versioned detector checkpoints, atomic deduplication, bounded parallel evaluation, and publication through `go-messaging`.

The module is private, independent of Grid, and requires Go 1.22 or newer.

## Installation

Configure private-module access using your normal GitHub credential flow, then install the tagged module:

```bash
go env -w GOPRIVATE='github.com/justusschock/*'
go env -w GONOSUMDB='github.com/justusschock/*'
go get github.com/justusperillieux/event-detection@v0.2.0
```

The only non-standard-library dependencies are:

- [`github.com/justusperillieux/concurrency`](https://github.com/justusperillieux/concurrency) `v0.2.0` for bounded detector evaluation;
- [`github.com/justusperillieux/messaging`](https://github.com/justusperillieux/messaging) `v0.2.0` for the publication port and envelopes.

## End-to-end example

The root package is generic over both observation values and event payloads. Rules, storage, and transport remain replaceable:

```go
base := time.Now().UTC()
warm, err := eventdetection.NewObservation("warm-1", base, 75, map[string]string{"host": "node-1"})
if err != nil {
	return err
}
hot, err := eventdetection.NewObservation("hot-1", base.Add(2*time.Second), 95, map[string]string{"host": "node-1"})
if err != nil {
	return err
}

sequence, err := rule.NewSequence([]rule.Step[int]{
	{
		Name: "warm",
		Predicate: func(observation eventdetection.Observation[int]) bool {
			return observation.Value >= 70 && observation.Value < 90
		},
	},
	{
		Name: "hot",
		Predicate: func(observation eventdetection.Observation[int]) bool {
			return observation.Value >= 90
		},
	},
}, 5*time.Second)
if err != nil {
	return err
}

detector := eventdetection.DetectorFunc[int, string]{
	DetectorID: "temperature-rise",
	Run: func(
		ctx context.Context,
		observations []eventdetection.Observation[int],
		checkpoint state.Snapshot,
	) (eventdetection.Decision[string], error) {
		match := sequence.Match(observations)
		return eventdetection.Decision[string]{
			Matched:        match.Matched,
			EventID:       "node-1-temperature-rise",
			Payload:       "hot",
			Attributes:    map[string]string{"host": "node-1"},
			ObservationIDs: match.ObservationIDs,
			State:          []byte("evaluated"),
		}, nil
	},
}

store := state.NewMemoryStore()
engine, err := eventdetection.NewEngine(eventdetection.Options[int, string]{
	Detectors:    []eventdetection.Detector[int, string]{detector},
	State:        store,
	Deduplicator: state.NewDeduplicator(store, time.Hour),
	Parallelism:  4,
})
if err != nil {
	return err
}

events, err := engine.Evaluate(ctx, []eventdetection.Observation[int]{warm, hot})
if err != nil {
	return err
}

publisher, err := eventdetection.NewEventPublisher[string](messagePublisher, "detections.temperature.v1")
if err != nil {
	return err
}
return publisher.Publish(ctx, events)
```

`messagePublisher` implements `messaging.Publisher[eventdetection.Event[string]]`; it can be an in-memory broker, a transport adapter, or an application decorator.

## Observations and events

`Observation[T]` records an identity, observation time, typed value, and string attributes. `Event[T]` records an event identity, detector identity, detection time, typed payload, attributes, and the observations that contributed to it.

Use `NewObservation` and `NewEvent` instead of struct literals at trust boundaries. Both constructors require non-empty identities and non-zero times, normalize times to UTC, and copy attribute maps. Generic values and payloads follow normal Go value semantics; pointer, map, and slice contents inside `T` are not deep-copied.

## Bounded windows

`window.Window[T]` is a synchronized observation window bounded by both a positive time horizon and a positive item count:

```go
recent, err := window.New[Metric](5*time.Minute, 1_000)
if err != nil {
	return err
}
recent.Add(observation)
snapshot := recent.Snapshot(time.Now())
```

Observations are ordered by `(ObservedAt, ID)`, independent of insertion order. Count eviction retains the newest entries in that order. Time eviction removes entries older than `now-horizon`; an entry exactly on the boundary remains. `Add` and `Snapshot` copy observation attribute maps so callers cannot mutate the window through shared metadata. Generic values still use shallow Go copies.

`Snapshot` performs eviction and therefore takes an exclusive lock. `Len(now)` is equivalent to `len(Snapshot(now))` and also evicts expired entries.

## Predicates and correlation

`rule.Predicate[T]` is a typed observation predicate. `rule.All` and `rule.Any` compose predicates without introducing a DSL.

`rule.Sequence[T]` matches named steps in input order with a positive maximum gap between consecutive matched observations. Unrelated observations may occur between steps. A temporal regression or an excessive gap resets the partial match, and a newer observation matching the first step can restart it. `Match` returns the first complete sequence and its observation IDs.

Pass observations in nondecreasing timestamp order—`window.Snapshot` already provides that ordering. Sequence instances are immutable after construction and safe to reuse concurrently when their predicate functions are safe.

## State and deduplication

The `state.Store` port contains two operations:

```go
type Store interface {
	Load(context.Context, string) (state.Snapshot, error)
	CompareAndSwap(context.Context, string, uint64, []byte) (state.Snapshot, error)
}
```

An implementation must return `state.ErrNotFound` for a missing key and perform `CompareAndSwap` atomically against the expected version. A stale version returns `state.ErrConflict`. Stored and returned byte slices must not alias caller-owned memory. Versions are monotonically increasing per key.

`state.MemoryStore` is the synchronized reference implementation. It is useful for tests and process-local composition, but it is not durable across process restarts. Production adapters can implement the same port using a transactional database or another durable compare-and-swap store.

`state.Deduplicator` uses the store—not a cache—to claim a fingerprint for a positive TTL. Expiries use one canonical 12-byte representation: signed 64-bit Unix seconds followed by unsigned 32-bit nanoseconds. This preserves nanosecond precision before 1678 and after 2262 instead of relying on `time.Time.UnixNano`'s limited range. An entry is reclaimable exactly at expiry, and concurrent callers get at most one winner.

The supported Unix-second range is `math.MinInt64` through `math.MaxInt64 - (-(time.Time{}).Unix())`, the largest upper bound that can be shifted to `time.Time`'s internal epoch without overflow. A claim time or positive TTL that exceeds this range returns `state.ErrInvalidDeduplicator` without writing. Malformed lengths, non-canonical nanoseconds, and persisted timestamps outside this range return `state.ErrCorruptState` without overwriting the record. Persistent compare-and-swap contention is bounded before returning `state.ErrConflict`.

## Detector engine

Each `Detector[I,O]` has a unique, non-empty ID and receives observations plus its latest versioned checkpoint. It returns one `Decision[O]`, which may update checkpoint state with or without emitting an event.

`Engine.Evaluate` has two phases:

1. Detectors are sorted by ID, then loaded and evaluated with at most `Parallelism` callbacks running at once through `go-concurrency`. Each detector receives its own observation slice, copied attributes, and copied checkpoint bytes. If any load, detector, or event-validation operation fails, evaluation returns without writing any detector checkpoint or deduplication claim.
2. Successful decisions are committed in detector-ID order. Every checkpoint uses compare-and-swap, including unmatched decisions. Matched events optionally claim deduplication and are returned in `(DetectorID, ID)` order.

The deduplicator is optional. When it is nil, every matched decision emits. When it is present, the engine scopes fingerprints unambiguously by detector ID and event ID.

Store and deduplication calls are independent operations because the neutral ports do not require a cross-key transaction. If a commit-stage operation fails after earlier detectors committed, `Evaluate` returns the events already committed before that error together with the error. Callers must inspect both return values. Retrying is safe at the checkpoint and deduplication boundaries, but the library does not claim multi-detector atomicity or exactly-once publication.

`Evaluate` may be called concurrently. Detector implementations, generic values reachable through observations, and a custom `Clock` must be safe for the concurrency their application permits. Cancellation stops further detector admission through `go-concurrency`; admitted detectors must honor their context to stop promptly.

## Event publication

`EventPublisher[T]` converts events to `go-messaging` envelopes on one configured, non-whitespace subject. `Publish`:

- returns context cancellation even for an empty batch;
- validates the entire event batch before sending anything;
- sends events sequentially in input order;
- copies event attributes and observation IDs at the envelope boundary; and
- stops at the first envelope or publisher error.

The underlying messaging publisher owns delivery guarantees, retries, persistence, and backpressure. This package does not combine checkpoint commits with transport publication in one transaction.

## Errors

Stable errors support `errors.Is`:

| Error | Meaning |
| --- | --- |
| `ErrInvalidObservation` | An observation has an empty identity or zero time. |
| `ErrInvalidEvent` | An event has an empty identity, empty detector identity, or zero time. |
| `ErrInvalidEngine` | Detectors, state, identities, uniqueness, or parallelism are invalid. |
| `ErrInvalidDetector` | A `DetectorFunc` has no callback. |
| `ErrInvalidPublisher` | The messaging publisher or subject is invalid. |
| `ErrConflict` | Alias of `state.ErrConflict` for checkpoint compatibility. |
| `state.ErrNotFound` | A state key does not exist. |
| `state.ErrConflict` | Compare-and-swap observed a stale version or exhausted bounded contention. |
| `state.ErrInvalidDeduplicator` | A deduplication claim has invalid configuration, input, or an unrepresentable expiry. |
| `state.ErrCorruptState` | A persisted deduplication record is malformed. |

Store, detector, publisher, and context errors are returned without losing their `errors.Is` identity. Multiple detector callback failures may be joined by `go-concurrency`.

## Non-goals

This module deliberately does not provide:

- a rule DSL, CEP query language, or schema registry;
- database drivers or distributed state transactions;
- transport brokers or protocol adapters;
- exactly-once event publication;
- retries, scheduling, alert delivery, UI, or product-specific schemas;
- deep copying of arbitrary generic values and payloads.

Those concerns belong in adapters or higher-level repositories built on these contracts.

## Development

Run the complete local verification suite with private-module access configured:

```bash
gofmt -w *.go rule/*.go state/*.go window/*.go
go vet ./...
go test -race ./...
go test ./window -run '^$' -fuzz '^FuzzWindowNeverExceedsLimitAndRemainsOrdered$' -fuzztime=10s
pre-commit run --all-files
```

Local implementation plans below `docs/` and local reports below `.superpowers/` are intentionally excluded from Git.

GitHub Actions runs module verification, vet, examples, unit and integration tests, and race tests on Go 1.22.x through 1.26.x. Private dependencies are resolved with the repository's `GO_MODULES_TOKEN` Actions secret.

## License

Apache License 2.0. See [LICENSE](LICENSE).
