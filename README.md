# event-detection

`event-detection` is a typed, transport-neutral Go toolkit for turning
observations into events. It provides bounded count-and-time windows,
composable predicates, ordered sequence correlation, versioned detector
checkpoints, store-backed deduplication, bounded parallel evaluation, and
publication through the
[`messaging`](https://github.com/justusperillieux/messaging) ports. It is for
authors of monitoring, alerting and stream-processing code who want
detection logic that is deterministic, testable and independent of any one
database or broker.

## Features

- `Observation[T]` and `Event[T]` with validated identities and times,
  UTC normalisation and copied attribute maps.
- `window.Window[T]`: a synchronized window bounded by a time horizon and
  an item count, ordered by `(ObservedAt, ID)`.
- `rule.Predicate[T]` with `All` and `Any`, and `rule.Sequence[T]` for
  ordered, gap-bounded correlation of named steps.
- `Engine[I, O]`: evaluates detectors with bounded parallelism and commits
  their checkpoints through compare-and-swap, in a deterministic order.
- `state.Store`, a two-operation compare-and-swap port, with
  `state.MemoryStore` as the reference implementation and
  `state.Deduplicator` for TTL-bounded, at-most-one-winner claims.
- `EventPublisher[T]`: publishes event batches as `messaging` envelopes on
  one subject.

## Installation

```sh
go get github.com/justusperillieux/event-detection@v0.1.0
```

Requires Go 1.25 or newer. The only dependencies outside the standard
library are:

- [`github.com/justusperillieux/concurrency`](https://github.com/justusperillieux/concurrency)
  for bounded detector evaluation;
- [`github.com/justusperillieux/messaging`](https://github.com/justusperillieux/messaging)
  for the publication port and envelopes.

## Quick start

The root package is generic over both observation values and event
payloads; rules, storage and transport stay replaceable. A runnable version
is [`ExampleEngine`](example_test.go).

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
			EventID:        "node-1-temperature-rise",
			Payload:        "hot",
			Attributes:     map[string]string{"host": "node-1"},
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

`messagePublisher` implements `messaging.Publisher[eventdetection.Event[string]]`;
it can be an in-memory broker, a transport adapter, or an application
decorator.

### Observations and events

`Observation[T]` records an identity, observation time, typed value and
string attributes. `Event[T]` records an event identity, detector identity,
detection time, typed payload, attributes and the observations that
contributed to it.

Use `NewObservation` and `NewEvent` instead of struct literals at trust
boundaries. Both require non-empty identities and non-zero times, normalise
times to UTC and copy attribute maps. Generic values and payloads follow
normal Go value semantics; pointer, map and slice contents inside `T` are
not deep-copied.

### Bounded windows

`window.Window[T]` is a synchronized observation window bounded by both a
positive time horizon and a positive item count:

```go
recent, err := window.New[Metric](5*time.Minute, 1_000)
if err != nil {
	return err
}
recent.Add(observation)
snapshot := recent.Snapshot(time.Now())
```

Observations are ordered by `(ObservedAt, ID)`, independent of insertion
order. Count eviction keeps the newest entries in that order. Time eviction
removes entries older than `now - horizon`; an entry exactly on the boundary
remains. `Add` and `Snapshot` copy attribute maps, so callers cannot change
the window through shared metadata; generic values are still shallow Go
copies. `Snapshot` evicts and therefore takes an exclusive lock; `Len(now)`
equals `len(Snapshot(now))` and also evicts.

### Predicates and correlation

`rule.Predicate[T]` is a typed observation predicate. `rule.All` and
`rule.Any` compose predicates without introducing a DSL.

`rule.Sequence[T]` matches named steps in input order with a positive
maximum gap between consecutive matched observations. Unrelated
observations may occur between steps. A temporal regression or an excessive
gap drops the partial match, and a newer observation matching the first
step can restart it. `Match` returns the first complete sequence and its
observation IDs.

Pass observations in non-decreasing time order; `window.Snapshot` already
provides it. A `Sequence` is immutable after construction and safe to reuse
concurrently when its predicates are.

### State and deduplication

The `state.Store` port has two operations:

```go
type Store interface {
	Load(context.Context, string) (state.Snapshot, error)
	CompareAndSwap(context.Context, string, uint64, []byte) (state.Snapshot, error)
}
```

An implementation returns `state.ErrNotFound` for a missing key and
performs `CompareAndSwap` atomically against the expected version (0 for a
new key); a stale version returns `state.ErrConflict`. Versions increase
monotonically per key, and stored and returned byte slices never alias
caller-owned memory.

`state.MemoryStore` is the synchronized reference implementation. It is
useful for tests and process-local composition but is not durable across
restarts; production adapters implement the same port on a transactional
database or another durable compare-and-swap store.

`state.Deduplicator` uses the store, not a cache, to claim a fingerprint for
a positive TTL. Expiries are stored in one canonical 12-byte form: signed
64-bit Unix seconds followed by unsigned 32-bit nanoseconds. This keeps
nanosecond precision before 1678 and after 2262 instead of relying on
`time.Time.UnixNano`'s limited range. An entry can be reclaimed exactly at
its expiry, and concurrent callers get at most one winner.

The supported Unix-second range is `math.MinInt64` through
`math.MaxInt64 - (-(time.Time{}).Unix())`, the largest upper bound that can
be shifted to `time.Time`'s internal epoch without overflow. A claim time or
TTL that exceeds this range returns `state.ErrInvalidDeduplicator` without
writing. Malformed lengths, non-canonical nanoseconds and persisted
timestamps outside the range return `state.ErrCorruptState` without
overwriting the record. Persistent compare-and-swap contention returns
`state.ErrConflict` after a bounded number of attempts.

### Detector engine

Each `Detector[I, O]` has a unique, non-empty ID and receives the
observations plus its latest versioned checkpoint. It returns one
`Decision[O]`, which may update the checkpoint with or without emitting an
event.

`Engine.Evaluate` has two phases:

1. Detectors are sorted by ID, then loaded and evaluated with at most
   `Parallelism` callbacks at once. Each detector receives its own
   observation slice, copied attributes and copied checkpoint bytes. If any
   load, detector or event validation fails, `Evaluate` returns without
   writing any checkpoint or deduplication claim.
2. Successful decisions are committed in detector-ID order. Every
   checkpoint uses compare-and-swap, including unmatched decisions. Matched
   events optionally claim deduplication and are returned in
   `(DetectorID, ID)` order.

The deduplicator is optional: without one, every matched decision emits.
With one, fingerprints are scoped unambiguously by detector ID and event ID.

Store and deduplication calls are independent operations, because the
neutral ports have no cross-key transaction. If a commit-stage operation
fails after earlier detectors committed, `Evaluate` returns the events
committed before the error together with the error, so callers must inspect
both. Retrying is safe at the checkpoint and deduplication boundaries, but
the library does not claim multi-detector atomicity or exactly-once
publication.

### Event publication

`EventPublisher[T]` converts events to `messaging` envelopes on one
configured subject without whitespace. `Publish`:

- returns the context error, even for an empty batch;
- validates the entire batch before sending anything;
- sends events sequentially in input order;
- copies event attributes and observation IDs at the envelope boundary;
- stops at the first envelope or publisher error.

The underlying messaging publisher owns delivery guarantees, retries,
persistence and back-pressure. Checkpoint commits and publication are not
one transaction.

## Packages

| Package | Import path | Purpose |
|---|---|---|
| `eventdetection` | `github.com/justusperillieux/event-detection` | Observations, events, detectors, the engine, the publisher and errors. |
| `window` | `github.com/justusperillieux/event-detection/window` | Bounded observation windows. |
| `rule` | `github.com/justusperillieux/event-detection/rule` | Predicates and sequence correlation. |
| `state` | `github.com/justusperillieux/event-detection/state` | Checkpoint store port, in-memory store and deduplicator. |

## Design and guarantees

- **Concurrency.** `Engine.Evaluate`, `window.Window`, `state.MemoryStore`
  and `state.Deduplicator` are safe for concurrent use. Detector
  implementations, values reachable through observations and a custom
  `Clock` must be safe for the concurrency the application permits.
- **Cancellation.** Cancelling the context stops admission of further
  detectors; admitted detectors must honour their context to stop promptly.
  Store, deduplicator and publisher operations check the context before
  acting.
- **Errors.** Sentinel errors are matched with `errors.Is`:

  | Error | Meaning |
  | --- | --- |
  | `ErrInvalidObservation` | An observation has an empty identity or zero time. |
  | `ErrInvalidEvent` | An event has an empty identity, empty detector identity or zero time. |
  | `ErrInvalidEngine` | Detectors, state, identities, uniqueness or parallelism are invalid. |
  | `ErrInvalidDetector` | A `DetectorFunc` has no callback. |
  | `ErrInvalidPublisher` | The messaging publisher or subject is invalid. |
  | `ErrConflict` | Alias of `state.ErrConflict`. |
  | `state.ErrNotFound` | A state key does not exist. |
  | `state.ErrConflict` | Compare-and-swap saw a stale version or exhausted bounded contention. |
  | `state.ErrInvalidDeduplicator` | A claim has invalid configuration or input, or an unrepresentable expiry. |
  | `state.ErrCorruptState` | A persisted deduplication record is malformed. |

  Store, detector, publisher and context errors are returned without losing
  their `errors.Is` identity; several detector failures are joined in
  detector-ID order. The library never logs.
- **Not provided.** A rule DSL, CEP query language or schema registry;
  database drivers or distributed transactions; brokers or protocol
  adapters; exactly-once publication; retries, scheduling, alert delivery
  or UI; deep copies of generic values. These belong in adapters or
  higher-level packages built on these contracts.
- **Stability.** The module is `v0.x`: minor releases may break the API.
  Every break is listed in the [changelog](CHANGELOG.md).

## Documentation

- API reference: [pkg.go.dev/github.com/justusperillieux/event-detection](https://pkg.go.dev/github.com/justusperillieux/event-detection)
- Requirements and design decisions: [docs/](docs/README.md)

## Contributing

Contributions go through pull requests; nothing is pushed to `main`
directly. Read [AGENTS.md](AGENTS.md) first: it describes the docs-first
process (PRDs and ADRs), the public API rules, and the checks to run before
opening a pull request.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
