# PRD 0001: Observation-to-event detection

| Field | Value |
|---|---|
| Status | Accepted |
| Implementation | Complete |
| Owners | Justus Perillieux |
| Related ADRs | ADR-0001 |
| Last updated | 2026-12-11 |

Recorded retrospectively for the first public release; describes the library
as implemented.

## 1. Problem and context

Monitoring and stream-processing code repeatedly turns raw observations
(metrics, log records, sensor readings) into higher-level events: "the
temperature rose from warm to hot within five seconds", "this host failed
three checks in a minute". Done ad hoc, such detection mixes rule logic with
storage, clocks and a particular broker, is hard to test deterministically,
and tends to emit duplicates when a process restarts or several replicas run.

event-detection gives that code typed building blocks: bounded windows to
hold recent observations, predicates and sequence correlation to express
rules, detectors that keep a versioned checkpoint, an engine that evaluates
detectors with bounded parallelism and commits their state through
compare-and-swap, a store-backed deduplicator, and a publisher that hands
events to any [`messaging`](https://github.com/justusperillieux/messaging)
transport.

## 2. Users and use cases

- As a monitoring developer, I want to keep a bounded, ordered window of
  recent observations so that rules see a deterministic view of the recent
  past.
- As a rule author, I want to compose predicates and match ordered sequences
  with a maximum gap so that I can express multi-step conditions without a
  DSL.
- As a service developer, I want each detector to keep a versioned
  checkpoint so that detection resumes correctly after a restart and
  concurrent evaluators cannot overwrite each other's state.
- As an operator running replicas, I want deduplicated events so that the
  same detection is emitted at most once per TTL.
- As an integrator, I want detected events published through a
  transport-neutral port so that I can choose the broker.

## 3. Goals and non-goals

### Goals

- G1 Typed observations and events with validated metadata and copied
  attributes.
- G2 Bounded, deterministically ordered observation windows.
- G3 Composable predicates and gap-bounded sequence correlation.
- G4 Deterministic, bounded-parallel detector evaluation with versioned
  checkpoints and no partial writes when evaluation fails.
- G5 Store-backed deduplication with exact expiry semantics over the full
  representable time range.
- G6 Publication of event batches through `messaging.Publisher`.

### Non-goals

- NG1 A rule DSL, CEP query language or schema registry.
- NG2 Database drivers, durable stores or distributed transactions: adapters
  implement `state.Store`.
- NG3 Brokers or protocol adapters: they implement `messaging.Publisher`.
- NG4 Exactly-once publication or atomicity across detectors.
- NG5 Retries, scheduling, alert delivery, UI or product-specific schemas.
- NG6 Deep copies of generic values and payloads.

## 4. Functional requirements

| ID | Requirement | Priority |
|---|---|---|
| FR-EVTD-01 | `NewObservation` requires a non-empty ID and a non-zero time (`ErrInvalidObservation` otherwise), normalises the time to UTC and copies the attribute map (an empty map becomes nil). | MUST |
| FR-EVTD-02 | `NewEvent` requires a non-empty ID and detector ID and a non-zero time (`ErrInvalidEvent` otherwise), normalises the time to UTC and copies the attribute map. | MUST |
| FR-EVTD-03 | `window.New` requires a positive horizon and a positive limit. `Add` normalises the observation time to UTC, copies its attributes, keeps the items ordered by `(ObservedAt, ID)` regardless of insertion order, and keeps only the newest `limit` items in that order. | MUST |
| FR-EVTD-04 | `Window.Snapshot(now)` removes items older than `now - horizon` (an item exactly at the boundary stays) and returns copies with copied attributes; `Len(now)` equals `len(Snapshot(now))`. A window is safe for concurrent use. | MUST |
| FR-EVTD-05 | `rule.All` is true when every predicate is true and `rule.Any` when at least one is; both evaluate predicates in order and stop at the first deciding result. | MUST |
| FR-EVTD-06 | `rule.NewSequence` requires at least one step, a non-empty name and a non-nil predicate for every step, and a positive maximum gap; it copies the steps. | MUST |
| FR-EVTD-07 | `Sequence.Match` scans observations in order and matches the steps in order, allowing unrelated observations in between. An observation earlier than, or more than the maximum gap after, the last observation of a partial match drops that partial match. A later observation matching an earlier step can start or continue a newer partial match, including overlapping repetitions of a step. `Match` returns the first complete match with its observation IDs, or an unmatched result. | MUST |
| FR-EVTD-08 | A `Detector` has an ID and returns one `Decision` per evaluation. `DetectorFunc` adapts a function and returns `ErrInvalidDetector` when it has none. | MUST |
| FR-EVTD-09 | `NewEngine` requires at least one detector, a non-nil `State`, a positive `Parallelism`, and detectors that are non-nil (including typed nils) with non-empty, unique IDs; violations return `ErrInvalidEngine`. A nil `Clock` uses `time.Now`. | MUST |
| FR-EVTD-10 | `Engine.Evaluate` first loads each detector's checkpoint from key `detector/<ID>` (a missing key is version 0 with no data) and runs the detectors with at most `Parallelism` at once, each with its own copy of the observations, their attributes and the checkpoint bytes. A matched decision must form a valid event. If any load, detector or event validation fails, `Evaluate` returns the error and writes no checkpoint and no deduplication claim. | MUST |
| FR-EVTD-11 | After a successful first phase, `Evaluate` commits in detector-ID order: it compare-and-swaps every decision's `State` at the loaded version, matched or not. A matched decision becomes an event with the detector's ID, the clock's time in UTC, copied attributes and copied observation IDs. If a commit-stage operation fails, `Evaluate` returns the events committed so far together with the error (`ErrConflict` for a stale checkpoint). | MUST |
| FR-EVTD-12 | With a `Deduplicator`, each matched event claims the fingerprint `<len(detectorID)>:<detectorID>:<eventID>`, which cannot collide across different detector and event IDs; an unsuccessful claim suppresses the event. Without one, every matched decision emits. | MUST |
| FR-EVTD-13 | `Evaluate` returns events sorted by `(DetectorID, ID)`. | MUST |
| FR-EVTD-14 | Cancelling the context stops admission of further detectors and `Evaluate` returns an error matching the context's; several detector failures are joined in detector-ID order. | MUST |
| FR-EVTD-15 | A `state.Store` returns `ErrNotFound` for a missing key and compare-and-swaps atomically: version 0 creates a key, the current version updates it, and any other version returns `ErrConflict`. Each successful write increases the version by one. Stored and returned data never alias caller memory. | MUST |
| FR-EVTD-16 | `state.MemoryStore` implements FR-EVTD-15, is safe for concurrent use, rejects a write at the maximum version with `ErrConflict` without changing the record, and returns the context's error without changes when the context has ended, before or after taking its lock. | MUST |
| FR-EVTD-17 | `Deduplicator.Claim` requires a non-nil deduplicator and store, a positive TTL, a non-empty fingerprint and a non-zero time (`ErrInvalidDeduplicator` otherwise). It stores the expiry `now + TTL` under key `dedup/<fingerprint>` and returns true when no record exists or the stored expiry is not after `now`, and false otherwise. Concurrent claims of one fingerprint have at most one winner; after 64 conflicting attempts it returns `ErrConflict`. | MUST |
| FR-EVTD-18 | Expiries are stored as 12 bytes: big-endian signed 64-bit Unix seconds followed by big-endian unsigned 32-bit nanoseconds, preserving nanosecond precision outside the `UnixNano` range. Unix seconds from `math.MinInt64` to `math.MaxInt64 - (-(time.Time{}).Unix())` are supported; a claim time or expiry outside that range returns `ErrInvalidDeduplicator` without writing. | MUST |
| FR-EVTD-19 | A stored record with the wrong length, nanoseconds of one second or more, or seconds outside the supported range returns `ErrCorruptState` and is not overwritten. | MUST |
| FR-EVTD-20 | `NewEventPublisher` requires a non-nil publisher (including typed nils) and a non-empty subject without whitespace (`ErrInvalidPublisher` otherwise). | MUST |
| FR-EVTD-21 | `EventPublisher.Publish` returns the context's error even for an empty batch, validates every event (`ErrInvalidEvent`) before sending any, and then publishes the events in input order as envelopes on the configured subject, with the detection time in UTC and copied attributes and observation IDs. It checks the context before each event and stops at the first envelope or publisher error. | MUST |

## 5. Non-functional requirements

| ID | Requirement | Measure |
|---|---|---|
| NFR-EVTD-01 | `Engine.Evaluate`, `window.Window`, `state.MemoryStore` and `state.Deduplicator` are safe for concurrent use. | `go test -race -count=3 ./...` passes. |
| NFR-EVTD-02 | Results are deterministic: evaluation, commit and result order depend only on detector IDs, event IDs and observation times. | FR-EVTD-03, FR-EVTD-11 and FR-EVTD-13 tests. |
| NFR-EVTD-03 | Resources are bounded: windows by their limit, evaluation by `Parallelism`, deduplication contention by 64 attempts. | `TestWindowEvictsByAgeAndCount`, `TestEngineBoundsParallelDetectorEvaluation`, `TestDeduplicatorBoundsPersistentConflicts`, `FuzzWindowNeverExceedsLimitAndRemainsOrdered`. |
| NFR-EVTD-04 | Dependencies are limited to the standard library, `github.com/justusperillieux/concurrency` and `github.com/justusperillieux/messaging`; the module never depends on Grid or application modules. | `TestInternalModuleDependencyBoundary`, `go.mod`. |
| NFR-EVTD-05 | The library never logs; errors are sentinel values matched with `errors.Is`, and wrapped store, detector, publisher and context errors keep their identity. | Code review; error tests. |
| NFR-EVTD-06 | The module supports Go 1.25 and newer and carries no toolchain or replace directives or workspace files. | CI matrix `1.25.x`, `oldstable`, `stable`; `TestModuleCompatibilityContract`. |

## 6. API sketch

```go
package eventdetection

type Observation[T any] struct {
	ID         string
	ObservedAt time.Time
	Value      T
	Attributes map[string]string
}
func NewObservation[T any](id string, observedAt time.Time, value T, attributes map[string]string) (Observation[T], error)

type Event[T any] struct {
	ID             string
	DetectorID     string
	DetectedAt     time.Time
	Payload        T
	Attributes     map[string]string
	ObservationIDs []string
}
func NewEvent[T any](id, detectorID string, detectedAt time.Time, payload T, attributes map[string]string) (Event[T], error)

type Decision[T any] struct {
	Matched        bool
	EventID        string
	Payload        T
	Attributes     map[string]string
	ObservationIDs []string
	State          []byte
}
type Detector[I, O any] interface {
	ID() string
	Detect(context.Context, []Observation[I], state.Snapshot) (Decision[O], error)
}

type Options[I, O any] struct {
	Detectors    []Detector[I, O]
	State        state.Store
	Deduplicator *state.Deduplicator
	Parallelism  int
	Clock        func() time.Time
}
func NewEngine[I, O any](Options[I, O]) (*Engine[I, O], error)
func (*Engine[I, O]) Evaluate(context.Context, []Observation[I]) ([]Event[O], error)

func NewEventPublisher[T any](messaging.Publisher[Event[T]], string) (*EventPublisher[T], error)
func (*EventPublisher[T]) Publish(context.Context, []Event[T]) error

package window
func New[T any](horizon time.Duration, limit int) (*Window[T], error)

package rule
type Predicate[T any] func(eventdetection.Observation[T]) bool
func All[T any](...Predicate[T]) Predicate[T]
func Any[T any](...Predicate[T]) Predicate[T]
func NewSequence[T any](steps []Step[T], maxGap time.Duration) (Sequence[T], error)

package state
type Store interface {
	Load(context.Context, string) (Snapshot, error)
	CompareAndSwap(context.Context, string, uint64, []byte) (Snapshot, error)
}
func NewMemoryStore() *MemoryStore
func NewDeduplicator(store Store, ttl time.Duration) *Deduplicator
func (*Deduplicator) Claim(ctx context.Context, fingerprint string, now time.Time) (bool, error)
```

## 7. Acceptance criteria

| Criterion | Requirement(s) | Test(s) |
|---|---|---|
| Observation construction | FR-EVTD-01 | `TestNewObservationCopiesAttributesAndNormalizesTime`, `TestNewObservationRejectsInvalidMetadata` |
| Event construction | FR-EVTD-02 | `TestNewEventCopiesAttributesAndNormalizesTime`, `TestNewEventRejectsInvalidMetadata` |
| Window bounds, ordering and ownership | FR-EVTD-03 | `TestNewRejectsInvalidBounds`, `TestWindowOrdersByTimestampThenIdentity`, `TestWindowEvictsByAgeAndCount`, `TestWindowOwnsObservationAttributes`, `TestWindowNormalizesObservationTimeOnAdd`, `FuzzWindowNeverExceedsLimitAndRemainsOrdered` |
| Window eviction and concurrency | FR-EVTD-04 | `TestWindowEvictsByAgeAndCount`, `TestWindowKeepsObservationAtAgeBoundary`, `TestWindowSupportsConcurrentAccess` |
| Predicate composition | FR-EVTD-05 | `TestPredicatesCompose` |
| Sequence configuration | FR-EVTD-06 | `TestNewSequenceRejectsInvalidConfiguration` |
| Sequence matching | FR-EVTD-07 | `TestSequenceRequiresOrderAndMaximumGap`, `TestSequenceCanRestartFromARecentPartialMatch`, `TestSequenceRetainsOverlappingRepeatedPrefixes`, `TestSequenceIgnoresUnrelatedObservations` |
| Detectors | FR-EVTD-08 | `TestPublicPipelineIntegration`, `ExampleEngine` (see Q2) |
| Engine configuration | FR-EVTD-09 | `TestNewEngineRejectsInvalidConfiguration`, `TestNewEngineRejectsTypedNilDetector` |
| Evaluation without partial writes | FR-EVTD-10 | `TestEngineDoesNotPersistAnyDetectorWhenDetectionFails`, `TestEngineRejectsInvalidMatchedDecisionBeforePersisting`, `TestEngineIsolatesObservationMetadataFromDetectors`, `TestEngineIsolatesLoadedStateFromFailingDetector`, `TestEngineBoundsParallelDetectorEvaluation` |
| Checkpoint commit | FR-EVTD-11 | `TestEnginePersistsCheckpointsAndSuppressesDuplicateEvents`, `TestEnginePersistsUnmatchedDecisionState`, `TestEngineReturnsStateConflict`, `TestEngineSortsEventsByDetectorThenIdentity` |
| Engine deduplication | FR-EVTD-12 | `TestEnginePersistsCheckpointsAndSuppressesDuplicateEvents`, `TestEngineDeduplicationFingerprintsCannotCollideAcrossIdentifiers`, `TestPublicPipelineIntegration` |
| Result order | FR-EVTD-13 | `TestEngineSortsEventsByDetectorThenIdentity` |
| Cancellation | FR-EVTD-14 | `TestEngineStopsDetectorAdmissionOnCancellation` |
| Store contract | FR-EVTD-15 | `TestMemoryStoreCompareAndSwapVersionsAndCopiesData` |
| Memory store | FR-EVTD-16 | `TestMemoryStoreCompareAndSwapVersionsAndCopiesData`, `TestMemoryStoreHonorsCancellationWithoutMutation`, `TestMemoryStoreRejectsVersionOverflowWithoutMutation` |
| Claims | FR-EVTD-17 | `TestDeduplicatorAllowsExactlyOneConcurrentClaim`, `TestDeduplicatorReclaimsAtExactSubsecondExpiry`, `TestDeduplicatorRejectsInvalidConfigurationAndFingerprint`, `TestDeduplicatorBoundsPersistentConflicts` |
| Expiry encoding and range | FR-EVTD-18 | `TestDeduplicatorSupportsTimesOutsideUnixNanoRange`, `TestDeduplicatorSupportsExpiryAcrossUnixNanoBoundary`, `TestDeduplicatorSupportsMaximumTTL`, `TestDeduplicatorRejectsUnrepresentableExpiry`, `TestDeduplicatorAcceptsUnixSecondBounds`, `TestEncodeExpiryEnforcesRepresentableUnixSecondBounds` |
| Corrupt records | FR-EVTD-19 | `TestDeduplicatorRejectsCorruptState`, `TestDeduplicatorRejectsNonCanonicalNanoseconds`, `TestDeduplicatorRejectsUnrepresentablePersistedSecondsWithoutOverwrite` |
| Publisher configuration | FR-EVTD-20 | `TestNewEventPublisherRejectsInvalidConfiguration` |
| Publication | FR-EVTD-21 | `TestEventPublisherUsesConfiguredSubjectAndPreservesOrder`, `TestEventPublisherHonorsCancellationBeforeAndBetweenEvents`, `TestEventPublisherValidatesEntireBatchBeforePublishing`, `TestEventPublisherStopsAtFirstPublishError`, `TestEventPublisherCopiesEventMetadataAtBoundary`, `TestEventPublisherNormalizesDetectedTimeAtBoundary`, `TestPublicPipelineIntegration` |

## 8. Source references

- [`github.com/justusperillieux/concurrency`](https://github.com/justusperillieux/concurrency):
  `ParallelMap` bounds detector evaluation, returns results in input order
  and joins callback errors.
- [`github.com/justusperillieux/messaging`](https://github.com/justusperillieux/messaging):
  `Publisher` and `Envelope` for event publication.

## 9. Open questions

- Q1 The exported identifiers have no doc comments yet, although AGENTS.md
  requires every exported type and function to document its behaviour,
  errors, concurrency safety and cancellation. The README and this PRD are
  the reference until they are added.
- Q2 `DetectorFunc`'s `ErrInvalidDetector` for a missing callback has no
  dedicated test.
- Q3 `Evaluate` can commit some detectors and then fail; whether to offer a
  store port with a cross-key transaction is open and would need an ADR.
- Q4 There is no public conformance suite for `state.Store` implementations.
- Q5 The design decisions behind two-phase evaluation, the checkpoint and
  deduplication formats and the publication boundary are not yet recorded
  as ADRs.
