package eventdetection_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	eventdetection "github.com/justusperillieux/event-detection"
	"github.com/justusperillieux/event-detection/state"
)

func TestEngineSortsEventsByDetectorThenIdentity(t *testing.T) {
	detectors := []eventdetection.Detector[int, string]{
		eventdetection.DetectorFunc[int, string]{
			DetectorID: "z-detector",
			Run: func(context.Context, []eventdetection.Observation[int], state.Snapshot) (eventdetection.Decision[string], error) {
				return eventdetection.Decision[string]{Matched: true, EventID: "a-event", Payload: "z"}, nil
			},
		},
		eventdetection.DetectorFunc[int, string]{
			DetectorID: "a-detector",
			Run: func(context.Context, []eventdetection.Observation[int], state.Snapshot) (eventdetection.Decision[string], error) {
				return eventdetection.Decision[string]{Matched: true, EventID: "z-event", Payload: "a"}, nil
			},
		},
	}
	engine, err := eventdetection.NewEngine(eventdetection.Options[int, string]{
		Detectors:   detectors,
		State:       state.NewMemoryStore(),
		Parallelism: 2,
		Clock:       func() time.Time { return time.Unix(200, 0) },
	})
	if err != nil {
		t.Fatal(err)
	}

	events, err := engine.Evaluate(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 {
		t.Fatalf("Evaluate() returned %d events, want 2", len(events))
	}
	if events[0].DetectorID != "a-detector" || events[0].ID != "z-event" || events[1].DetectorID != "z-detector" || events[1].ID != "a-event" {
		t.Fatalf("Evaluate() events = %#v, want order [(a-detector,z-event) (z-detector,a-event)]", events)
	}
	for _, event := range events {
		if !event.DetectedAt.Equal(time.Unix(200, 0)) || event.DetectedAt.Location() != time.UTC {
			t.Fatalf("DetectedAt = %v, want 1970-01-01T00:03:20Z", event.DetectedAt)
		}
	}
}

func TestEnginePersistsCheckpointsAndSuppressesDuplicateEvents(t *testing.T) {
	store := state.NewMemoryStore()
	seenSnapshots := make([]state.Snapshot, 0, 2)
	detector := eventdetection.DetectorFunc[int, string]{
		DetectorID: "cpu",
		Run: func(_ context.Context, _ []eventdetection.Observation[int], snapshot state.Snapshot) (eventdetection.Decision[string], error) {
			seenSnapshots = append(seenSnapshots, snapshot)
			return eventdetection.Decision[string]{
				Matched: true,
				EventID: "hot-1",
				Payload: "hot",
				State:   []byte("checkpoint"),
			}, nil
		},
	}
	engine, err := eventdetection.NewEngine(eventdetection.Options[int, string]{
		Detectors:    []eventdetection.Detector[int, string]{detector},
		State:        store,
		Deduplicator: state.NewDeduplicator(store, time.Hour),
		Parallelism:  1,
		Clock:        func() time.Time { return time.Unix(200, 123) },
	})
	if err != nil {
		t.Fatal(err)
	}

	first, err := engine.Evaluate(context.Background(), nil)
	if err != nil || len(first) != 1 {
		t.Fatalf("first Evaluate() = (%#v, %v), want one event", first, err)
	}
	second, err := engine.Evaluate(context.Background(), nil)
	if err != nil || len(second) != 0 {
		t.Fatalf("second Evaluate() = (%#v, %v), want no duplicate event", second, err)
	}
	if len(seenSnapshots) != 2 || seenSnapshots[0].Version != 0 || seenSnapshots[1].Version != 1 || string(seenSnapshots[1].Data) != "checkpoint" {
		t.Fatalf("detector snapshots = %#v, want versions 0 then 1 with checkpoint", seenSnapshots)
	}
	persisted, err := store.Load(context.Background(), "detector/cpu")
	if err != nil {
		t.Fatal(err)
	}
	if persisted.Version != 2 || string(persisted.Data) != "checkpoint" {
		t.Fatalf("persisted snapshot = %#v, want version 2 with checkpoint", persisted)
	}
}

func TestEnginePersistsUnmatchedDecisionState(t *testing.T) {
	store := state.NewMemoryStore()
	detector := eventdetection.DetectorFunc[int, string]{
		DetectorID: "cpu",
		Run: func(context.Context, []eventdetection.Observation[int], state.Snapshot) (eventdetection.Decision[string], error) {
			return eventdetection.Decision[string]{State: []byte("scanned")}, nil
		},
	}
	engine := newTestEngine(t, []eventdetection.Detector[int, string]{detector}, store)

	events, err := engine.Evaluate(context.Background(), nil)
	if err != nil || len(events) != 0 {
		t.Fatalf("Evaluate() = (%#v, %v), want no events", events, err)
	}
	snapshot, err := store.Load(context.Background(), "detector/cpu")
	if err != nil || string(snapshot.Data) != "scanned" {
		t.Fatalf("Load() = (%#v, %v), want scanned checkpoint", snapshot, err)
	}
}

func TestEngineReturnsStateConflict(t *testing.T) {
	store := &conflictingStore{Store: state.NewMemoryStore()}
	detector := eventdetection.DetectorFunc[int, string]{
		DetectorID: "cpu",
		Run: func(context.Context, []eventdetection.Observation[int], state.Snapshot) (eventdetection.Decision[string], error) {
			return eventdetection.Decision[string]{State: []byte("checkpoint")}, nil
		},
	}
	engine := newTestEngine(t, []eventdetection.Detector[int, string]{detector}, store)

	_, err := engine.Evaluate(context.Background(), nil)
	if !errors.Is(err, eventdetection.ErrConflict) {
		t.Fatalf("Evaluate() error = %v, want %v", err, eventdetection.ErrConflict)
	}
}

func TestEngineDoesNotPersistAnyDetectorWhenDetectionFails(t *testing.T) {
	want := errors.New("detection failed")
	store := state.NewMemoryStore()
	detected := make(chan struct{})
	detectors := []eventdetection.Detector[int, string]{
		eventdetection.DetectorFunc[int, string]{
			DetectorID: "a-success",
			Run: func(context.Context, []eventdetection.Observation[int], state.Snapshot) (eventdetection.Decision[string], error) {
				close(detected)
				return eventdetection.Decision[string]{Matched: true, EventID: "event-1", Payload: "detected", State: []byte("must-not-persist")}, nil
			},
		},
		eventdetection.DetectorFunc[int, string]{
			DetectorID: "b-failure",
			Run: func(context.Context, []eventdetection.Observation[int], state.Snapshot) (eventdetection.Decision[string], error) {
				<-detected
				return eventdetection.Decision[string]{}, want
			},
		},
	}
	engine, err := eventdetection.NewEngine(eventdetection.Options[int, string]{
		Detectors:    detectors,
		State:        store,
		Deduplicator: state.NewDeduplicator(store, time.Hour),
		Parallelism:  2,
		Clock:        func() time.Time { return time.Unix(200, 0) },
	})
	if err != nil {
		t.Fatal(err)
	}

	_, err = engine.Evaluate(context.Background(), nil)
	if !errors.Is(err, want) {
		t.Fatalf("Evaluate() error = %v, want %v", err, want)
	}
	if _, err := store.Load(context.Background(), "detector/a-success"); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("successful detector checkpoint error = %v, want %v", err, state.ErrNotFound)
	}
	claimed, err := state.NewDeduplicator(store, time.Hour).Claim(context.Background(), "9:a-success:event-1", time.Unix(200, 0))
	if err != nil || !claimed {
		t.Fatalf("fresh deduplication claim = (%t, %v), want (true, nil)", claimed, err)
	}
}

func TestEngineStopsDetectorAdmissionOnCancellation(t *testing.T) {
	started := make(chan struct{})
	var calls atomic.Int32
	detectors := []eventdetection.Detector[int, string]{
		eventdetection.DetectorFunc[int, string]{
			DetectorID: "a-blocking",
			Run: func(ctx context.Context, _ []eventdetection.Observation[int], _ state.Snapshot) (eventdetection.Decision[string], error) {
				calls.Add(1)
				close(started)
				<-ctx.Done()
				return eventdetection.Decision[string]{}, context.Cause(ctx)
			},
		},
		eventdetection.DetectorFunc[int, string]{
			DetectorID: "b-never-started",
			Run: func(context.Context, []eventdetection.Observation[int], state.Snapshot) (eventdetection.Decision[string], error) {
				calls.Add(1)
				return eventdetection.Decision[string]{}, nil
			},
		},
	}
	engine := newTestEngine(t, detectors, state.NewMemoryStore())
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, err := engine.Evaluate(ctx, nil)
		result <- err
	}()

	waitForSignal(t, started)
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Evaluate() error = %v, want %v", err, context.Canceled)
		}
	case <-time.After(time.Second):
		t.Fatal("Evaluate() did not return after cancellation")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("detector calls = %d, want 1", got)
	}
}

func TestEngineBoundsParallelDetectorEvaluation(t *testing.T) {
	started := make(chan string, 3)
	release := make(chan struct{}, 3)
	detectors := make([]eventdetection.Detector[int, string], 0, 3)
	for _, identity := range []string{"a", "b", "c"} {
		detectors = append(detectors, eventdetection.DetectorFunc[int, string]{
			DetectorID: identity,
			Run: func(context.Context, []eventdetection.Observation[int], state.Snapshot) (eventdetection.Decision[string], error) {
				started <- identity
				<-release
				return eventdetection.Decision[string]{}, nil
			},
		})
	}
	engine, err := eventdetection.NewEngine(eventdetection.Options[int, string]{
		Detectors:   detectors,
		State:       state.NewMemoryStore(),
		Parallelism: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, err := engine.Evaluate(context.Background(), nil)
		result <- err
	}()

	waitForValue(t, started)
	waitForValue(t, started)
	select {
	case identity := <-started:
		t.Fatalf("detector %q started before a parallel slot was released", identity)
	case <-time.After(50 * time.Millisecond):
	}
	release <- struct{}{}
	waitForValue(t, started)
	release <- struct{}{}
	release <- struct{}{}
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Evaluate() did not return")
	}
}

func TestNewEngineRejectsInvalidConfiguration(t *testing.T) {
	validDetector := eventdetection.DetectorFunc[int, string]{
		DetectorID: "cpu",
		Run: func(context.Context, []eventdetection.Observation[int], state.Snapshot) (eventdetection.Decision[string], error) {
			return eventdetection.Decision[string]{}, nil
		},
	}
	emptyID := validDetector
	emptyID.DetectorID = ""
	var typedNilStore *state.MemoryStore
	tests := []struct {
		name    string
		options eventdetection.Options[int, string]
	}{
		{name: "no detectors", options: eventdetection.Options[int, string]{State: state.NewMemoryStore(), Parallelism: 1}},
		{name: "nil state", options: eventdetection.Options[int, string]{Detectors: []eventdetection.Detector[int, string]{validDetector}, Parallelism: 1}},
		{name: "typed nil state", options: eventdetection.Options[int, string]{Detectors: []eventdetection.Detector[int, string]{validDetector}, State: typedNilStore, Parallelism: 1}},
		{name: "zero parallelism", options: eventdetection.Options[int, string]{Detectors: []eventdetection.Detector[int, string]{validDetector}, State: state.NewMemoryStore()}},
		{name: "empty detector identity", options: eventdetection.Options[int, string]{Detectors: []eventdetection.Detector[int, string]{emptyID}, State: state.NewMemoryStore(), Parallelism: 1}},
		{name: "duplicate detector identity", options: eventdetection.Options[int, string]{Detectors: []eventdetection.Detector[int, string]{validDetector, validDetector}, State: state.NewMemoryStore(), Parallelism: 1}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			engine, err := eventdetection.NewEngine(test.options)
			if engine != nil || !errors.Is(err, eventdetection.ErrInvalidEngine) {
				t.Fatalf("NewEngine() = (%#v, %v), want (nil, %v)", engine, err, eventdetection.ErrInvalidEngine)
			}
		})
	}
}

func TestEngineRejectsInvalidMatchedDecisionBeforePersisting(t *testing.T) {
	for _, test := range []struct {
		name     string
		clock    func() time.Time
		decision eventdetection.Decision[string]
	}{
		{name: "empty event identity", clock: func() time.Time { return time.Unix(200, 0) }, decision: eventdetection.Decision[string]{Matched: true, Payload: "hot", State: []byte("must-not-persist")}},
		{name: "zero detection time", clock: func() time.Time { return time.Time{} }, decision: eventdetection.Decision[string]{Matched: true, EventID: "hot-1", Payload: "hot", State: []byte("must-not-persist")}},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := state.NewMemoryStore()
			detector := eventdetection.DetectorFunc[int, string]{
				DetectorID: "cpu",
				Run: func(context.Context, []eventdetection.Observation[int], state.Snapshot) (eventdetection.Decision[string], error) {
					return test.decision, nil
				},
			}
			engine, err := eventdetection.NewEngine(eventdetection.Options[int, string]{
				Detectors:   []eventdetection.Detector[int, string]{detector},
				State:       store,
				Parallelism: 1,
				Clock:       test.clock,
			})
			if err != nil {
				t.Fatal(err)
			}

			_, err = engine.Evaluate(context.Background(), nil)
			if !errors.Is(err, eventdetection.ErrInvalidEvent) {
				t.Fatalf("Evaluate() error = %v, want %v", err, eventdetection.ErrInvalidEvent)
			}
			if _, err := store.Load(context.Background(), "detector/cpu"); !errors.Is(err, state.ErrNotFound) {
				t.Fatalf("Load() after invalid decision error = %v, want %v", err, state.ErrNotFound)
			}
		})
	}
}

func TestEngineIsolatesObservationMetadataFromDetectors(t *testing.T) {
	input, err := eventdetection.NewObservation("observation-1", time.Unix(100, 0), 91, map[string]string{"host": "node-1"})
	if err != nil {
		t.Fatal(err)
	}
	observations := []eventdetection.Observation[int]{input}
	detectors := []eventdetection.Detector[int, string]{
		eventdetection.DetectorFunc[int, string]{
			DetectorID: "a-mutator",
			Run: func(_ context.Context, got []eventdetection.Observation[int], _ state.Snapshot) (eventdetection.Decision[string], error) {
				got[0].ID = "mutated"
				got[0].Attributes["host"] = "mutated"
				return eventdetection.Decision[string]{}, nil
			},
		},
		eventdetection.DetectorFunc[int, string]{
			DetectorID: "b-observer",
			Run: func(_ context.Context, got []eventdetection.Observation[int], _ state.Snapshot) (eventdetection.Decision[string], error) {
				if got[0].ID != "observation-1" || got[0].Attributes["host"] != "node-1" {
					return eventdetection.Decision[string]{}, errors.New("observation metadata leaked between detectors")
				}
				return eventdetection.Decision[string]{}, nil
			},
		},
	}
	engine, err := eventdetection.NewEngine(eventdetection.Options[int, string]{
		Detectors:   detectors,
		State:       state.NewMemoryStore(),
		Parallelism: 2,
		Clock:       func() time.Time { return time.Unix(200, 0) },
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := engine.Evaluate(context.Background(), observations); err != nil {
		t.Fatal(err)
	}
	if observations[0].ID != "observation-1" || observations[0].Attributes["host"] != "node-1" {
		t.Fatalf("caller observation = %#v, want unchanged metadata", observations[0])
	}
}

func TestEngineIsolatesLoadedStateFromFailingDetector(t *testing.T) {
	want := errors.New("detection failed")
	store := &aliasingStore{snapshot: state.Snapshot{Key: "detector/cpu", Version: 1, Data: []byte("checkpoint")}}
	detector := eventdetection.DetectorFunc[int, string]{
		DetectorID: "cpu",
		Run: func(_ context.Context, _ []eventdetection.Observation[int], snapshot state.Snapshot) (eventdetection.Decision[string], error) {
			snapshot.Data[0] = 'X'
			return eventdetection.Decision[string]{}, want
		},
	}
	engine := newTestEngine(t, []eventdetection.Detector[int, string]{detector}, store)

	_, err := engine.Evaluate(context.Background(), nil)
	if !errors.Is(err, want) {
		t.Fatalf("Evaluate() error = %v, want %v", err, want)
	}
	if got := string(store.snapshot.Data); got != "checkpoint" {
		t.Fatalf("stored checkpoint = %q, want checkpoint", got)
	}
}

func TestEngineDeduplicationFingerprintsCannotCollideAcrossIdentifiers(t *testing.T) {
	store := state.NewMemoryStore()
	detectors := []eventdetection.Detector[int, string]{
		fixedEventDetector("a/b", "c"),
		fixedEventDetector("a", "b/c"),
	}
	engine, err := eventdetection.NewEngine(eventdetection.Options[int, string]{
		Detectors:    detectors,
		State:        store,
		Deduplicator: state.NewDeduplicator(store, time.Hour),
		Parallelism:  2,
		Clock:        func() time.Time { return time.Unix(200, 0) },
	})
	if err != nil {
		t.Fatal(err)
	}

	events, err := engine.Evaluate(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 {
		t.Fatalf("Evaluate() returned %d events, want 2 distinct claims", len(events))
	}
}

func TestNewEngineRejectsTypedNilDetector(t *testing.T) {
	var detector *pointerDetector
	engine, err := eventdetection.NewEngine(eventdetection.Options[int, string]{
		Detectors:   []eventdetection.Detector[int, string]{detector},
		State:       state.NewMemoryStore(),
		Parallelism: 1,
	})
	if engine != nil || !errors.Is(err, eventdetection.ErrInvalidEngine) {
		t.Fatalf("NewEngine() = (%#v, %v), want (nil, %v)", engine, err, eventdetection.ErrInvalidEngine)
	}
}

type conflictingStore struct {
	state.Store
}

func (store *conflictingStore) CompareAndSwap(ctx context.Context, key string, version uint64, data []byte) (state.Snapshot, error) {
	if strings.HasPrefix(key, "detector/") {
		return state.Snapshot{}, state.ErrConflict
	}
	return store.Store.CompareAndSwap(ctx, key, version, data)
}

type aliasingStore struct {
	snapshot state.Snapshot
}

func (store *aliasingStore) Load(context.Context, string) (state.Snapshot, error) {
	return store.snapshot, nil
}

func (store *aliasingStore) CompareAndSwap(context.Context, string, uint64, []byte) (state.Snapshot, error) {
	return state.Snapshot{}, errors.New("CompareAndSwap must not be called")
}

type pointerDetector struct{}

func (*pointerDetector) ID() string {
	return "typed-nil"
}

func (*pointerDetector) Detect(context.Context, []eventdetection.Observation[int], state.Snapshot) (eventdetection.Decision[string], error) {
	return eventdetection.Decision[string]{}, nil
}

func fixedEventDetector(detectorID, eventID string) eventdetection.Detector[int, string] {
	return eventdetection.DetectorFunc[int, string]{
		DetectorID: detectorID,
		Run: func(context.Context, []eventdetection.Observation[int], state.Snapshot) (eventdetection.Decision[string], error) {
			return eventdetection.Decision[string]{Matched: true, EventID: eventID, Payload: "detected"}, nil
		},
	}
}

func newTestEngine(t *testing.T, detectors []eventdetection.Detector[int, string], store state.Store) *eventdetection.Engine[int, string] {
	t.Helper()
	engine, err := eventdetection.NewEngine(eventdetection.Options[int, string]{
		Detectors:   detectors,
		State:       store,
		Parallelism: 1,
		Clock:       func() time.Time { return time.Unix(200, 0) },
	})
	if err != nil {
		t.Fatal(err)
	}
	return engine
}

func waitForSignal(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for signal")
	}
}

func waitForValue[T any](t *testing.T, values <-chan T) T {
	t.Helper()
	select {
	case value := <-values:
		return value
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for value")
		var zero T
		return zero
	}
}
