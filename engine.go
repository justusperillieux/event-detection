package eventdetection

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"strconv"
	"time"

	"github.com/justusschock/go-concurrency"
	"github.com/justusschock/go-event-detection/state"
)

type Options[I, O any] struct {
	Detectors    []Detector[I, O]
	State        state.Store
	Deduplicator *state.Deduplicator
	Parallelism  int
	Clock        func() time.Time
}

type Engine[I, O any] struct {
	detectors    []Detector[I, O]
	state        state.Store
	deduplicator *state.Deduplicator
	parallelism  int
	clock        func() time.Time
}

func NewEngine[I, O any](options Options[I, O]) (*Engine[I, O], error) {
	if len(options.Detectors) == 0 || options.State == nil || options.Parallelism <= 0 {
		return nil, ErrInvalidEngine
	}
	identities := make(map[string]struct{}, len(options.Detectors))
	for _, detector := range options.Detectors {
		if isNilDetector(detector) || detector.ID() == "" {
			return nil, ErrInvalidEngine
		}
		if _, duplicate := identities[detector.ID()]; duplicate {
			return nil, ErrInvalidEngine
		}
		identities[detector.ID()] = struct{}{}
	}
	clock := options.Clock
	if clock == nil {
		clock = time.Now
	}
	detectors := append([]Detector[I, O](nil), options.Detectors...)
	sort.Slice(detectors, func(left, right int) bool {
		return detectors[left].ID() < detectors[right].ID()
	})
	return &Engine[I, O]{
		detectors:    detectors,
		state:        options.State,
		deduplicator: options.Deduplicator,
		parallelism:  options.Parallelism,
		clock:        clock,
	}, nil
}

func (engine *Engine[I, O]) Evaluate(ctx context.Context, observations []Observation[I]) ([]Event[O], error) {
	detections, err := concurrency.ParallelMap(ctx, engine.detectors, engine.parallelism, func(ctx context.Context, detector Detector[I, O]) (detection[O], error) {
		return engine.detect(ctx, detector, observations)
	})
	if err != nil {
		return nil, err
	}

	events := make([]Event[O], 0, len(detections))
	for _, detection := range detections {
		if _, err := engine.state.CompareAndSwap(ctx, detection.key, detection.version, detection.state); err != nil {
			return events, err
		}
		if !detection.matched {
			continue
		}
		if engine.deduplicator != nil {
			claimed, err := engine.deduplicator.Claim(ctx, eventFingerprint(detection.detectorID, detection.event.ID), detection.detectedAt)
			if err != nil {
				return events, err
			}
			if !claimed {
				continue
			}
		}
		events = append(events, detection.event)
	}
	sort.Slice(events, func(left, right int) bool {
		if events[left].DetectorID == events[right].DetectorID {
			return events[left].ID < events[right].ID
		}
		return events[left].DetectorID < events[right].DetectorID
	})
	return events, nil
}

type detection[T any] struct {
	key        string
	detectorID string
	version    uint64
	state      []byte
	matched    bool
	detectedAt time.Time
	event      Event[T]
}

func (engine *Engine[I, O]) detect(ctx context.Context, detector Detector[I, O], observations []Observation[I]) (detection[O], error) {
	key := "detector/" + detector.ID()
	snapshot, err := engine.state.Load(ctx, key)
	if errors.Is(err, state.ErrNotFound) {
		snapshot = state.Snapshot{Key: key}
	} else if err != nil {
		return detection[O]{}, err
	}
	snapshot.Data = append([]byte(nil), snapshot.Data...)
	decision, err := detector.Detect(ctx, cloneObservations(observations), snapshot)
	if err != nil {
		return detection[O]{}, err
	}
	result := detection[O]{
		key:        key,
		detectorID: detector.ID(),
		version:    snapshot.Version,
		state:      append([]byte(nil), decision.State...),
		matched:    decision.Matched,
	}
	if decision.Matched {
		result.detectedAt = engine.clock()
		result.event, err = NewEvent(decision.EventID, detector.ID(), result.detectedAt, decision.Payload, decision.Attributes)
		if err != nil {
			return detection[O]{}, err
		}
		result.event.ObservationIDs = append([]string(nil), decision.ObservationIDs...)
	}
	return result, nil
}

func isNilDetector[I, O any](detector Detector[I, O]) bool {
	if detector == nil {
		return true
	}
	value := reflect.ValueOf(detector)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

func cloneObservations[T any](observations []Observation[T]) []Observation[T] {
	cloned := append([]Observation[T](nil), observations...)
	for index := range cloned {
		cloned[index].Attributes = cloneStrings(cloned[index].Attributes)
	}
	return cloned
}

func eventFingerprint(detectorID, eventID string) string {
	return strconv.Itoa(len(detectorID)) + ":" + detectorID + ":" + eventID
}
