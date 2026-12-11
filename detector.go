package eventdetection

import (
	"context"

	"github.com/justusperillieux/event-detection/state"
)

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

type DetectorFunc[I, O any] struct {
	DetectorID string
	Run        func(context.Context, []Observation[I], state.Snapshot) (Decision[O], error)
}

func (detector DetectorFunc[I, O]) ID() string {
	return detector.DetectorID
}

func (detector DetectorFunc[I, O]) Detect(ctx context.Context, observations []Observation[I], snapshot state.Snapshot) (Decision[O], error) {
	if detector.Run == nil {
		return Decision[O]{}, ErrInvalidDetector
	}
	return detector.Run(ctx, observations, snapshot)
}
