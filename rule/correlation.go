package rule

import (
	"errors"
	"time"

	eventdetection "github.com/justusschock/go-event-detection"
)

var (
	errInvalidSteps  = errors.New("rule: at least one valid step is required")
	errInvalidMaxGap = errors.New("rule: maximum gap must be positive")
)

type Step[T any] struct {
	Name      string
	Predicate Predicate[T]
}

type Match struct {
	Matched        bool
	ObservationIDs []string
}

type Sequence[T any] struct {
	steps  []Step[T]
	maxGap time.Duration
}

func NewSequence[T any](steps []Step[T], maxGap time.Duration) (Sequence[T], error) {
	if len(steps) == 0 {
		return Sequence[T]{}, errInvalidSteps
	}
	if maxGap <= 0 {
		return Sequence[T]{}, errInvalidMaxGap
	}
	for _, step := range steps {
		if step.Name == "" || step.Predicate == nil {
			return Sequence[T]{}, errInvalidSteps
		}
	}
	return Sequence[T]{steps: append([]Step[T](nil), steps...), maxGap: maxGap}, nil
}

func (sequence Sequence[T]) Match(observations []eventdetection.Observation[T]) Match {
	if len(sequence.steps) == 0 {
		return Match{}
	}

	matchedIDs := make([]string, 0, len(sequence.steps))
	nextStep := 0
	var previous time.Time
	for _, observation := range observations {
		if nextStep > 0 && (observation.ObservedAt.Before(previous) || observation.ObservedAt.Sub(previous) > sequence.maxGap) {
			matchedIDs = matchedIDs[:0]
			nextStep = 0
		}

		if sequence.steps[nextStep].Predicate(observation) {
			matchedIDs = append(matchedIDs, observation.ID)
			previous = observation.ObservedAt
			nextStep++
			if nextStep == len(sequence.steps) {
				return Match{Matched: true, ObservationIDs: matchedIDs}
			}
			continue
		}

		if nextStep > 0 && sequence.steps[0].Predicate(observation) {
			matchedIDs = append(matchedIDs[:0], observation.ID)
			previous = observation.ObservedAt
			nextStep = 1
			if nextStep == len(sequence.steps) {
				return Match{Matched: true, ObservationIDs: matchedIDs}
			}
		}
	}
	return Match{}
}
