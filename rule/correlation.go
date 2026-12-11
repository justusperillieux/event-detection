package rule

import (
	"errors"
	"time"

	eventdetection "github.com/justusperillieux/event-detection"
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

	type partialMatch struct {
		observationIDs []string
		previous       time.Time
	}
	partials := make([]partialMatch, len(sequence.steps))
	active := make([]bool, len(sequence.steps))
	for _, observation := range observations {
		nextPartials := make([]partialMatch, len(sequence.steps))
		nextActive := make([]bool, len(sequence.steps))
		keepLatest := func(progress int, candidate partialMatch) {
			if !nextActive[progress] || !candidate.previous.Before(nextPartials[progress].previous) {
				nextPartials[progress] = candidate
				nextActive[progress] = true
			}
		}

		for progress := 1; progress < len(sequence.steps); progress++ {
			if !active[progress] {
				continue
			}
			partial := partials[progress]
			if observation.ObservedAt.Before(partial.previous) || observation.ObservedAt.Sub(partial.previous) > sequence.maxGap {
				continue
			}
			keepLatest(progress, partial)
			if sequence.steps[progress].Predicate(observation) {
				observationIDs := append(append([]string(nil), partial.observationIDs...), observation.ID)
				if progress+1 == len(sequence.steps) {
					return Match{Matched: true, ObservationIDs: observationIDs}
				}
				keepLatest(progress+1, partialMatch{observationIDs: observationIDs, previous: observation.ObservedAt})
			}
		}

		if sequence.steps[0].Predicate(observation) {
			if len(sequence.steps) == 1 {
				return Match{Matched: true, ObservationIDs: []string{observation.ID}}
			}
			keepLatest(1, partialMatch{observationIDs: []string{observation.ID}, previous: observation.ObservedAt})
		}
		partials, active = nextPartials, nextActive
	}
	return Match{}
}
