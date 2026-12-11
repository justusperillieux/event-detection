package rule

import eventdetection "github.com/justusperillieux/event-detection"

type Predicate[T any] func(eventdetection.Observation[T]) bool

func All[T any](predicates ...Predicate[T]) Predicate[T] {
	return func(observation eventdetection.Observation[T]) bool {
		for _, predicate := range predicates {
			if !predicate(observation) {
				return false
			}
		}
		return true
	}
}

func Any[T any](predicates ...Predicate[T]) Predicate[T] {
	return func(observation eventdetection.Observation[T]) bool {
		for _, predicate := range predicates {
			if predicate(observation) {
				return true
			}
		}
		return false
	}
}
