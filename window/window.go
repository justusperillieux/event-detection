package window

import (
	"errors"
	"sort"
	"sync"
	"time"

	eventdetection "github.com/justusperillieux/event-detection"
)

var errInvalidBounds = errors.New("window: horizon and limit must be positive")

type Window[T any] struct {
	mu      sync.Mutex
	horizon time.Duration
	limit   int
	items   []eventdetection.Observation[T]
}

func New[T any](horizon time.Duration, limit int) (*Window[T], error) {
	if horizon <= 0 || limit <= 0 {
		return nil, errInvalidBounds
	}
	return &Window[T]{horizon: horizon, limit: limit}, nil
}

func (window *Window[T]) Add(observation eventdetection.Observation[T]) {
	window.mu.Lock()
	defer window.mu.Unlock()

	observation.ObservedAt = observation.ObservedAt.UTC()
	observation.Attributes = cloneAttributes(observation.Attributes)
	window.items = append(window.items, observation)
	sort.SliceStable(window.items, func(left, right int) bool {
		if window.items[left].ObservedAt.Equal(window.items[right].ObservedAt) {
			return window.items[left].ID < window.items[right].ID
		}
		return window.items[left].ObservedAt.Before(window.items[right].ObservedAt)
	})
	if len(window.items) > window.limit {
		window.items = append([]eventdetection.Observation[T](nil), window.items[len(window.items)-window.limit:]...)
	}
}

func (window *Window[T]) Snapshot(now time.Time) []eventdetection.Observation[T] {
	window.mu.Lock()
	defer window.mu.Unlock()

	cutoff := now.UTC().Add(-window.horizon)
	firstCurrent := sort.Search(len(window.items), func(index int) bool {
		return !window.items[index].ObservedAt.Before(cutoff)
	})
	window.items = append([]eventdetection.Observation[T](nil), window.items[firstCurrent:]...)
	return cloneObservations(window.items)
}

func (window *Window[T]) Len(now time.Time) int {
	return len(window.Snapshot(now))
}

func cloneObservations[T any](observations []eventdetection.Observation[T]) []eventdetection.Observation[T] {
	cloned := append([]eventdetection.Observation[T](nil), observations...)
	for index := range cloned {
		cloned[index].Attributes = cloneAttributes(cloned[index].Attributes)
	}
	return cloned
}

func cloneAttributes(attributes map[string]string) map[string]string {
	if len(attributes) == 0 {
		return nil
	}
	cloned := make(map[string]string, len(attributes))
	for key, value := range attributes {
		cloned[key] = value
	}
	return cloned
}
