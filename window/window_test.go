package window_test

import (
	"sync"
	"testing"
	"time"

	eventdetection "github.com/justusperillieux/event-detection"
	"github.com/justusperillieux/event-detection/window"
)

func TestWindowEvictsByAgeAndCount(t *testing.T) {
	observationWindow, err := window.New[int](10*time.Second, 2)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Unix(100, 0)
	for index, observedAt := range []time.Time{base, base.Add(5 * time.Second), base.Add(6 * time.Second)} {
		observation, err := eventdetection.NewObservation(string(rune('a'+index)), observedAt, index, nil)
		if err != nil {
			t.Fatal(err)
		}
		observationWindow.Add(observation)
	}

	got := observationWindow.Snapshot(base.Add(11 * time.Second))
	if len(got) != 2 || got[0].ID != "b" || got[1].ID != "c" {
		t.Fatalf("Snapshot() IDs = %v, want [b c]", observationIDs(got))
	}
}

func TestWindowOrdersByTimestampThenIdentity(t *testing.T) {
	observationWindow, err := window.New[int](time.Hour, 10)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Unix(100, 0)
	for _, input := range []struct {
		id string
		at time.Time
	}{
		{id: "later", at: base.Add(time.Second)},
		{id: "z", at: base},
		{id: "a", at: base},
	} {
		observation, err := eventdetection.NewObservation(input.id, input.at, 1, nil)
		if err != nil {
			t.Fatal(err)
		}
		observationWindow.Add(observation)
	}

	got := observationWindow.Snapshot(base.Add(time.Minute))
	if ids := observationIDs(got); len(ids) != 3 || ids[0] != "a" || ids[1] != "z" || ids[2] != "later" {
		t.Fatalf("Snapshot() IDs = %v, want [a z later]", ids)
	}
}

func TestWindowKeepsObservationAtAgeBoundary(t *testing.T) {
	observationWindow, err := window.New[int](time.Minute, 10)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Unix(100, 0)
	observation, err := eventdetection.NewObservation("boundary", base, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	observationWindow.Add(observation)

	if got := observationWindow.Len(base.Add(time.Minute)); got != 1 {
		t.Fatalf("Len() = %d, want 1", got)
	}
	if got := observationWindow.Len(base.Add(time.Minute + time.Nanosecond)); got != 0 {
		t.Fatalf("Len() after boundary = %d, want 0", got)
	}
}

func TestNewRejectsInvalidBounds(t *testing.T) {
	for _, test := range []struct {
		name    string
		horizon time.Duration
		limit   int
	}{
		{name: "zero horizon", limit: 1},
		{name: "negative horizon", horizon: -time.Second, limit: 1},
		{name: "zero limit", horizon: time.Second},
		{name: "negative limit", horizon: time.Second, limit: -1},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := window.New[int](test.horizon, test.limit); err == nil {
				t.Fatal("New() error = nil, want validation error")
			}
		})
	}
}

func TestWindowSupportsConcurrentAccess(t *testing.T) {
	observationWindow, err := window.New[int](time.Hour, 100)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Unix(100, 0)

	var waitGroup sync.WaitGroup
	for index := range 100 {
		waitGroup.Add(2)
		go func() {
			defer waitGroup.Done()
			observation, err := eventdetection.NewObservation(time.Unix(int64(index), 0).String(), base.Add(time.Duration(index)*time.Second), index, nil)
			if err != nil {
				t.Error(err)
				return
			}
			observationWindow.Add(observation)
		}()
		go func() {
			defer waitGroup.Done()
			_ = observationWindow.Snapshot(base)
		}()
	}
	waitGroup.Wait()

	if got := observationWindow.Len(base); got > 100 {
		t.Fatalf("Len() = %d, want at most 100", got)
	}
}

func TestWindowOwnsObservationAttributes(t *testing.T) {
	observationWindow, err := window.New[int](time.Hour, 10)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Unix(100, 0)
	observation, err := eventdetection.NewObservation("observation-1", base, 1, map[string]string{"host": "node-1"})
	if err != nil {
		t.Fatal(err)
	}
	observationWindow.Add(observation)
	observation.Attributes["host"] = "mutated-after-add"

	first := observationWindow.Snapshot(base)
	if got := first[0].Attributes["host"]; got != "node-1" {
		t.Fatalf("first Snapshot() host = %q, want node-1", got)
	}
	first[0].Attributes["host"] = "mutated-after-snapshot"
	second := observationWindow.Snapshot(base)
	if got := second[0].Attributes["host"]; got != "node-1" {
		t.Fatalf("second Snapshot() host = %q, want node-1", got)
	}
}

func TestWindowNormalizesObservationTimeOnAdd(t *testing.T) {
	observedAt := time.Date(2026, time.July, 17, 12, 0, 0, 0, time.FixedZone("east", 2*60*60))
	observationWindow, err := window.New[int](time.Hour, 10)
	if err != nil {
		t.Fatal(err)
	}
	observationWindow.Add(eventdetection.Observation[int]{ID: "observation-1", ObservedAt: observedAt, Value: 1})

	got := observationWindow.Snapshot(observedAt)
	if len(got) != 1 {
		t.Fatalf("Snapshot() length = %d, want 1", len(got))
	}
	if !got[0].ObservedAt.Equal(observedAt) || got[0].ObservedAt.Location() != time.UTC {
		t.Fatalf("Snapshot().ObservedAt = %v in %v, want equivalent UTC time", got[0].ObservedAt, got[0].ObservedAt.Location())
	}
}

func observationIDs[T any](observations []eventdetection.Observation[T]) []string {
	ids := make([]string, len(observations))
	for index, observation := range observations {
		ids[index] = observation.ID
	}
	return ids
}
