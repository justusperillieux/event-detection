package rule_test

import (
	"testing"
	"time"

	eventdetection "github.com/justusperillieux/event-detection"
	"github.com/justusperillieux/event-detection/rule"
)

func TestSequenceRequiresOrderAndMaximumGap(t *testing.T) {
	base := time.Unix(100, 0)
	warm := observation(t, "warm", base, 70)
	hot := observation(t, "hot", base.Add(2*time.Second), 95)
	sequence := temperatureSequence(t, 5*time.Second)

	match := sequence.Match([]eventdetection.Observation[int]{warm, hot})
	if !match.Matched || len(match.ObservationIDs) != 2 || match.ObservationIDs[0] != "warm" || match.ObservationIDs[1] != "hot" {
		t.Fatalf("Match() = %#v, want matched [warm hot]", match)
	}

	reversedTime := observation(t, "past-hot", base.Add(-time.Second), 95)
	if match := sequence.Match([]eventdetection.Observation[int]{warm, reversedTime}); match.Matched {
		t.Fatalf("Match() with decreasing timestamps = %#v, want unmatched", match)
	}

	tooLate := observation(t, "late-hot", base.Add(6*time.Second), 95)
	if match := sequence.Match([]eventdetection.Observation[int]{warm, tooLate}); match.Matched {
		t.Fatalf("Match() beyond maximum gap = %#v, want unmatched", match)
	}
}

func TestSequenceCanRestartFromARecentPartialMatch(t *testing.T) {
	base := time.Unix(100, 0)
	sequence := temperatureSequence(t, 5*time.Second)
	observations := []eventdetection.Observation[int]{
		observation(t, "old-warm", base, 70),
		observation(t, "recent-warm", base.Add(4*time.Second), 75),
		observation(t, "hot", base.Add(8*time.Second), 95),
	}

	match := sequence.Match(observations)
	if !match.Matched || len(match.ObservationIDs) != 2 || match.ObservationIDs[0] != "recent-warm" || match.ObservationIDs[1] != "hot" {
		t.Fatalf("Match() = %#v, want matched [recent-warm hot]", match)
	}
}

func TestSequenceRetainsOverlappingRepeatedPrefixes(t *testing.T) {
	base := time.Unix(100, 0)
	sequence, err := rule.NewSequence([]rule.Step[int]{
		{Name: "first-a", Predicate: func(observation eventdetection.Observation[int]) bool { return observation.Value == 1 }},
		{Name: "second-a", Predicate: func(observation eventdetection.Observation[int]) bool { return observation.Value == 1 }},
		{Name: "b", Predicate: func(observation eventdetection.Observation[int]) bool { return observation.Value == 2 }},
	}, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	observations := []eventdetection.Observation[int]{
		observation(t, "first-a", base, 1),
		observation(t, "second-a", base.Add(time.Second), 1),
		observation(t, "third-a", base.Add(2*time.Second), 1),
		observation(t, "b", base.Add(3*time.Second), 2),
	}

	match := sequence.Match(observations)
	if !match.Matched || len(match.ObservationIDs) != 3 || match.ObservationIDs[0] != "second-a" || match.ObservationIDs[1] != "third-a" || match.ObservationIDs[2] != "b" {
		t.Fatalf("Match() = %#v, want matched [second-a third-a b]", match)
	}
}

func TestSequenceIgnoresUnrelatedObservations(t *testing.T) {
	base := time.Unix(100, 0)
	sequence := temperatureSequence(t, 5*time.Second)
	observations := []eventdetection.Observation[int]{
		observation(t, "warm", base, 70),
		observation(t, "unrelated", base.Add(time.Second), 10),
		observation(t, "hot", base.Add(2*time.Second), 95),
	}

	if match := sequence.Match(observations); !match.Matched {
		t.Fatalf("Match() = %#v, want match across unrelated observation", match)
	}
}

func TestNewSequenceRejectsInvalidConfiguration(t *testing.T) {
	valid := rule.Step[int]{Name: "warm", Predicate: func(observation eventdetection.Observation[int]) bool {
		return observation.Value >= 70
	}}
	tests := []struct {
		name   string
		steps  []rule.Step[int]
		maxGap time.Duration
	}{
		{name: "no steps", maxGap: time.Second},
		{name: "zero maximum gap", steps: []rule.Step[int]{valid}},
		{name: "empty step name", steps: []rule.Step[int]{{Predicate: valid.Predicate}}, maxGap: time.Second},
		{name: "nil predicate", steps: []rule.Step[int]{{Name: "warm"}}, maxGap: time.Second},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := rule.NewSequence(test.steps, test.maxGap); err == nil {
				t.Fatal("NewSequence() error = nil, want validation error")
			}
		})
	}
}

func TestPredicatesCompose(t *testing.T) {
	positive := rule.Predicate[int](func(observation eventdetection.Observation[int]) bool { return observation.Value > 0 })
	even := rule.Predicate[int](func(observation eventdetection.Observation[int]) bool { return observation.Value%2 == 0 })

	if !rule.All(positive, even)(observation(t, "two", time.Unix(100, 0), 2)) {
		t.Fatal("All() = false, want true")
	}
	if rule.All(positive, even)(observation(t, "one", time.Unix(100, 0), 1)) {
		t.Fatal("All() = true, want false")
	}
	if !rule.Any(positive, even)(observation(t, "one", time.Unix(100, 0), 1)) {
		t.Fatal("Any() = false, want true")
	}
	if rule.Any(positive, even)(observation(t, "negative", time.Unix(100, 0), -1)) {
		t.Fatal("Any() = true, want false")
	}
}

func temperatureSequence(t *testing.T, maxGap time.Duration) rule.Sequence[int] {
	t.Helper()
	sequence, err := rule.NewSequence([]rule.Step[int]{
		{Name: "warm", Predicate: func(observation eventdetection.Observation[int]) bool {
			return observation.Value >= 70 && observation.Value < 90
		}},
		{Name: "hot", Predicate: func(observation eventdetection.Observation[int]) bool { return observation.Value >= 90 }},
	}, maxGap)
	if err != nil {
		t.Fatal(err)
	}
	return sequence
}

func observation(t *testing.T, id string, observedAt time.Time, value int) eventdetection.Observation[int] {
	t.Helper()
	observation, err := eventdetection.NewObservation(id, observedAt, value, nil)
	if err != nil {
		t.Fatal(err)
	}
	return observation
}
