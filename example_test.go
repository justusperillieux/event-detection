package eventdetection_test

import (
	"context"
	"fmt"
	"strings"
	"time"

	eventdetection "github.com/justusperillieux/event-detection"
	"github.com/justusperillieux/event-detection/rule"
	"github.com/justusperillieux/event-detection/state"
)

func ExampleEngine() {
	base := time.Unix(100, 0)
	warm, _ := eventdetection.NewObservation("warm", base, 75, nil)
	hot, _ := eventdetection.NewObservation("hot", base.Add(2*time.Second), 95, nil)
	sequence, _ := rule.NewSequence([]rule.Step[int]{
		{Name: "warm", Predicate: func(observation eventdetection.Observation[int]) bool {
			return observation.Value >= 70 && observation.Value < 90
		}},
		{Name: "hot", Predicate: func(observation eventdetection.Observation[int]) bool { return observation.Value >= 90 }},
	}, 5*time.Second)
	detector := eventdetection.DetectorFunc[int, string]{
		DetectorID: "temperature-rise",
		Run: func(_ context.Context, observations []eventdetection.Observation[int], _ state.Snapshot) (eventdetection.Decision[string], error) {
			match := sequence.Match(observations)
			return eventdetection.Decision[string]{
				Matched:        match.Matched,
				EventID:        "temperature-rise-1",
				Payload:        "hot",
				ObservationIDs: match.ObservationIDs,
				State:          []byte("evaluated"),
			}, nil
		},
	}
	store := state.NewMemoryStore()
	engine, _ := eventdetection.NewEngine(eventdetection.Options[int, string]{
		Detectors:    []eventdetection.Detector[int, string]{detector},
		State:        store,
		Deduplicator: state.NewDeduplicator(store, time.Hour),
		Parallelism:  1,
		Clock:        func() time.Time { return base.Add(3 * time.Second) },
	})

	events, _ := engine.Evaluate(context.Background(), []eventdetection.Observation[int]{warm, hot})
	fmt.Println(events[0].DetectorID, events[0].Payload, strings.Join(events[0].ObservationIDs, ","))
	// Output: temperature-rise hot warm,hot
}
