package eventdetection_test

import (
	"context"
	"os/exec"
	"strings"
	"testing"
	"time"

	eventdetection "github.com/justusperillieux/event-detection"
	"github.com/justusperillieux/event-detection/rule"
	"github.com/justusperillieux/event-detection/state"
	"github.com/justusperillieux/event-detection/window"
)

func TestPublicPipelineIntegration(t *testing.T) {
	base := time.Unix(100, 0)
	observationWindow, err := window.New[int](time.Minute, 10)
	if err != nil {
		t.Fatal(err)
	}
	hot, _ := eventdetection.NewObservation("hot", base.Add(2*time.Second), 95, map[string]string{"host": "node-1"})
	warm, _ := eventdetection.NewObservation("warm", base, 75, map[string]string{"host": "node-1"})
	observationWindow.Add(hot)
	observationWindow.Add(warm)

	sequence, err := rule.NewSequence([]rule.Step[int]{
		{Name: "warm", Predicate: func(observation eventdetection.Observation[int]) bool {
			return observation.Value >= 70 && observation.Value < 90
		}},
		{Name: "hot", Predicate: func(observation eventdetection.Observation[int]) bool { return observation.Value >= 90 }},
	}, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	detector := eventdetection.DetectorFunc[int, string]{
		DetectorID: "temperature-rise",
		Run: func(_ context.Context, observations []eventdetection.Observation[int], _ state.Snapshot) (eventdetection.Decision[string], error) {
			match := sequence.Match(observations)
			return eventdetection.Decision[string]{
				Matched:        match.Matched,
				EventID:        "node-1-temperature-rise",
				Payload:        "hot",
				Attributes:     map[string]string{"host": "node-1"},
				ObservationIDs: match.ObservationIDs,
				State:          []byte("evaluated"),
			}, nil
		},
	}
	store := state.NewMemoryStore()
	engine, err := eventdetection.NewEngine(eventdetection.Options[int, string]{
		Detectors:    []eventdetection.Detector[int, string]{detector},
		State:        store,
		Deduplicator: state.NewDeduplicator(store, time.Hour),
		Parallelism:  1,
		Clock:        func() time.Time { return base.Add(3 * time.Second) },
	})
	if err != nil {
		t.Fatal(err)
	}

	events, err := engine.Evaluate(context.Background(), observationWindow.Snapshot(base.Add(3*time.Second)))
	if err != nil {
		t.Fatal(err)
	}
	capture := &capturePublisher[eventdetection.Event[string]]{}
	publisher, err := eventdetection.NewEventPublisher[string](capture, "detections.temperature.v1")
	if err != nil {
		t.Fatal(err)
	}
	if err := publisher.Publish(context.Background(), events); err != nil {
		t.Fatal(err)
	}

	if len(capture.values) != 1 {
		t.Fatalf("published envelopes = %d, want 1", len(capture.values))
	}
	published := capture.values[0]
	if published.Subject != "detections.temperature.v1" || published.Payload.ID != "node-1-temperature-rise" || published.Payload.Payload != "hot" {
		t.Fatalf("published envelope = %#v, want temperature detection", published)
	}
	if ids := published.Payload.ObservationIDs; len(ids) != 2 || ids[0] != "warm" || ids[1] != "hot" {
		t.Fatalf("published observation IDs = %v, want [warm hot]", ids)
	}

	duplicate, err := engine.Evaluate(context.Background(), observationWindow.Snapshot(base.Add(3*time.Second)))
	if err != nil || len(duplicate) != 0 {
		t.Fatalf("duplicate Evaluate() = (%#v, %v), want no event", duplicate, err)
	}
}

func TestInternalModuleDependencyBoundary(t *testing.T) {
	output, err := exec.Command("go", "list", "-m", "all").CombinedOutput()
	if err != nil {
		t.Fatalf("go list -m all: %v\n%s", err, output)
	}
	allowed := map[string]bool{
		"github.com/justusperillieux/event-detection": true,
		"github.com/justusperillieux/concurrency":     true,
		"github.com/justusperillieux/messaging":       true,
	}
	for _, line := range strings.Split(string(output), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		module := fields[0]
		if strings.Contains(strings.ToLower(module), "grid") {
			t.Fatalf("Grid-specific module dependency %q", module)
		}
		if strings.HasPrefix(module, "github.com/justusschock/") {
			t.Fatalf("dependency on former private module %q", module)
		}
		if strings.HasPrefix(module, "github.com/justusperillieux/") && !allowed[module] {
			t.Fatalf("unapproved internal module dependency %q", module)
		}
	}
}
