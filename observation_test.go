package eventdetection_test

import (
	"errors"
	"testing"
	"time"

	eventdetection "github.com/justusperillieux/event-detection"
)

func TestNewObservationCopiesAttributesAndNormalizesTime(t *testing.T) {
	attributes := map[string]string{"host": "node-1"}
	observedAt := time.Date(2026, 7, 16, 12, 0, 0, 0, time.FixedZone("west", -7*60*60))

	observation, err := eventdetection.NewObservation("obs-1", observedAt, 91.5, attributes)
	if err != nil {
		t.Fatal(err)
	}
	attributes["host"] = "changed"

	if got := observation.Attributes["host"]; got != "node-1" {
		t.Fatalf("Attributes[host] = %q, want node-1", got)
	}
	if observation.ObservedAt.Location() != time.UTC {
		t.Fatalf("ObservedAt.Location() = %v, want UTC", observation.ObservedAt.Location())
	}
}

func TestNewObservationRejectsInvalidMetadata(t *testing.T) {
	tests := []struct {
		name string
		id   string
		at   time.Time
	}{
		{name: "missing identity", at: time.Now()},
		{name: "zero timestamp", id: "obs-1"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := eventdetection.NewObservation(test.id, test.at, 1, nil)
			if !errors.Is(err, eventdetection.ErrInvalidObservation) {
				t.Fatalf("NewObservation() error = %v, want %v", err, eventdetection.ErrInvalidObservation)
			}
		})
	}
}

func TestNewEventCopiesAttributesAndNormalizesTime(t *testing.T) {
	attributes := map[string]string{"severity": "critical"}
	detectedAt := time.Date(2026, 7, 16, 12, 0, 0, 0, time.FixedZone("east", 2*60*60))

	event, err := eventdetection.NewEvent("event-1", "cpu-hot", detectedAt, "hot", attributes)
	if err != nil {
		t.Fatal(err)
	}
	attributes["severity"] = "low"

	if got := event.Attributes["severity"]; got != "critical" {
		t.Fatalf("Attributes[severity] = %q, want critical", got)
	}
	if event.DetectedAt.Location() != time.UTC {
		t.Fatalf("DetectedAt.Location() = %v, want UTC", event.DetectedAt.Location())
	}
}

func TestNewEventRejectsInvalidMetadata(t *testing.T) {
	tests := []struct {
		name       string
		id         string
		detectorID string
		at         time.Time
	}{
		{name: "missing identity", detectorID: "cpu-hot", at: time.Now()},
		{name: "missing detector identity", id: "event-1", at: time.Now()},
		{name: "zero timestamp", id: "event-1", detectorID: "cpu-hot"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := eventdetection.NewEvent(test.id, test.detectorID, test.at, "hot", nil)
			if !errors.Is(err, eventdetection.ErrInvalidEvent) {
				t.Fatalf("NewEvent() error = %v, want %v", err, eventdetection.ErrInvalidEvent)
			}
		})
	}
}
