package eventdetection_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/justusperillieux/messaging"

	eventdetection "github.com/justusperillieux/event-detection"
)

func TestEventPublisherUsesConfiguredSubjectAndPreservesOrder(t *testing.T) {
	capture := &capturePublisher[eventdetection.Event[string]]{}
	publisher, err := eventdetection.NewEventPublisher[string](capture, "detections.v1")
	if err != nil {
		t.Fatal(err)
	}
	first, err := eventdetection.NewEvent("event-1", "cpu", time.Unix(1, 0), "hot", nil)
	if err != nil {
		t.Fatal(err)
	}
	second, err := eventdetection.NewEvent("event-2", "memory", time.Unix(2, 0), "full", nil)
	if err != nil {
		t.Fatal(err)
	}

	if err := publisher.Publish(context.Background(), []eventdetection.Event[string]{first, second}); err != nil {
		t.Fatal(err)
	}
	if len(capture.values) != 2 {
		t.Fatalf("published envelopes = %d, want 2", len(capture.values))
	}
	for index, envelope := range capture.values {
		if envelope.Subject != "detections.v1" {
			t.Fatalf("envelope %d subject = %q, want detections.v1", index, envelope.Subject)
		}
	}
	if capture.values[0].Payload.ID != "event-1" || capture.values[1].Payload.ID != "event-2" {
		t.Fatalf("published event order = [%s %s], want [event-1 event-2]", capture.values[0].Payload.ID, capture.values[1].Payload.ID)
	}
}

func TestNewEventPublisherRejectsInvalidConfiguration(t *testing.T) {
	valid := &capturePublisher[eventdetection.Event[string]]{}
	var typedNil *capturePublisher[eventdetection.Event[string]]
	for _, test := range []struct {
		name      string
		publisher messaging.Publisher[eventdetection.Event[string]]
		subject   string
	}{
		{name: "nil publisher", subject: "events"},
		{name: "typed nil publisher", publisher: typedNil, subject: "events"},
		{name: "empty subject", publisher: valid},
		{name: "subject with whitespace", publisher: valid, subject: "invalid subject"},
	} {
		t.Run(test.name, func(t *testing.T) {
			publisher, err := eventdetection.NewEventPublisher[string](test.publisher, test.subject)
			if publisher != nil || !errors.Is(err, eventdetection.ErrInvalidPublisher) {
				t.Fatalf("NewEventPublisher() = (%#v, %v), want (nil, %v)", publisher, err, eventdetection.ErrInvalidPublisher)
			}
		})
	}
}

func TestEventPublisherHonorsCancellationBeforeAndBetweenEvents(t *testing.T) {
	t.Run("before empty batch", func(t *testing.T) {
		capture := &capturePublisher[eventdetection.Event[string]]{}
		publisher, err := eventdetection.NewEventPublisher[string](capture, "events")
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		if err := publisher.Publish(ctx, nil); !errors.Is(err, context.Canceled) {
			t.Fatalf("Publish() error = %v, want %v", err, context.Canceled)
		}
	})

	t.Run("between events", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		capture := &cancelingPublisher[eventdetection.Event[string]]{cancel: cancel}
		publisher, err := eventdetection.NewEventPublisher[string](capture, "events")
		if err != nil {
			t.Fatal(err)
		}
		first, _ := eventdetection.NewEvent("event-1", "cpu", time.Unix(1, 0), "hot", nil)
		second, _ := eventdetection.NewEvent("event-2", "cpu", time.Unix(2, 0), "hot", nil)

		if err := publisher.Publish(ctx, []eventdetection.Event[string]{first, second}); !errors.Is(err, context.Canceled) {
			t.Fatalf("Publish() error = %v, want %v", err, context.Canceled)
		}
		if capture.calls != 1 {
			t.Fatalf("underlying Publish() calls = %d, want 1", capture.calls)
		}
	})
}

func TestEventPublisherValidatesEntireBatchBeforePublishing(t *testing.T) {
	capture := &capturePublisher[eventdetection.Event[string]]{}
	publisher, err := eventdetection.NewEventPublisher[string](capture, "events")
	if err != nil {
		t.Fatal(err)
	}
	valid, _ := eventdetection.NewEvent("event-1", "cpu", time.Unix(1, 0), "hot", nil)

	err = publisher.Publish(context.Background(), []eventdetection.Event[string]{valid, {ID: "invalid"}})
	if !errors.Is(err, eventdetection.ErrInvalidEvent) {
		t.Fatalf("Publish() error = %v, want %v", err, eventdetection.ErrInvalidEvent)
	}
	if len(capture.values) != 0 {
		t.Fatalf("published envelopes = %d, want 0 for invalid batch", len(capture.values))
	}
}

func TestEventPublisherStopsAtFirstPublishError(t *testing.T) {
	want := errors.New("publish failed")
	failing := &failingPublisher[eventdetection.Event[string]]{err: want}
	publisher, err := eventdetection.NewEventPublisher[string](failing, "events")
	if err != nil {
		t.Fatal(err)
	}
	first, _ := eventdetection.NewEvent("event-1", "cpu", time.Unix(1, 0), "hot", nil)
	second, _ := eventdetection.NewEvent("event-2", "cpu", time.Unix(2, 0), "hot", nil)

	if err := publisher.Publish(context.Background(), []eventdetection.Event[string]{first, second}); !errors.Is(err, want) {
		t.Fatalf("Publish() error = %v, want %v", err, want)
	}
	if failing.calls != 1 {
		t.Fatalf("underlying Publish() calls = %d, want 1", failing.calls)
	}
}

func TestEventPublisherCopiesEventMetadataAtBoundary(t *testing.T) {
	capture := &capturePublisher[eventdetection.Event[string]]{}
	publisher, err := eventdetection.NewEventPublisher[string](capture, "events")
	if err != nil {
		t.Fatal(err)
	}
	event, _ := eventdetection.NewEvent("event-1", "cpu", time.Unix(1, 0), "hot", map[string]string{"severity": "critical"})
	event.ObservationIDs = []string{"observation-1"}

	if err := publisher.Publish(context.Background(), []eventdetection.Event[string]{event}); err != nil {
		t.Fatal(err)
	}
	event.Attributes["severity"] = "mutated"
	event.ObservationIDs[0] = "mutated"

	published := capture.values[0].Payload
	if published.Attributes["severity"] != "critical" || published.ObservationIDs[0] != "observation-1" {
		t.Fatalf("published event metadata = %#v, want immutable boundary copy", published)
	}
}

func TestEventPublisherNormalizesDetectedTimeAtBoundary(t *testing.T) {
	capture := &capturePublisher[eventdetection.Event[string]]{}
	publisher, err := eventdetection.NewEventPublisher[string](capture, "events")
	if err != nil {
		t.Fatal(err)
	}
	detectedAt := time.Date(2026, time.July, 17, 12, 0, 0, 0, time.FixedZone("west", -7*60*60))
	event := eventdetection.Event[string]{ID: "event-1", DetectorID: "cpu", DetectedAt: detectedAt, Payload: "hot"}

	if err := publisher.Publish(context.Background(), []eventdetection.Event[string]{event}); err != nil {
		t.Fatal(err)
	}
	published := capture.values[0].Payload
	if !published.DetectedAt.Equal(detectedAt) || published.DetectedAt.Location() != time.UTC {
		t.Fatalf("published DetectedAt = %v in %v, want equivalent UTC time", published.DetectedAt, published.DetectedAt.Location())
	}
}

type capturePublisher[T any] struct {
	values []messaging.Envelope[T]
}

func (publisher *capturePublisher[T]) Publish(_ context.Context, envelope messaging.Envelope[T]) error {
	publisher.values = append(publisher.values, envelope)
	return nil
}

type cancelingPublisher[T any] struct {
	cancel context.CancelFunc
	calls  int
}

func (publisher *cancelingPublisher[T]) Publish(_ context.Context, _ messaging.Envelope[T]) error {
	publisher.calls++
	publisher.cancel()
	return nil
}

type failingPublisher[T any] struct {
	err   error
	calls int
}

func (publisher *failingPublisher[T]) Publish(_ context.Context, _ messaging.Envelope[T]) error {
	publisher.calls++
	return publisher.err
}
