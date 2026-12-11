package eventdetection

import (
	"context"
	"strings"
	"unicode"

	"github.com/justusperillieux/messaging"
)

type EventPublisher[T any] struct {
	publisher messaging.Publisher[Event[T]]
	subject   string
}

func NewEventPublisher[T any](publisher messaging.Publisher[Event[T]], subject string) (*EventPublisher[T], error) {
	if isNilInterface(publisher) || subject == "" || strings.IndexFunc(subject, unicode.IsSpace) >= 0 {
		return nil, ErrInvalidPublisher
	}
	return &EventPublisher[T]{publisher: publisher, subject: subject}, nil
}

func (publisher *EventPublisher[T]) Publish(ctx context.Context, events []Event[T]) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, event := range events {
		if event.ID == "" || event.DetectorID == "" || event.DetectedAt.IsZero() {
			return ErrInvalidEvent
		}
	}
	for _, event := range events {
		if err := ctx.Err(); err != nil {
			return err
		}
		event.DetectedAt = event.DetectedAt.UTC()
		event.Attributes = cloneStrings(event.Attributes)
		event.ObservationIDs = append([]string(nil), event.ObservationIDs...)
		envelope, err := messaging.NewEnvelope(publisher.subject, event)
		if err != nil {
			return err
		}
		if err := publisher.publisher.Publish(ctx, envelope); err != nil {
			return err
		}
	}
	return nil
}
