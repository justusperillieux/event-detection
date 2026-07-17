package eventdetection

import "time"

type Observation[T any] struct {
	ID         string            `json:"id"`
	ObservedAt time.Time         `json:"observed_at"`
	Value      T                 `json:"value"`
	Attributes map[string]string `json:"attributes,omitempty"`
}

func NewObservation[T any](id string, observedAt time.Time, value T, attributes map[string]string) (Observation[T], error) {
	if id == "" || observedAt.IsZero() {
		return Observation[T]{}, ErrInvalidObservation
	}
	return Observation[T]{
		ID:         id,
		ObservedAt: observedAt.UTC(),
		Value:      value,
		Attributes: cloneStrings(attributes),
	}, nil
}

func cloneStrings(values map[string]string) map[string]string {
	if len(values) == 0 {
		return nil
	}
	cloned := make(map[string]string, len(values))
	for key, value := range values {
		cloned[key] = value
	}
	return cloned
}
