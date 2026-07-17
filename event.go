package eventdetection

import "time"

type Event[T any] struct {
	ID             string            `json:"id"`
	DetectorID     string            `json:"detector_id"`
	DetectedAt     time.Time         `json:"detected_at"`
	Payload        T                 `json:"payload"`
	Attributes     map[string]string `json:"attributes,omitempty"`
	ObservationIDs []string          `json:"observation_ids"`
}

func NewEvent[T any](id, detectorID string, detectedAt time.Time, payload T, attributes map[string]string) (Event[T], error) {
	if id == "" || detectorID == "" || detectedAt.IsZero() {
		return Event[T]{}, ErrInvalidEvent
	}
	return Event[T]{
		ID:         id,
		DetectorID: detectorID,
		DetectedAt: detectedAt.UTC(),
		Payload:    payload,
		Attributes: cloneStrings(attributes),
	}, nil
}
