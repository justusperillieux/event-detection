package eventdetection

import (
	"errors"

	"github.com/justusperillieux/event-detection/state"
)

var (
	ErrInvalidObservation = errors.New("event detection: invalid observation")
	ErrInvalidEvent       = errors.New("event detection: invalid event")
	ErrInvalidEngine      = errors.New("event detection: invalid engine configuration")
	ErrInvalidDetector    = errors.New("event detection: invalid detector")
	ErrInvalidPublisher   = errors.New("event detection: invalid publisher configuration")
	ErrConflict           = state.ErrConflict
)
