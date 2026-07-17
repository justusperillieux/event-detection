package eventdetection

import "errors"

var (
	ErrInvalidObservation = errors.New("event detection: invalid observation")
	ErrInvalidEvent       = errors.New("event detection: invalid event")
	ErrConflict           = errors.New("event detection: state version conflict")
)
