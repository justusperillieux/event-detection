package state

import (
	"context"
	"errors"
	"time"
)

var (
	ErrNotFound            = errors.New("state: not found")
	ErrConflict            = errors.New("state: version conflict")
	ErrInvalidDeduplicator = errors.New("state: invalid deduplicator claim")
	ErrCorruptState        = errors.New("state: corrupt data")
)

type Snapshot struct {
	Key       string
	Version   uint64
	Data      []byte
	UpdatedAt time.Time
}

type Store interface {
	Load(context.Context, string) (Snapshot, error)
	CompareAndSwap(context.Context, string, uint64, []byte) (Snapshot, error)
}
