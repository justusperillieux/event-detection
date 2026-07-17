package state

import (
	"context"
	"errors"
	"math"
	"testing"
)

func TestMemoryStoreRejectsVersionOverflowWithoutMutation(t *testing.T) {
	const key = "detector/cpu"
	store := &MemoryStore{values: map[string]Snapshot{
		key: {Key: key, Version: math.MaxUint64, Data: []byte("current")},
	}}

	if _, err := store.CompareAndSwap(context.Background(), key, math.MaxUint64, []byte("next")); !errors.Is(err, ErrConflict) {
		t.Fatalf("CompareAndSwap() error = %v, want %v", err, ErrConflict)
	}
	snapshot, err := store.Load(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Version != math.MaxUint64 || string(snapshot.Data) != "current" {
		t.Fatalf("Load() = %#v, want unchanged maximum version and data", snapshot)
	}
}
