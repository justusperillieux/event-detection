package state

import (
	"context"
	"math"
	"sync"
	"time"
)

type MemoryStore struct {
	mu     sync.Mutex
	values map[string]Snapshot
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{values: make(map[string]Snapshot)}
}

func (store *MemoryStore) Load(ctx context.Context, key string) (Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	snapshot, found := store.values[key]
	if !found {
		return Snapshot{}, ErrNotFound
	}
	return cloneSnapshot(snapshot), nil
}

func (store *MemoryStore) CompareAndSwap(ctx context.Context, key string, version uint64, data []byte) (Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	current, found := store.values[key]
	if (!found && version != 0) || (found && current.Version != version) {
		return Snapshot{}, ErrConflict
	}
	if version == math.MaxUint64 {
		return Snapshot{}, ErrConflict
	}
	if store.values == nil {
		store.values = make(map[string]Snapshot)
	}
	next := Snapshot{
		Key:       key,
		Version:   version + 1,
		Data:      append([]byte(nil), data...),
		UpdatedAt: time.Now().UTC(),
	}
	store.values[key] = next
	return cloneSnapshot(next), nil
}

func cloneSnapshot(snapshot Snapshot) Snapshot {
	snapshot.Data = append([]byte(nil), snapshot.Data...)
	return snapshot
}
