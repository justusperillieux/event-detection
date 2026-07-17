package state_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/justusschock/go-event-detection/state"
)

func TestDeduplicatorAllowsExactlyOneConcurrentClaim(t *testing.T) {
	deduplicator := state.NewDeduplicator(state.NewMemoryStore(), time.Hour)
	now := time.Unix(100, 123)

	var winners atomic.Int32
	var waitGroup sync.WaitGroup
	for range 32 {
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			claimed, err := deduplicator.Claim(context.Background(), "same", now)
			if err != nil {
				t.Error(err)
				return
			}
			if claimed {
				winners.Add(1)
			}
		}()
	}
	waitGroup.Wait()

	if got := winners.Load(); got != 1 {
		t.Fatalf("successful claims = %d, want 1", got)
	}
}

func TestDeduplicatorReclaimsAtExactSubsecondExpiry(t *testing.T) {
	deduplicator := state.NewDeduplicator(state.NewMemoryStore(), 500*time.Millisecond)
	now := time.Unix(100, 123)

	claimed, err := deduplicator.Claim(context.Background(), "event", now)
	if err != nil || !claimed {
		t.Fatalf("first Claim() = (%t, %v), want (true, nil)", claimed, err)
	}
	claimed, err = deduplicator.Claim(context.Background(), "event", now.Add(499*time.Millisecond))
	if err != nil || claimed {
		t.Fatalf("Claim() before expiry = (%t, %v), want (false, nil)", claimed, err)
	}
	claimed, err = deduplicator.Claim(context.Background(), "event", now.Add(500*time.Millisecond))
	if err != nil || !claimed {
		t.Fatalf("Claim() at expiry = (%t, %v), want (true, nil)", claimed, err)
	}
}

func TestDeduplicatorRejectsInvalidConfigurationAndFingerprint(t *testing.T) {
	tests := []struct {
		name         string
		deduplicator *state.Deduplicator
		fingerprint  string
		now          time.Time
	}{
		{name: "nil store", deduplicator: state.NewDeduplicator(nil, time.Hour), fingerprint: "event", now: time.Now()},
		{name: "zero ttl", deduplicator: state.NewDeduplicator(state.NewMemoryStore(), 0), fingerprint: "event", now: time.Now()},
		{name: "empty fingerprint", deduplicator: state.NewDeduplicator(state.NewMemoryStore(), time.Hour), now: time.Now()},
		{name: "zero time", deduplicator: state.NewDeduplicator(state.NewMemoryStore(), time.Hour), fingerprint: "event"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			claimed, err := test.deduplicator.Claim(context.Background(), test.fingerprint, test.now)
			if claimed || !errors.Is(err, state.ErrInvalidDeduplicator) {
				t.Fatalf("Claim() = (%t, %v), want (false, %v)", claimed, err, state.ErrInvalidDeduplicator)
			}
		})
	}
}

func TestDeduplicatorRejectsCorruptState(t *testing.T) {
	store := state.NewMemoryStore()
	if _, err := store.CompareAndSwap(context.Background(), "dedup/event", 0, []byte("broken")); err != nil {
		t.Fatal(err)
	}
	deduplicator := state.NewDeduplicator(store, time.Hour)

	claimed, err := deduplicator.Claim(context.Background(), "event", time.Now())
	if claimed || !errors.Is(err, state.ErrCorruptState) {
		t.Fatalf("Claim() = (%t, %v), want (false, %v)", claimed, err, state.ErrCorruptState)
	}
}

func TestMemoryStoreCompareAndSwapVersionsAndCopiesData(t *testing.T) {
	store := state.NewMemoryStore()
	data := []byte("first")

	created, err := store.CompareAndSwap(context.Background(), "detector/cpu", 0, data)
	if err != nil {
		t.Fatal(err)
	}
	data[0] = 'X'
	if created.Version != 1 || created.Key != "detector/cpu" || created.UpdatedAt.Location() != time.UTC {
		t.Fatalf("CompareAndSwap() = %#v, want version 1 with UTC timestamp", created)
	}

	loaded, err := store.Load(context.Background(), "detector/cpu")
	if err != nil {
		t.Fatal(err)
	}
	if got := string(loaded.Data); got != "first" {
		t.Fatalf("Load().Data = %q, want first", got)
	}
	loaded.Data[0] = 'Y'
	reloaded, err := store.Load(context.Background(), "detector/cpu")
	if err != nil {
		t.Fatal(err)
	}
	if got := string(reloaded.Data); got != "first" {
		t.Fatalf("second Load().Data = %q, want first", got)
	}

	if _, err := store.CompareAndSwap(context.Background(), "detector/cpu", 0, []byte("stale")); !errors.Is(err, state.ErrConflict) {
		t.Fatalf("stale CompareAndSwap() error = %v, want %v", err, state.ErrConflict)
	}
	updated, err := store.CompareAndSwap(context.Background(), "detector/cpu", created.Version, []byte("second"))
	if err != nil {
		t.Fatal(err)
	}
	if updated.Version != 2 {
		t.Fatalf("updated Version = %d, want 2", updated.Version)
	}
}

func TestMemoryStoreHonorsCancellationWithoutMutation(t *testing.T) {
	store := state.NewMemoryStore()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := store.Load(ctx, "missing"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Load() error = %v, want %v", err, context.Canceled)
	}
	if _, err := store.CompareAndSwap(ctx, "event", 0, []byte("value")); !errors.Is(err, context.Canceled) {
		t.Fatalf("CompareAndSwap() error = %v, want %v", err, context.Canceled)
	}
	if _, err := store.Load(context.Background(), "event"); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("Load() after canceled write error = %v, want %v", err, state.ErrNotFound)
	}
}
