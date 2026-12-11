package state_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/justusperillieux/event-detection/state"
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

func TestDeduplicatorSupportsTimesOutsideUnixNanoRange(t *testing.T) {
	for _, now := range []time.Time{
		time.Date(1500, time.January, 2, 3, 4, 5, 678_901_234, time.FixedZone("west", -7*60*60)),
		time.Date(2500, time.January, 2, 3, 4, 5, 678_901_234, time.FixedZone("east", 2*60*60)),
	} {
		t.Run(now.UTC().Format(time.RFC3339Nano), func(t *testing.T) {
			deduplicator := state.NewDeduplicator(state.NewMemoryStore(), time.Hour)

			claimed, err := deduplicator.Claim(context.Background(), "event", now)
			if err != nil || !claimed {
				t.Fatalf("first Claim() = (%t, %v), want (true, nil)", claimed, err)
			}
			claimed, err = deduplicator.Claim(context.Background(), "event", now)
			if err != nil || claimed {
				t.Fatalf("second Claim() = (%t, %v), want (false, nil)", claimed, err)
			}
		})
	}
}

func TestDeduplicatorSupportsExpiryAcrossUnixNanoBoundary(t *testing.T) {
	seconds, nanoseconds := int64(math.MaxInt64/1_000_000_000), int64(math.MaxInt64%1_000_000_000)
	now := time.Unix(seconds, nanoseconds).UTC()
	deduplicator := state.NewDeduplicator(state.NewMemoryStore(), time.Nanosecond)

	claimed, err := deduplicator.Claim(context.Background(), "event", now)
	if err != nil || !claimed {
		t.Fatalf("first Claim() = (%t, %v), want (true, nil)", claimed, err)
	}
	claimed, err = deduplicator.Claim(context.Background(), "event", now)
	if err != nil || claimed {
		t.Fatalf("Claim() before expiry = (%t, %v), want (false, nil)", claimed, err)
	}
	claimed, err = deduplicator.Claim(context.Background(), "event", now.Add(time.Nanosecond))
	if err != nil || !claimed {
		t.Fatalf("Claim() at expiry = (%t, %v), want (true, nil)", claimed, err)
	}
}

func TestDeduplicatorSupportsMaximumTTL(t *testing.T) {
	now := time.Date(2026, time.July, 17, 12, 0, 0, 987_654_321, time.UTC)
	ttl := time.Duration(math.MaxInt64)
	deduplicator := state.NewDeduplicator(state.NewMemoryStore(), ttl)

	claimed, err := deduplicator.Claim(context.Background(), "event", now)
	if err != nil || !claimed {
		t.Fatalf("first Claim() = (%t, %v), want (true, nil)", claimed, err)
	}
	claimed, err = deduplicator.Claim(context.Background(), "event", now)
	if err != nil || claimed {
		t.Fatalf("second Claim() = (%t, %v), want (false, nil)", claimed, err)
	}
	claimed, err = deduplicator.Claim(context.Background(), "event", now.Add(ttl))
	if err != nil || !claimed {
		t.Fatalf("Claim() at maximum-TTL expiry = (%t, %v), want (true, nil)", claimed, err)
	}
}

func TestDeduplicatorRejectsUnrepresentableExpiry(t *testing.T) {
	unixToInternalSeconds := -(time.Time{}).Unix()
	seconds := int64(math.MaxInt64) - unixToInternalSeconds
	now := time.Unix(seconds, 0).UTC()
	if now.Unix() != seconds {
		t.Fatalf("test time did not round trip: got %d, want %d", now.Unix(), seconds)
	}
	store := state.NewMemoryStore()
	deduplicator := state.NewDeduplicator(store, time.Second)

	claimed, err := deduplicator.Claim(context.Background(), "event", now)
	if claimed || !errors.Is(err, state.ErrInvalidDeduplicator) {
		t.Fatalf("Claim() = (%t, %v), want (false, %v)", claimed, err, state.ErrInvalidDeduplicator)
	}
	if _, err := store.Load(context.Background(), "dedup/event"); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("Load() after rejected expiry error = %v, want %v", err, state.ErrNotFound)
	}
}

func TestDeduplicatorAcceptsUnixSecondBounds(t *testing.T) {
	unixToInternalSeconds := -(time.Time{}).Unix()
	maxUnixSeconds := int64(math.MaxInt64) - unixToInternalSeconds
	for _, test := range []struct {
		name string
		now  time.Time
	}{
		{name: "minimum", now: time.Unix(math.MinInt64, 123_456_788).UTC()},
		{name: "maximum", now: time.Unix(maxUnixSeconds, 123_456_788).UTC()},
	} {
		t.Run(test.name, func(t *testing.T) {
			deduplicator := state.NewDeduplicator(state.NewMemoryStore(), time.Nanosecond)
			claimed, err := deduplicator.Claim(context.Background(), "event", test.now)
			if err != nil || !claimed {
				t.Fatalf("first Claim() = (%t, %v), want (true, nil)", claimed, err)
			}
			claimed, err = deduplicator.Claim(context.Background(), "event", test.now)
			if err != nil || claimed {
				t.Fatalf("second Claim() = (%t, %v), want (false, nil)", claimed, err)
			}
		})
	}
}

func TestDeduplicatorRejectsInvalidConfigurationAndFingerprint(t *testing.T) {
	var typedNilStore *state.MemoryStore
	tests := []struct {
		name         string
		deduplicator *state.Deduplicator
		fingerprint  string
		now          time.Time
	}{
		{name: "nil store", deduplicator: state.NewDeduplicator(nil, time.Hour), fingerprint: "event", now: time.Now()},
		{name: "typed nil store", deduplicator: state.NewDeduplicator(typedNilStore, time.Hour), fingerprint: "event", now: time.Now()},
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

func TestDeduplicatorBoundsPersistentConflicts(t *testing.T) {
	store := &persistentConflictStore{}
	deduplicator := state.NewDeduplicator(store, time.Hour)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	claimed, err := deduplicator.Claim(ctx, "event", time.Now())
	if claimed || !errors.Is(err, state.ErrConflict) {
		t.Fatalf("Claim() = (%t, %v), want (false, %v)", claimed, err, state.ErrConflict)
	}
	if store.attempts.Load() > 128 {
		t.Fatalf("CompareAndSwap() attempts = %d, want bounded retries", store.attempts.Load())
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

func TestDeduplicatorRejectsNonCanonicalNanoseconds(t *testing.T) {
	store := state.NewMemoryStore()
	data := make([]byte, 12)
	binary.BigEndian.PutUint64(data[:8], uint64(time.Now().Unix()))
	binary.BigEndian.PutUint32(data[8:], 1_000_000_000)
	if _, err := store.CompareAndSwap(context.Background(), "dedup/event", 0, data); err != nil {
		t.Fatal(err)
	}
	deduplicator := state.NewDeduplicator(store, time.Hour)

	claimed, err := deduplicator.Claim(context.Background(), "event", time.Now())
	if claimed || !errors.Is(err, state.ErrCorruptState) {
		t.Fatalf("Claim() = (%t, %v), want (false, %v)", claimed, err, state.ErrCorruptState)
	}
}

func TestDeduplicatorRejectsUnrepresentablePersistedSecondsWithoutOverwrite(t *testing.T) {
	unixToInternalSeconds := -(time.Time{}).Unix()
	maxUnixSeconds := int64(math.MaxInt64) - unixToInternalSeconds
	for _, seconds := range []int64{maxUnixSeconds + 1, math.MaxInt64} {
		t.Run(strconv.FormatInt(seconds, 10), func(t *testing.T) {
			store := state.NewMemoryStore()
			data := make([]byte, 12)
			binary.BigEndian.PutUint64(data[:8], uint64(seconds))
			if _, err := store.CompareAndSwap(context.Background(), "dedup/event", 0, data); err != nil {
				t.Fatal(err)
			}
			deduplicator := state.NewDeduplicator(store, time.Hour)

			claimed, err := deduplicator.Claim(context.Background(), "event", time.Unix(100, 0))
			if claimed || !errors.Is(err, state.ErrCorruptState) {
				t.Fatalf("Claim() = (%t, %v), want (false, %v)", claimed, err, state.ErrCorruptState)
			}
			snapshot, err := store.Load(context.Background(), "dedup/event")
			if err != nil {
				t.Fatal(err)
			}
			if snapshot.Version != 1 {
				t.Fatalf("persisted Version = %d, want unchanged version 1", snapshot.Version)
			}
			if !bytes.Equal(snapshot.Data, data) {
				t.Fatalf("persisted Data = %x, want unchanged %x", snapshot.Data, data)
			}
		})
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

type persistentConflictStore struct {
	attempts atomic.Int32
}

func (*persistentConflictStore) Load(context.Context, string) (state.Snapshot, error) {
	return state.Snapshot{}, state.ErrNotFound
}

func (store *persistentConflictStore) CompareAndSwap(context.Context, string, uint64, []byte) (state.Snapshot, error) {
	store.attempts.Add(1)
	return state.Snapshot{}, state.ErrConflict
}
