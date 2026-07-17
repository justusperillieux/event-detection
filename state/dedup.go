package state

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"reflect"
	"time"
)

const (
	encodedExpiryBytes = 12
	nanosPerSecond     = int64(time.Second)
	maxClaimAttempts   = 64
)

type Deduplicator struct {
	store Store
	ttl   time.Duration
}

func NewDeduplicator(store Store, ttl time.Duration) *Deduplicator {
	return &Deduplicator{store: store, ttl: ttl}
}

func (deduplicator *Deduplicator) Claim(ctx context.Context, fingerprint string, now time.Time) (bool, error) {
	if deduplicator == nil || isNilStore(deduplicator.store) || deduplicator.ttl <= 0 || fingerprint == "" || now.IsZero() {
		return false, ErrInvalidDeduplicator
	}
	expiresAt, err := addTTL(now, deduplicator.ttl)
	if err != nil {
		return false, err
	}
	encodedExpiry, err := encodeExpiry(expiresAt)
	if err != nil {
		return false, err
	}
	key := "dedup/" + fingerprint
	for range maxClaimAttempts {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		snapshot, err := deduplicator.store.Load(ctx, key)
		version := uint64(0)
		if err == nil {
			version = snapshot.Version
			expiresAt, err := decodeExpiry(snapshot.Data)
			if err != nil {
				return false, err
			}
			if expiresAt.After(now) {
				return false, nil
			}
		} else if !errors.Is(err, ErrNotFound) {
			return false, err
		}

		if _, err := deduplicator.store.CompareAndSwap(ctx, key, version, encodedExpiry); err == nil {
			return true, nil
		} else if !errors.Is(err, ErrConflict) {
			return false, err
		}
	}
	return false, ErrConflict
}

func encodeExpiry(expiresAt time.Time) ([]byte, error) {
	seconds, nanoseconds, ok := canonicalTimeParts(expiresAt)
	if !ok {
		return nil, ErrInvalidDeduplicator
	}
	data := make([]byte, encodedExpiryBytes)
	binary.BigEndian.PutUint64(data[:8], uint64(seconds))
	binary.BigEndian.PutUint32(data[8:], nanoseconds)
	return data, nil
}

func decodeExpiry(data []byte) (time.Time, error) {
	if len(data) != encodedExpiryBytes {
		return time.Time{}, ErrCorruptState
	}
	seconds := int64(binary.BigEndian.Uint64(data[:8]))
	nanoseconds := binary.BigEndian.Uint32(data[8:])
	if !isRepresentableUnixSecond(seconds) || nanoseconds >= uint32(nanosPerSecond) {
		return time.Time{}, ErrCorruptState
	}
	expiresAt := time.Unix(seconds, int64(nanoseconds)).UTC()
	decodedSeconds, decodedNanoseconds, ok := canonicalTimeParts(expiresAt)
	if !ok || decodedSeconds != seconds || decodedNanoseconds != nanoseconds {
		return time.Time{}, ErrCorruptState
	}
	return expiresAt, nil
}

func addTTL(now time.Time, ttl time.Duration) (time.Time, error) {
	seconds, nanoseconds, ok := canonicalTimeParts(now)
	if !ok {
		return time.Time{}, ErrInvalidDeduplicator
	}
	deltaSeconds := int64(ttl / time.Second)
	resultNanoseconds := int64(nanoseconds) + int64(ttl%time.Second)
	if resultNanoseconds >= nanosPerSecond {
		deltaSeconds++
		resultNanoseconds -= nanosPerSecond
	}
	if deltaSeconds > 0 && seconds > math.MaxInt64-deltaSeconds {
		return time.Time{}, ErrInvalidDeduplicator
	}
	resultSeconds := seconds + deltaSeconds
	if !isRepresentableUnixSecond(resultSeconds) {
		return time.Time{}, ErrInvalidDeduplicator
	}
	expiresAt := time.Unix(resultSeconds, resultNanoseconds).UTC()
	encodedSeconds, encodedNanoseconds, ok := canonicalTimeParts(expiresAt)
	if !ok || encodedSeconds != resultSeconds || encodedNanoseconds != uint32(resultNanoseconds) || !expiresAt.After(now) {
		return time.Time{}, ErrInvalidDeduplicator
	}
	return expiresAt, nil
}

func canonicalTimeParts(value time.Time) (int64, uint32, bool) {
	seconds := value.Unix()
	if !isRepresentableUnixSecond(seconds) {
		return 0, 0, false
	}
	nanoseconds := uint32(value.Nanosecond())
	roundTrip := time.Unix(seconds, int64(nanoseconds))
	if !roundTrip.Equal(value) {
		return 0, 0, false
	}
	return seconds, nanoseconds, true
}

func isRepresentableUnixSecond(seconds int64) bool {
	unixToInternalSeconds := -(time.Time{}).Unix()
	maxUnixSeconds := int64(math.MaxInt64) - unixToInternalSeconds
	return seconds <= maxUnixSeconds
}

func isNilStore(store Store) bool {
	if store == nil {
		return true
	}
	value := reflect.ValueOf(store)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}
