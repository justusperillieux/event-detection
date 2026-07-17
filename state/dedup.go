package state

import (
	"context"
	"encoding/binary"
	"errors"
	"reflect"
	"time"
)

const (
	encodedExpiryBytes = 8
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

		if _, err := deduplicator.store.CompareAndSwap(ctx, key, version, encodeExpiry(now.Add(deduplicator.ttl))); err == nil {
			return true, nil
		} else if !errors.Is(err, ErrConflict) {
			return false, err
		}
	}
	return false, ErrConflict
}

func encodeExpiry(expiresAt time.Time) []byte {
	data := make([]byte, encodedExpiryBytes)
	binary.BigEndian.PutUint64(data, uint64(expiresAt.UnixNano()))
	return data
}

func decodeExpiry(data []byte) (time.Time, error) {
	if len(data) != encodedExpiryBytes {
		return time.Time{}, ErrCorruptState
	}
	return time.Unix(0, int64(binary.BigEndian.Uint64(data))).UTC(), nil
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
