package state

import (
	"errors"
	"math"
	"testing"
	"time"
)

func TestEncodeExpiryEnforcesRepresentableUnixSecondBounds(t *testing.T) {
	unixToInternalSeconds := -(time.Time{}).Unix()
	maxUnixSeconds := int64(math.MaxInt64) - unixToInternalSeconds

	for _, test := range []struct {
		name        string
		seconds     int64
		wantInvalid bool
	}{
		{name: "minimum", seconds: math.MinInt64},
		{name: "maximum", seconds: maxUnixSeconds},
		{name: "one above maximum", seconds: maxUnixSeconds + 1, wantInvalid: true},
		{name: "int64 maximum", seconds: math.MaxInt64, wantInvalid: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			encoded, err := encodeExpiry(time.Unix(test.seconds, 987_654_321).UTC())
			if test.wantInvalid {
				if encoded != nil || !errors.Is(err, ErrInvalidDeduplicator) {
					t.Fatalf("encodeExpiry() = (%x, %v), want (nil, %v)", encoded, err, ErrInvalidDeduplicator)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			decoded, err := decodeExpiry(encoded)
			if err != nil {
				t.Fatal(err)
			}
			if decoded.Unix() != test.seconds || decoded.Nanosecond() != 987_654_321 {
				t.Fatalf("decodeExpiry() = (%d, %d), want (%d, 987654321)", decoded.Unix(), decoded.Nanosecond(), test.seconds)
			}
		})
	}
}
