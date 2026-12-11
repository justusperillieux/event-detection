package window_test

import (
	"fmt"
	"testing"
	"time"

	eventdetection "github.com/justusperillieux/event-detection"
	"github.com/justusperillieux/event-detection/window"
)

func FuzzWindowNeverExceedsLimitAndRemainsOrdered(f *testing.F) {
	f.Add(uint8(5), int64(100), []byte{3, 1, 2})
	f.Fuzz(func(t *testing.T, rawLimit uint8, rawUnix int64, offsets []byte) {
		limit := int(rawLimit%32) + 1
		observationWindow, err := window.New[int](time.Minute, limit)
		if err != nil {
			t.Fatal(err)
		}
		base := time.Unix(rawUnix%1_000_000_000, 0)
		for index, offset := range offsets {
			observation, err := eventdetection.NewObservation(
				fmt.Sprintf("observation-%06d", index),
				base.Add(time.Duration(int(offset)-128)*time.Millisecond),
				index,
				nil,
			)
			if err != nil {
				t.Fatal(err)
			}
			observationWindow.Add(observation)
		}

		got := observationWindow.Snapshot(base.Add(time.Second))
		if len(got) > limit {
			t.Fatalf("Snapshot() length = %d, limit = %d", len(got), limit)
		}
		for index := 1; index < len(got); index++ {
			previous, current := got[index-1], got[index]
			if current.ObservedAt.Before(previous.ObservedAt) || (current.ObservedAt.Equal(previous.ObservedAt) && current.ID < previous.ID) {
				t.Fatalf("Snapshot() is not ordered at indexes %d and %d", index-1, index)
			}
		}
	})
}
