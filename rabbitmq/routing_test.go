package rabbitmq

import (
	"errors"
	"testing"

	snodra "github.com/snodra/snodra-messaging-go"
)

// The stream clients' hash routing is murmur3 x86_32 of the routing key with seed 104729, taken
// unsigned, modulo the partitions. A signed modulo gives another partition for order-7.
func TestKeysHashToTheStreamClientsPartition(t *testing.T) {
	for _, pinned := range []struct {
		key       string
		hash      uint32
		partition int
	}{
		{"order-1", 0x3163ba7a, 0},
		{"order-2", 0x4aa7bf62, 2},
		{"customer-123", 0x6fabe837, 5},
		{"order-7", 0x813d1adb, 3},
		{"", 0xc6757d56, 4},
	} {
		if got := murmur3([]byte(pinned.key)); got != pinned.hash {
			t.Fatalf("the hash of %q: got 0x%08x, want 0x%08x", pinned.key, got, pinned.hash)
		}
		if got := partitionIndex(pinned.key, 6); got != pinned.partition {
			t.Fatalf("the partition of %q among 6: got %d, want %d", pinned.key, got, pinned.partition)
		}
	}
	var signedHash uint32 = 0x813d1adb
	if got := int(int32(signedHash) % 6); got == 3 {
		t.Fatalf("the signed modulo no longer differs from the pinned partition (%d)", got)
	} else if want := partitionIndex("order-7", 6); want != 3 {
		t.Fatalf("order-7: got %d, want 3", want)
	}
}

func TestAnUnkeyedEventRoutesByItsID(t *testing.T) {
	key := "order-42"
	if got := routingKey(&key, "e-1"); got != "order-42" {
		t.Fatalf("a keyed event routes by its key, got %q", got)
	}
	if got := routingKey(nil, "e-1"); got != "e-1" {
		t.Fatalf("an unkeyed event routes by its id, got %q", got)
	}
}

func TestSegmentsArePartitionSuffixes(t *testing.T) {
	for _, pinned := range []struct {
		source string
		stream string
		want   string
	}{
		{"snodra.events", "snodra.events-0", "0"},
		{"snodra.events", "snodra.events-11", "11"},
		{"snodra.events", "snodra.events-eu", "eu"},
		{"snodra.events", "other-3", "other-3"},
		{"snodra.events", "snodra.events-", "snodra.events-"},
	} {
		if got := segmentOf(pinned.source, pinned.stream); got != pinned.want {
			t.Fatalf("segmentOf(%q, %q): got %q, want %q", pinned.source, pinned.stream, got, pinned.want)
		}
	}
}

// SG-38, B15: a position is a canonical decimal offset from 0 to 2^63-1; Compare, ack, redeliver
// and a reset target refuse anything else as invalid.
func TestPositionsAreCanonicalOffsets(t *testing.T) {
	store := &EventStore{}
	for _, pinned := range []struct {
		a, b string
		want int
	}{
		{"1", "2", -1},
		{"2", "10", -1},
		{"10", "2", 1},
		{"7", "7", 0},
		{"0", "9223372036854775807", -1},
	} {
		got, err := store.Compare("0", pinned.a, pinned.b)
		if err != nil || (got < 0) != (pinned.want < 0) || (got > 0) != (pinned.want > 0) {
			t.Fatalf("Compare(%q, %q): got %d, %v, want sign %d", pinned.a, pinned.b, got, err, pinned.want)
		}
	}
	for _, bad := range []string{"", "x", "007", "+5", "-1", "9223372036854775808", "18446744073709551615"} {
		if _, err := store.Compare("0", bad, "0"); !errors.Is(err, snodra.ErrInvalid) {
			t.Fatalf("Compare(%q): %v", bad, err)
		}
		if _, err := parseOffset(bad); !errors.Is(err, snodra.ErrInvalid) {
			t.Fatalf("parseOffset(%q): %v", bad, err)
		}
	}
}
