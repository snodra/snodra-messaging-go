package rabbitmq

import (
	"errors"
	"strings"
	"testing"

	snodra "github.com/snodra/snodra-messaging-go"
)

func TestShouldStoreOffset(t *testing.T) {
	for _, c := range []struct {
		has    bool
		last   uint64
		offset uint64
		want   bool
	}{
		{false, 0, 0, true},
		{false, 0, 7, true},
		{true, 7, 7, false},
		{true, 7, 6, false},
		{true, 7, 8, true},
	} {
		if got := shouldStoreOffset(c.has, c.last, c.offset); got != c.want {
			t.Fatalf("shouldStoreOffset(has %t, last %d, offset %d): got %t, want %t", c.has, c.last, c.offset, got, c.want)
		}
	}
}

// B6/B7: an ack or a redelivery at or past the head is invalid; a redelivery ahead of the next
// position is invalid, and the next one itself changes nothing.
func TestARedeliveryOnlyMovesBackAndNothingPassesTheHead(t *testing.T) {
	delivery := func(position string) snodra.Delivery { return snodra.Delivery{Segment: "0", Position: position} }
	p := &part{segment: "0", active: true, next: 8, hasNext: true, head: 8, hasHead: true,
		inflight: []snodra.Delivery{delivery("4")}, ready: []snodra.Delivery{delivery("5"), delivery("6")}}
	s := &subscription{parts: []*part{p}, notify: make(chan struct{}, 1)}
	for _, position := range []string{"8", "9"} {
		if err := s.Ack("0", position); !errors.Is(err, snodra.ErrInvalid) {
			t.Fatalf("ack %s: %v", position, err)
		}
		if err := s.Redeliver("0", position); !errors.Is(err, snodra.ErrInvalid) {
			t.Fatalf("redeliver %s: %v", position, err)
		}
	}
	if err := s.Redeliver("0", "6"); !errors.Is(err, snodra.ErrInvalid) || !strings.Contains(err.Error(), "only moves back") {
		t.Fatalf("redeliver ahead of the next (5): %v", err)
	}
	if err := s.Redeliver("0", "5"); err != nil {
		t.Fatalf("redeliver the next: %v", err)
	}
	if err := s.Redeliver("0", "4"); err != nil {
		t.Fatalf("redeliver back: %v", err)
	}
	if got := p.ready[0].Position; got != "4" {
		t.Fatalf("the next delivery is %s, want 4", got)
	}
}
