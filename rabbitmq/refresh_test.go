package rabbitmq

import (
	"testing"
	"time"
)

// The refresh reads sooner only while an end is unread and the last tick worked: a tick that
// failed (no node, no leader, a read error) waits the whole status refresh, so an outage is not
// dialled every 500 ms.
func TestTheRefreshWaitsTheStatusRefreshAfterAFailedTick(t *testing.T) {
	refresh := 5 * time.Second
	for _, c := range []struct {
		outcome refreshOutcome
		want    time.Duration
	}{
		{endsKnown, refresh},
		{endsUnread, endsFirst},
		{refreshFailed, refresh},
	} {
		if got := nextRefresh(c.outcome, refresh); got != c.want {
			t.Fatalf("%v: waits %v, want %v", c.outcome, got, c.want)
		}
	}
	// Never longer than the status refresh itself.
	if got := nextRefresh(endsUnread, 100*time.Millisecond); got != 100*time.Millisecond {
		t.Fatalf("a short status refresh: %v", got)
	}
}

// A tick that cannot reach a node is a failed tick.
func TestARefreshThatReachesNoNodeFails(t *testing.T) {
	store, err := New(Config{Hosts: []string{"127.0.0.1:1"}, RequestTimeout: 500 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	s := &subscription{store: store, done: make(chan struct{}), parts: []*part{{segment: "0", stream: "s-0", active: true}}}
	if got := s.refreshHeads(); got != refreshFailed {
		t.Fatalf("got %v, want refreshFailed", got)
	}
}
