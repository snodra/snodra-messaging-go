package main

import (
	"sync"

	snodra "github.com/snodra/snodra-messaging-go"
)

// maxNotices is how many hub notices conformance.View lists: the newest.
const maxNotices = 16

// notices keeps the hub notices this instance received, for conformance.View.
type notices struct {
	mu       sync.Mutex
	received []snodra.Notice
}

func newNotices() *notices { return &notices{} }

// keep is the OnNotice callback.
func (n *notices) keep(notice snodra.Notice) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.received = append(n.received, notice)
	if len(n.received) > maxNotices {
		n.received = append([]snodra.Notice(nil), n.received[len(n.received)-maxNotices:]...)
	}
}

// view is the notices kept, oldest first, as conformance.View lists them.
func (n *notices) view() []NoticeView {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]NoticeView, 0, len(n.received))
	for _, r := range n.received {
		out = append(out, NoticeView{Kind: r.Kind.String(), Type: r.Type, PayloadVersion: r.PayloadVersion,
			ResponseVersion: r.ResponseVersion, Event: r.Event, Message: r.Message})
	}
	return out
}
