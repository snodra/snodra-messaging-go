package snodra

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/snodra/snodra-messaging-go/internal/hubpb"
)

// Hub notices (ServerMessage.notice): a hub with the snodra-catalog add-on tells the instance
// something about a contract it uses (deprecated, incompatible with its type's compatibility
// policy). Informational: the instance logs it, counts it and keeps working.
//
// A stream logs each one at warn once per (kind, type, payload version, response version, event)
// (the hub sends one at most once per contract per session per hour), before its RegisterAck as
// after it, counts it ([Instrumentation].NoticeReceived) and queues it for the [OnNotice]
// callbacks. They run on one goroutine of their own, one notice at a time in arrival order over
// every hub, never on a stream's read loop; a callback that panics is logged and the next one runs
// as usual. [App.Shutdown] waits at most noticeDrainTimeout for the queued notices; past it no
// callback starts any more (one already running is not interrupted) and the notices left are
// dropped (logged at debug with their count).

// noticeDrainTimeout is how long the shutdown waits for the callbacks of the queued notices.
const noticeDrainTimeout = time.Second

// The log messages of the notices.
const (
	noticeLogMessage       = "the hub sent a notice about a contract this instance uses"
	noticeCallbackPanicked = "a hub notice callback panicked; the next one runs as usual"
	noticesDropped         = "hub notice callbacks still running after the shutdown's wait; the notices left are dropped"
)

// NoticeKind is what a hub notice is about (Notice.kind). A later release may name a kind a
// later hub adds; until then it is NoticeUnknown.
type NoticeKind int

const (
	// NoticeUnknown is a kind this library does not know (a later hub), or none.
	NoticeUnknown NoticeKind = iota
	// NoticeDeprecated: a contract this instance sends, serves or consumes is deprecated.
	NoticeDeprecated
	// NoticeIncompatible: a contract this instance registered breaks its type's compatibility
	// policy.
	NoticeIncompatible
)

// String is the kind's label: "deprecated", "incompatible" or "unknown".
func (k NoticeKind) String() string {
	switch k {
	case NoticeDeprecated:
		return "deprecated"
	case NoticeIncompatible:
		return "incompatible"
	default:
		return "unknown"
	}
}

// noticeKindOf is the kind of the raw Notice.kind: a value this library does not know,
// UNSPECIFIED included, is NoticeUnknown.
func noticeKindOf(k hubpb.NoticeKind) NoticeKind {
	switch k {
	case hubpb.NoticeKind_NOTICE_KIND_DEPRECATED:
		return NoticeDeprecated
	case hubpb.NoticeKind_NOTICE_KIND_INCOMPATIBLE:
		return NoticeIncompatible
	default:
		return NoticeUnknown
	}
}

// Notice is what a hub told this instance about a contract it uses (see [OnNotice]).
type Notice struct {
	Kind NoticeKind
	// Type is the contract's message type.
	Type           string
	PayloadVersion uint32
	// ResponseVersion is 0 for an event contract.
	ResponseVersion uint32
	// Event is true for an event contract.
	Event bool
	// Message is the hub's human-readable text.
	Message string
	// RetireAt is when the contract is retired; the zero time without a retirement date (a
	// retire_at_ms of 0 or less, or past 9999-12-31T23:59:59.999Z, maxRetireAtMs).
	RetireAt time.Time
	// HubID is the hub that sent it: its RegisterAck.hub_id, or its address (host:port) before
	// the stream's RegisterAck.
	HubID string
}

// maxRetireAtMs is 9999-12-31T23:59:59.999Z in epoch milliseconds: a later retire_at_ms is no
// retirement date, as in every library.
const maxRetireAtMs = 253_402_300_799_999

func noticeOf(n *hubpb.Notice, hubID string) Notice {
	out := Notice{
		Kind:            noticeKindOf(n.GetKind()),
		Type:            n.GetType(),
		PayloadVersion:  n.GetPayloadVersion(),
		ResponseVersion: n.GetResponseVersion(),
		Event:           n.GetEvent(),
		Message:         n.GetMessage(),
		HubID:           hubID,
	}
	if ms := n.GetRetireAtMs(); ms > 0 && ms <= maxRetireAtMs {
		out.RetireAt = time.UnixMilli(ms).UTC()
	}
	return out
}

// contract names the contract as the log line does: "event <type> v<n>", or
// "<type> v<n> (response v<m>)".
func (n Notice) contract() string {
	if n.Event {
		return fmt.Sprintf("event %s v%d", n.Type, n.PayloadVersion)
	}
	return fmt.Sprintf("%s v%d (response v%d)", n.Type, n.PayloadVersion, n.ResponseVersion)
}

// noticeKey is what a stream logs a notice once per.
type noticeKey struct {
	kind                            NoticeKind
	typ                             string
	payloadVersion, responseVersion uint32
	event                           bool
}

func (n Notice) key() noticeKey {
	return noticeKey{n.Kind, n.Type, n.PayloadVersion, n.ResponseVersion, n.Event}
}

// OnNotice calls f with every notice a hub sends about a contract this instance uses: one a hub
// with the snodra-catalog add-on sends when such a contract is deprecated or breaks its type's
// compatibility policy. Each notice is also logged at warn (once per kind and contract per hub
// stream) and counted ([Instrumentation].NoticeReceived) with or without a callback. The
// callbacks run in the order given, one notice at a time in arrival order, on a goroutine of the
// library, never on a hub stream's read loop: one that blocks holds up only the notices behind
// it, and one that panics is logged and the next one runs as usual. Repeated calls add callbacks.
// A notice never stops the instance.
func OnNotice(f func(Notice)) Option {
	return func(c *config) error {
		if f == nil {
			return errors.New("snodra: OnNotice needs a function")
		}
		c.noticeCallbacks = append(c.noticeCallbacks, f)
		return nil
	}
}

// notice handles a Notice that arrived on a stream of c, on its read loop: logged once per key
// per stream (logged), counted, and queued for the callbacks. hubID is the stream's hub (its
// address before the ack).
func (c *hubConn) notice(m *hubpb.Notice, hubID string, logged map[noticeKey]struct{}) {
	n := noticeOf(m, hubID)
	if _, seen := logged[n.key()]; !seen {
		logged[n.key()] = struct{}{}
		attrs := []any{"hub_id", n.HubID, "kind", n.Kind.String(), "type", n.Type, "contract", n.contract(), "message", n.Message}
		if !n.RetireAt.IsZero() {
			attrs = append(attrs, "retire_at", eventTimestamp(n.RetireAt))
		}
		c.log.Warn(noticeLogMessage, attrs...)
	}
	c.app.tel.noticeReceived(n.Kind.String(), n.Type)
	c.app.notices.received(n)
}

// noticeLane delivers the notices to the callbacks, from one goroutine started by the first
// notice (see the comment at the top of this file).
type noticeLane struct {
	callbacks []func(Notice)
	log       *slog.Logger

	mu      sync.Mutex
	queue   []Notice
	running bool // the goroutine was started
	closed  bool // nothing is queued any more
	stopped bool // no callback starts any more
	// inCall is set, under mu, by the same lock that found stopped false, and cleared when the
	// callback returned; entered is set (and entering broadcast) right before the callback is
	// called. A callback the lane committed to before close set stopped counts as running: close
	// waits until it has entered (no user code runs in between), so none starts after close.
	inCall, entered bool
	entering        *sync.Cond // on mu
	// beforeCall, when set (tests), runs between the commitment to a callback and its call.
	beforeCall func()
	wake       chan struct{} // a notice was queued, or the lane was closed (buffered)
	done       chan struct{} // closed when the goroutine returned
}

func newNoticeLane(callbacks []func(Notice), log *slog.Logger) *noticeLane {
	l := &noticeLane{callbacks: callbacks, log: log, wake: make(chan struct{}, 1), done: make(chan struct{})}
	l.entering = sync.NewCond(&l.mu)
	return l
}

func (l *noticeLane) signal() {
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

// received queues n for the callbacks; it never blocks. Nothing is queued without a callback or
// once the lane is closed.
func (l *noticeLane) received(n Notice) {
	if len(l.callbacks) == 0 {
		return
	}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	l.queue = append(l.queue, n)
	if !l.running {
		l.running = true
		go l.deliver()
	}
	l.mu.Unlock()
	l.signal()
}

// deliver is the lane's goroutine: one notice at a time, each callback in order, until the lane
// is closed and empty or stopped.
func (l *noticeLane) deliver() {
	defer close(l.done)
	for {
		l.mu.Lock()
		if l.stopped || l.closed && len(l.queue) == 0 {
			l.mu.Unlock()
			return
		}
		if len(l.queue) == 0 {
			l.mu.Unlock()
			<-l.wake
			continue
		}
		n := l.queue[0]
		l.queue[0] = Notice{}
		l.queue = l.queue[1:]
		l.mu.Unlock()
		for i, f := range l.callbacks {
			l.mu.Lock()
			if l.stopped {
				l.mu.Unlock()
				return
			}
			l.inCall = true
			l.mu.Unlock()
			if l.beforeCall != nil {
				l.beforeCall()
			}
			l.mu.Lock()
			l.entered = true
			l.entering.Broadcast()
			l.mu.Unlock()
			l.call(i, f, n)
			l.mu.Lock()
			l.inCall, l.entered = false, false
			l.mu.Unlock()
		}
	}
}

// call runs the callback number i (from 0) on n; a panic is logged with its stack, and the lane
// goes on.
func (l *noticeLane) call(i int, f func(Notice), n Notice) {
	defer func() {
		if r := recover(); r != nil {
			l.log.Warn(noticeCallbackPanicked, "callback", i+1, "kind", n.Kind.String(), "type", n.Type,
				"panic", fmt.Sprint(r), "stack", string(debug.Stack()))
		}
	}()
	f(n)
}

// close queues nothing more and gives the queued notices at most bound (less when ctx ends
// first) to be delivered: past it the lane starts no callback any more (one already running is
// not interrupted) and drops the rest, logged at debug with their count. Once it returns, no
// callback starts: the stop is decided under the lock the lane takes before each callback, so a
// callback is either committed to before it, and then entered before close returns (counted as
// running, "running" in the log), or never called.
func (l *noticeLane) close(ctx context.Context, bound time.Duration) {
	l.mu.Lock()
	l.closed = true
	running := l.running
	l.mu.Unlock()
	if !running {
		return
	}
	l.signal()
	timer := time.NewTimer(bound)
	defer timer.Stop()
	select {
	case <-l.done:
		return
	case <-timer.C:
	case <-ctx.Done():
	}
	l.mu.Lock()
	l.stopped = true
	left, busy := len(l.queue), 0
	if l.inCall {
		busy = 1
	}
	for l.inCall && !l.entered {
		l.entering.Wait()
	}
	l.queue = nil
	l.mu.Unlock()
	l.log.Debug(noticesDropped, "notices", left, "running", busy, "waited", DurationText(bound))
}
