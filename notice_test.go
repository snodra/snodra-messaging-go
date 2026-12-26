package snodra

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/snodra/snodra-messaging-go/internal/fakehub"
	"github.com/snodra/snodra-messaging-go/internal/hubpb"
)

// noticeCounter is an Instrumentation counting the notices by kind and type.
type noticeCounter struct {
	NopInstrumentation
	mu     sync.Mutex
	counts map[[2]string]int
}

func (c *noticeCounter) NoticeReceived(kind, typ string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.counts == nil {
		c.counts = map[[2]string]int{}
	}
	c.counts[[2]string{kind, typ}]++
}

func (c *noticeCounter) count(kind, typ string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.counts[[2]string{kind, typ}]
}

// noticeFrame is a Notice about a command or query contract (response version 1).
func noticeFrame(kind hubpb.NoticeKind, typ string, payloadVersion uint32, message string) *hubpb.ServerMessage {
	return &hubpb.ServerMessage{Message: &hubpb.ServerMessage_Notice{Notice: &hubpb.Notice{
		Kind: kind, Type: typ, PayloadVersion: payloadVersion, ResponseVersion: 1, Message: message}}}
}

// noticeWarnings are the warn records of the notice log line about contract.
func noticeWarnings(logs *logRecorder, contract string) []slog.Record {
	logs.mu.Lock()
	defer logs.mu.Unlock()
	var out []slog.Record
	for _, r := range logs.records {
		if r.Level == slog.LevelWarn && r.Message == noticeLogMessage && attrOf(r, "contract") == contract {
			out = append(out, r)
		}
	}
	return out
}

// attrOf is the value of the attribute key of r as text, "" without one.
func attrOf(r slog.Record, key string) string {
	v := ""
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == key {
			v = a.Value.String()
			return false
		}
		return true
	})
	return v
}

// heardNotices is a notice callback keeping every notice.
type heardNotices struct {
	mu    sync.Mutex
	heard []Notice
}

func (h *heardNotices) keep(n Notice) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.heard = append(h.heard, n)
}

func (h *heardNotices) all() []Notice {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]Notice(nil), h.heard...)
}

func (h *heardNotices) awaitCount(t *testing.T, n int) []Notice {
	t.Helper()
	poll(t, func() bool { return len(h.all()) >= n })
	all := h.all()
	is(t, len(all), n)
	return all
}

func TestNoticeIsLoggedCountedAndPassedToCallback(t *testing.T) {
	hub := fakehub.Start(t)
	logs := &logRecorder{}
	counter := &noticeCounter{}
	heard := &heardNotices{}
	_, s := serving(t, hub, func(*App) {}, Logger(slog.New(logs)), Telemetry(counter), OnNotice(heard.keep))
	s.Send(t, &hubpb.ServerMessage{Message: &hubpb.ServerMessage_Notice{Notice: &hubpb.Notice{
		Kind: hubpb.NoticeKind_NOTICE_KIND_DEPRECATED, Type: "orders.PlaceOrder", PayloadVersion: 1,
		ResponseVersion: 2, Message: "use orders.PlaceOrder v2", RetireAtMs: 1_800_000_000_000}}})
	n := heard.awaitCount(t, 1)[0]
	is(t, n.Kind, NoticeDeprecated)
	is(t, n.Kind.String(), "deprecated")
	is(t, n.Type, "orders.PlaceOrder")
	is(t, n.PayloadVersion, uint32(1))
	is(t, n.ResponseVersion, uint32(2))
	is(t, n.Event, false)
	is(t, n.Message, "use orders.PlaceOrder v2")
	is(t, n.RetireAt.Equal(time.UnixMilli(1_800_000_000_000)), true)
	is(t, n.HubID, "hub-1")
	is(t, counter.count("deprecated", "orders.PlaceOrder"), 1)
	lines := noticeWarnings(logs, "orders.PlaceOrder v1 (response v2)")
	is(t, len(lines), 1)
	is(t, attrOf(lines[0], "hub_id"), "hub-1")
	is(t, attrOf(lines[0], "kind"), "deprecated")
	is(t, attrOf(lines[0], "type"), "orders.PlaceOrder")
	is(t, attrOf(lines[0], "message"), "use orders.PlaceOrder v2")
	is(t, attrOf(lines[0], "retire_at"), "2027-01-15T08:00:00.000Z")

	// An event contract: no response version, no retirement date.
	s.Send(t, &hubpb.ServerMessage{Message: &hubpb.ServerMessage_Notice{Notice: &hubpb.Notice{
		Kind: hubpb.NoticeKind_NOTICE_KIND_INCOMPATIBLE, Type: "orders.OrderPlaced", PayloadVersion: 3,
		Event: true, Message: "breaks BACKWARD"}}})
	n = heard.awaitCount(t, 2)[1]
	is(t, n.Kind, NoticeIncompatible)
	is(t, n.Event, true)
	is(t, n.RetireAt.IsZero(), true)
	lines = noticeWarnings(logs, "event orders.OrderPlaced v3")
	is(t, len(lines), 1)
	is(t, attrOf(lines[0], "retire_at"), "")
	is(t, counter.count("incompatible", "orders.OrderPlaced"), 1)
}

func TestNoticeLoggedOncePerContractPerSession(t *testing.T) {
	hub := fakehub.Start(t)
	logs := &logRecorder{}
	counter := &noticeCounter{}
	heard := &heardNotices{}
	app, s := serving(t, hub, func(*App) {}, Logger(slog.New(logs)), Telemetry(counter), OnNotice(heard.keep))
	for range 3 {
		s.Send(t, noticeFrame(hubpb.NoticeKind_NOTICE_KIND_DEPRECATED, "orders.Find", 1, "deprecated"))
	}
	// Another payload version is another contract, another kind another key.
	s.Send(t, noticeFrame(hubpb.NoticeKind_NOTICE_KIND_DEPRECATED, "orders.Find", 2, "deprecated"))
	s.Send(t, noticeFrame(hubpb.NoticeKind_NOTICE_KIND_INCOMPATIBLE, "orders.Find", 1, "breaks"))
	heard.awaitCount(t, 5)
	is(t, len(noticeWarnings(logs, "orders.Find v1 (response v1)")), 2) // deprecated, incompatible
	is(t, len(noticeWarnings(logs, "orders.Find v2 (response v1)")), 1)
	is(t, counter.count("deprecated", "orders.Find"), 4) // every notice is counted

	// A new stream session logs it again.
	s.Close(codes.Unavailable, "restart")
	s = hub.Next(t)
	s.RecvRegister(t)
	s.Ack(t, fakehub.Ack("hub-1"))
	is(t, app.Ready(ctxWithin(t, 2*time.Second)), nil)
	s.Send(t, noticeFrame(hubpb.NoticeKind_NOTICE_KIND_DEPRECATED, "orders.Find", 1, "deprecated"))
	heard.awaitCount(t, 6)
	is(t, len(noticeWarnings(logs, "orders.Find v1 (response v1)")), 3)
}

func TestUnknownNoticeKindIsCountedAsUnknown(t *testing.T) {
	hub := fakehub.Start(t)
	logs := &logRecorder{}
	counter := &noticeCounter{}
	heard := &heardNotices{}
	app, s := serving(t, hub, func(*App) {}, Logger(slog.New(logs)), Telemetry(counter), OnNotice(heard.keep))
	// A kind a later hub added, none at all, and a negative one.
	for _, k := range []hubpb.NoticeKind{7, 0, -1} {
		s.Send(t, noticeFrame(k, "orders.Later", 1, "something new"))
	}
	for _, n := range heard.awaitCount(t, 3) {
		is(t, n.Kind, NoticeUnknown)
	}
	is(t, counter.count("unknown", "orders.Later"), 3)
	lines := noticeWarnings(logs, "orders.Later v1 (response v1)")
	is(t, len(lines), 1)
	is(t, attrOf(lines[0], "kind"), "unknown")
	is(t, NoticeKind(42).String(), "unknown")
	// Never a closed stream.
	hub.NoStreamWithin(t, 200*time.Millisecond)
	is(t, fmt.Sprint(app.HubIDs()), "[hub-1]")
}

func TestNoticeCallbackFailureDoesNotBreakTheStream(t *testing.T) {
	hub := fakehub.Start(t)
	logs := &logRecorder{}
	heard := &heardNotices{}
	_, s := serving(t, hub, func(a *App) {
		is(t, CommandHandler(a, func(context.Context, PlaceOrder) (Empty, error) { return Empty{}, nil }), nil)
	}, Logger(slog.New(logs)), OnNotice(func(n Notice) { panic("callback broke on " + n.Type) }), OnNotice(heard.keep))
	s.Send(t, noticeFrame(hubpb.NoticeKind_NOTICE_KIND_DEPRECATED, "orders.First", 1, "old"))
	s.Send(t, noticeFrame(hubpb.NoticeKind_NOTICE_KIND_DEPRECATED, "orders.Second", 1, "old"))
	heard.awaitCount(t, 2)
	poll(t, func() bool { return logs.count(slog.LevelWarn, noticeCallbackPanicked) == 2 })
	logs.mu.Lock()
	for _, r := range logs.records {
		if r.Message == noticeCallbackPanicked {
			if !strings.HasPrefix(attrOf(r, "panic"), "callback broke on orders.") || !strings.Contains(attrOf(r, "stack"), "goroutine") {
				t.Errorf("panic %q, stack %q", attrOf(r, "panic"), attrOf(r, "stack"))
			}
			is(t, attrOf(r, "callback"), "1")
		}
	}
	logs.mu.Unlock()
	// The stream still serves requests.
	s.Send(t, command("r-1", "orders.PlaceOrder", `{}`))
	is(t, s.RecvReply(t).GetRequestId(), "r-1")
	// And later notices still reach the callbacks.
	s.Send(t, noticeFrame(hubpb.NoticeKind_NOTICE_KIND_DEPRECATED, "orders.Third", 1, "old"))
	heard.awaitCount(t, 3)
	hub.NoStreamWithin(t, 100*time.Millisecond)
}

func TestANoticeBeforeTheRegisterAckIsHandledTheSameWay(t *testing.T) {
	hub := fakehub.Start(t)
	logs := &logRecorder{}
	counter := &noticeCounter{}
	heard := &heardNotices{}
	app := startApp(t, HubAddress(hub.Addr()), Logger(slog.New(logs)), Telemetry(counter), OnNotice(heard.keep))
	s := hub.Next(t)
	s.RecvRegister(t)
	s.Send(t, noticeFrame(hubpb.NoticeKind_NOTICE_KIND_DEPRECATED, "orders.Early", 1, "early"))
	n := heard.awaitCount(t, 1)[0]
	is(t, n.HubID, hub.Addr()) // the address stands for the hub before its ack
	is(t, len(app.HubIDs()), 0)
	lines := noticeWarnings(logs, "orders.Early v1 (response v1)")
	is(t, len(lines), 1)
	is(t, attrOf(lines[0], "hub_id"), hub.Addr())
	is(t, counter.count("deprecated", "orders.Early"), 1)
	s.Ack(t, fakehub.Ack("hub-1"))
	is(t, app.Ready(ctxWithin(t, time.Second)), nil)
}

func TestOnNoticeNeedsAFunction(t *testing.T) {
	_, err := New(ServiceName("orders-service"), HubAddress("127.0.0.1:7000"), OnNotice(nil))
	if err == nil || !strings.Contains(err.Error(), "OnNotice needs a function") {
		t.Fatalf("got %v", err)
	}
}

// The shutdown waits at most its bound for the queued notices: past it no callback starts (one
// already running completes) and the notices left are dropped, logged at debug with their count.
func TestShutdownWaitsForTheQueuedNoticesWithinTheBound(t *testing.T) {
	logs := &logRecorder{}
	var started, finished atomic.Int32
	l := newNoticeLane([]func(Notice){func(Notice) {
		started.Add(1)
		time.Sleep(150 * ms)
		finished.Add(1)
	}}, slog.New(logs))
	for i := range 10 {
		l.received(Notice{Type: fmt.Sprintf("t.N%d", i)})
	}
	l.close(context.Background(), 400*ms)
	atReturn := started.Load()
	if atReturn < 1 || atReturn > 9 {
		t.Fatalf("%d callbacks started", atReturn)
	}
	time.Sleep(500 * ms)
	is(t, started.Load(), atReturn)  // no callback starts after close
	is(t, finished.Load(), atReturn) // the one running completes
	poll(t, func() bool { return logs.count(slog.LevelDebug, noticesDropped) == 1 })
	logs.mu.Lock()
	for _, r := range logs.records {
		if r.Message == noticesDropped {
			is(t, attrOf(r, "notices"), fmt.Sprint(10-atReturn))
		}
	}
	logs.mu.Unlock()
	// Nothing is queued after close.
	l.received(Notice{Type: "t.Late"})
	time.Sleep(200 * ms)
	is(t, started.Load(), atReturn)
}

// A callback the lane committed to just before the shutdown's wait ran out has started by the
// time close returns: it counts as running, never as one starting after the shutdown.
func TestACallbackCommittedBeforeTheStopStartsBeforeCloseReturns(t *testing.T) {
	logs := &logRecorder{}
	var started atomic.Int32
	l := newNoticeLane([]func(Notice){func(Notice) { started.Add(1) }}, slog.New(logs))
	gap := make(chan struct{})
	l.beforeCall = func() {
		close(gap)
		time.Sleep(300 * ms) // close times out in here
	}
	l.received(Notice{Type: "t.Gap"})
	<-gap
	start := time.Now()
	l.close(context.Background(), 50*ms)
	// close waited for the committed callback to be entered (past the 300 ms gap), so it did not
	// start after close returned.
	within(t, time.Since(start), 250*ms, 2*s)
	poll(t, func() bool { return started.Load() == 1 })
	logs.mu.Lock()
	for _, r := range logs.records {
		if r.Message == noticesDropped {
			is(t, attrOf(r, "running"), "1")
			is(t, attrOf(r, "notices"), "0")
		}
	}
	logs.mu.Unlock()
	is(t, logs.count(slog.LevelDebug, noticesDropped), 1)
}

func TestShutdownDeliversTheQueuedNoticesWithinTheBound(t *testing.T) {
	var finished atomic.Int32
	l := newNoticeLane([]func(Notice){func(Notice) {
		time.Sleep(20 * ms)
		finished.Add(1)
	}}, slog.New(&logRecorder{}))
	for range 5 {
		l.received(Notice{})
	}
	l.close(context.Background(), noticeDrainTimeout)
	is(t, finished.Load(), int32(5))
	// Without a notice the close returns at once.
	start := time.Now()
	newNoticeLane([]func(Notice){func(Notice) {}}, slog.New(&logRecorder{})).close(context.Background(), noticeDrainTimeout)
	within(t, time.Since(start), 0, 50*ms)
}

// App.Shutdown stops the lane: a callback stuck past the bound does not hold it longer, and the
// notice queued behind it never reaches a callback.
func TestShutdownStopsTheNoticeCallbacks(t *testing.T) {
	hub := fakehub.Start(t)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	var calls atomic.Int32
	app, s := serving(t, hub, func(*App) {}, OnNotice(func(Notice) {
		if calls.Add(1) == 1 {
			<-release
		}
	}))
	s.Send(t, noticeFrame(hubpb.NoticeKind_NOTICE_KIND_DEPRECATED, "orders.Stuck", 1, "old"))
	s.Send(t, noticeFrame(hubpb.NoticeKind_NOTICE_KIND_DEPRECATED, "orders.Behind", 1, "old"))
	poll(t, func() bool { return calls.Load() == 1 })
	time.Sleep(50 * ms) // the second notice is queued
	start := time.Now()
	is(t, app.Shutdown(ctxWithin(t, 5*time.Second)), nil)
	within(t, time.Since(start), noticeDrainTimeout, noticeDrainTimeout+time.Second)
	time.Sleep(100 * ms)
	is(t, calls.Load(), int32(1))
}

func TestNoticeRetiringPastYear9999HasNoDate(t *testing.T) {
	at := func(ms int64) time.Time { return noticeOf(&hubpb.Notice{RetireAtMs: ms}, "hub-1").RetireAt }
	for _, ms := range []int64{253402300800000, math.MaxInt64, 0, -5} {
		if got := at(ms); !got.IsZero() {
			t.Errorf("retire_at_ms %d: want no date, got %v", ms, got)
		}
	}
	if got, want := at(253402300799999), time.Date(9999, 12, 31, 23, 59, 59, 999_000_000, time.UTC); !got.Equal(want) {
		t.Errorf("retire_at_ms 253402300799999: got %v, want %v", got, want)
	}
}
