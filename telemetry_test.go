package snodra

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/snodra/snodra-messaging-go/internal/fakehub"
	"github.com/snodra/snodra-messaging-go/internal/hubpb"
	"github.com/snodra/snodra-messaging-go/internal/traceparent"
)

func TestRequestOutcomeLabels(t *testing.T) {
	cases := map[string]error{"ok": nil, "no_handler": &Error{Code: CodeNoHandler}, "timeout": &Error{Code: CodeTimeout},
		"handler_disconnected": &Error{Code: CodeHandlerDisconnected}, "resource_exhausted": &Error{Code: CodeResourceExhausted},
		"handler_error": &Error{Code: CodeHandlerError}, "denied": &Error{Code: CodePermissionDenied},
		"invalid_request": &Error{Code: CodeInvalidRequest}, "cancelled": &Error{Code: CodeCancelled},
		"unavailable": ErrOutcomeUnknown, "error": errors.New("x")}
	for want, err := range cases {
		is(t, requestOutcome(err), want)
	}
	is(t, requestOutcome(&Error{Code: CodeUnauthenticated}), "denied")
	is(t, requestOutcome(ErrNeverSent), "unavailable")
	is(t, requestOutcome(&Error{Code: Code(77)}), "handler_error") // an unknown code reads as HANDLER_ERROR
	is(t, requestOutcome(&undecodableReply{typ: "t", err: errors.New("x")}), "invalid_request")
	// The caller's own deadline: not "unavailable", whatever else the error wraps.
	is(t, requestOutcome(&localRefusal{ErrReservedHeader}), "invalid_request")
	is(t, requestOutcome(errors.Join(ErrOutcomeUnknown, context.DeadlineExceeded)), "timeout")
}

// recorder is an Instrumentation keeping what it is told.
type recorder struct {
	NopInstrumentation
	mu       sync.Mutex
	requests []requestRecord
	tokens   []string
	rotated  int
	refresh  int
	read     func() Gauges
	handling []Handling
	dones    []error
	inject   func(ctx context.Context, h map[string]string)
	outbox   []string
	consumed []consumedRecord
	handled  []handledRecord
}

type requestRecord struct {
	kind, typ, outcome string
	took               time.Duration
}

type consumedRecord struct{ processor, typ, outcome string }

type handledRecord struct {
	processor, typ string
	took           time.Duration
}

func (r *recorder) OutboxPublished(outcome string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.outbox = append(r.outbox, outcome)
}

func (r *recorder) EventConsumed(processor, eventType, outcome string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.consumed = append(r.consumed, consumedRecord{processor, eventType, outcome})
}

func (r *recorder) EventHandled(processor, eventType string, took time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.handled = append(r.handled, handledRecord{processor, eventType, took})
}

// events is what the recorder was told of the outbox and the consumers.
func (r *recorder) events() (outbox []string, consumed []consumedRecord, handled []handledRecord) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.outbox...), append([]consumedRecord(nil), r.consumed...),
		append([]handledRecord(nil), r.handled...)
}

// reader is the gauges' read function, once ObserveGauges was called.
func (r *recorder) reader() func() Gauges {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.read
}

func (r *recorder) RequestDone(kind, typ, outcome string, took time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.requests = append(r.requests, requestRecord{kind, typ, outcome, took})
}

func (r *recorder) TokenFetched(result string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tokens = append(r.tokens, result)
}

func (r *recorder) CertificateRotated() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rotated++
}

func (r *recorder) CredentialsRefreshSent() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.refresh++
}

func (r *recorder) ObserveGauges(read func() Gauges) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.read = read
}

func (r *recorder) StartHandling(ctx context.Context, h Handling) (context.Context, func(error)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.handling = append(r.handling, h)
	return ctx, func(err error) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.dones = append(r.dones, err)
	}
}

func (r *recorder) Inject(ctx context.Context, h map[string]string) {
	if r.inject != nil {
		r.inject(ctx, h)
	}
}

func (r *recorder) snapshot() (reqs []requestRecord, tokens []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]requestRecord(nil), r.requests...), append([]string(nil), r.tokens...)
}

func (r *recorder) count(f func(*recorder) int) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return f(r)
}

func TestOneRequestRecordPerCall(t *testing.T) {
	rec := &recorder{}
	app, _, s := sending(t, fakehub.Ack("hub-1"), Telemetry(rec))
	policy := RetryPolicy{MaxAttempts: 3, InitialBackoff: 10 * ms, Multiplier: 2, MaxBackoff: 100 * ms}
	sent := async(func() (Empty, error) {
		return Send[Empty](ctxWithin(t, 5*time.Second), app, PlaceOrder{}, Retry(policy))
	})
	for range 2 { // two refusals, retried
		s.Send(t, fakehub.HubError(s.RecvRequest(t).GetId(), hubpb.ErrorCode_NO_HANDLER, "nobody"))
	}
	s.Send(t, replyTo(s.RecvRequest(t).GetId(), `{}`))
	is(t, await(t, sent).err, nil)
	reqs, _ := rec.snapshot()
	is(t, len(reqs), 1)
	is(t, reqs[0].kind, "command")
	is(t, reqs[0].typ, "orders.PlaceOrder")
	is(t, reqs[0].outcome, "ok")
	within(t, reqs[0].took, 20*ms, 5*time.Second) // the backoffs are in it

	// A query that fails, and a call that never reaches a hub.
	q := async(func() (Receipt, error) { return Query[Receipt](ctxWithin(t, 5*time.Second), app, GetOrder{}) })
	s.Send(t, failWith(s.RecvRequest(t).GetId(), hubpb.ErrorCode_HANDLER_ERROR, "boom", ""))
	is(t, await(t, q).err != nil, true)
	reqs, _ = rec.snapshot()
	is(t, len(reqs), 2)
	is(t, reqs[1], requestRecord{"query", "orders.GetOrder", "handler_error", reqs[1].took})

	_, err := Send[Empty](context.Background(), app, PlaceOrder{}, Header("traceparent", "x"))
	is(t, errors.Is(err, ErrReservedHeader), true)
	reqs, _ = rec.snapshot()
	is(t, len(reqs), 2) // a call its options refused is no call
}

func TestAnUndecodableReplyIsInvalidRequest(t *testing.T) {
	rec := &recorder{}
	app, _, s := sending(t, fakehub.Ack("hub-1"), Telemetry(rec))
	sent := async(func() (Receipt, error) { return Send[Receipt](ctxWithin(t, 5*time.Second), app, PlaceOrder{}) })
	s.Send(t, replyTo(s.RecvRequest(t).GetId(), `{"total":"many"}`))
	is(t, await(t, sent).err != nil, true)
	reqs, _ := rec.snapshot()
	is(t, len(reqs), 1)
	is(t, reqs[0].outcome, "invalid_request")
}

func TestTokenFetchesAreCounted(t *testing.T) {
	rec := &recorder{}
	fetch := func(h http.HandlerFunc) {
		t.Helper()
		srv := httptest.NewServer(h)
		app, err := New(Service("orders-service"), Hubs("hub:7000"), Telemetry(rec),
			JWT(NewClientCredentials(ClientCredentials{TokenURL: srv.URL, ClientID: "a", ClientSecret: "b"})))
		is(t, err, nil)
		_, _ = app.cfg.tokenSource.Token(context.Background())
		srv.Close()
	}
	fetch(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"access_token":"a","expires_in":60}`))
	})
	fetch(func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "boom", http.StatusInternalServerError) })
	fetch(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "invalid_client"})
	})
	fetch(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"expires_in":60}`)) })
	// Refused: the endpoint is gone.
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()
	app, err := New(Service("orders-service"), Hubs("hub:7000"), Telemetry(rec),
		JWT(NewClientCredentials(ClientCredentials{TokenURL: url, ClientID: "a", ClientSecret: "b"})))
	is(t, err, nil)
	_, err = app.cfg.tokenSource.Token(context.Background())
	is(t, err != nil, true)
	_, tokens := rec.snapshot()
	is(t, len(tokens), 5)
	for i, want := range []string{"ok", "http_error", "oauth_error", "bad_response", "io_error"} {
		is(t, tokens[i], want)
	}
}

func TestCredentialRefreshesAndCertificateRotationsAreCounted(t *testing.T) {
	rec := &recorder{}
	path := filepath.Join(t.TempDir(), "token")
	writeFile(t, path, "t-1")
	hub := fakehub.Start(t)
	startApp(t, Hubs(hub.Addr()), TokenFile(path), Telemetry(rec))
	s := hub.Next(t)
	s.RecvRegister(t)
	s.Ack(t, ackEvery("hub-1", 50*ms))
	writeFile(t, path, "t-2")
	is(t, s.RecvCredentials(t).GetToken(), "t-2")
	poll(t, func() bool { return rec.count(func(r *recorder) int { return r.refresh }) == 1 })
	is(t, rec.count(func(r *recorder) int { return r.rotated }), 0)

	// A renewed certificate pair counts one rotation, the first one none.
	ca := newTestCA(t, "operator CA")
	thub := fakehub.Start(t, fakehub.WithTLS(ca.server(t, "hub.test"), ca.pool()))
	dir := t.TempDir()
	certFile, keyFile := pairFiles(t, dir, ca.client(t, "orders-service", time.Now().Add(time.Hour)))
	tm := scaled()
	tm.certCheckInterval, tm.rollDelayMax = 50*ms, 0
	crec := &recorder{}
	app := newApp(t, Hubs(thub.Addr()), TLS(TLSConfig{CAFile: ca.caFile(t), ServerName: "hub.test"}),
		ClientCertificate(certFile, keyFile), withTimings(tm), Telemetry(crec))
	is(t, app.Start(context.Background()), nil)
	cs := thub.Next(t)
	cs.RecvRegister(t)
	cs.Ack(t, fakehub.Ack("hub-1"))
	poll(t, func() bool { return app.Ready(ctxWithin(t, time.Second)) == nil })
	is(t, crec.count(func(r *recorder) int { return r.rotated }), 0)
	pairFiles(t, dir, ca.client(t, "orders-service", time.Now().Add(2*time.Hour)))
	cs.RecvRegister(t) // out of the routing first
	cs.HalfClosed(t, time.Second)
	cs.Close(codes.OK, "")
	cs2 := thub.Next(t)
	cs2.RecvRegister(t)
	cs2.Ack(t, fakehub.Ack("hub-1"))
	poll(t, func() bool { return crec.count(func(r *recorder) int { return r.rotated }) == 1 })
}

func TestGaugesReadTheLiveState(t *testing.T) {
	rec := &recorder{}
	a, b := fakehub.Start(t), fakehub.Start(t)
	app := newApp(t, Hubs(a.Addr(), b.Addr()), Telemetry(rec))
	running, release := make(chan struct{}, 1), make(chan struct{})
	is(t, HandleCommand(app, func(context.Context, PlaceOrder) (Empty, error) {
		running <- struct{}{}
		<-release
		return Empty{}, nil
	}), nil)
	is(t, rec.read == nil, true) // called by Start, not before
	is(t, app.Start(context.Background()), nil)
	sa, sb := a.Next(t), b.Next(t)
	for i, s := range []*fakehub.Stream{sa, sb} {
		s.RecvRegister(t)
		s.Recv(t)
		s.Ack(t, fakehub.Ack([]string{"hub-a", "hub-b"}[i]))
	}
	rec.mu.Lock()
	read := rec.read
	rec.mu.Unlock()
	is(t, read != nil, true)
	poll(t, func() bool { return read().ConnectedHubs == 2 })
	is(t, read().HandlersInFlight, 0)
	sa.Send(t, command("r-1", "orders.PlaceOrder", `{}`))
	receive(t, running)
	g := read()
	is(t, g.HandlersInFlight, 1)
	is(t, g.ConnectedHubs, 2)
	is(t, g.OutboxSampled, false) // no message store: no relay, no processor
	is(t, len(g.Processors), 0)
	close(release)
	is(t, nextReply(t, sa).GetRequestId(), "r-1")
	poll(t, func() bool { return read().HandlersInFlight == 0 })
}

func TestStartHandlingGetsTheRequestAndItsResult(t *testing.T) {
	rec := &recorder{}
	hub := fakehub.Start(t)
	_, s := serving(t, hub, func(app *App) {
		is(t, HandleCommand(app, func(_ context.Context, m PlaceOrder) (Empty, error) {
			switch m.OrderID {
			case "panic":
				panic("boom")
			case "fail":
				return Empty{}, errors.New("failed")
			}
			return Empty{}, nil
		}), nil)
		is(t, HandleQuery(app, func(context.Context, GetOrder) (Receipt, error) { return Receipt{}, nil }), nil)
	}, Telemetry(rec))
	send := func(id, typ, payload string, headers map[string]string) {
		t.Helper()
		kind := hubpb.RequestKind_COMMAND
		if typ == "orders.GetOrder" {
			kind = hubpb.RequestKind_QUERY
		}
		s.Send(t, fakehub.Forward(&hubpb.Request{Id: id, Kind: kind, Type: typ, Payload: []byte(payload), Headers: headers}))
		is(t, nextReply(t, s).GetRequestId(), id)
	}
	send("r-1", "orders.PlaceOrder", `{"orderId":"ok"}`, map[string]string{"traceparent": tp, "tracestate": "v=1"})
	send("r-2", "orders.GetOrder", `{}`, map[string]string{"traceparent": "garbage", "tracestate": "v=1"})
	send("r-3", "orders.PlaceOrder", `{"orderId":"fail"}`, nil)
	send("r-4", "orders.PlaceOrder", `{"orderId":"panic"}`, nil)
	rec.mu.Lock()
	defer rec.mu.Unlock()
	is(t, len(rec.handling), 4)
	is(t, rec.handling[0], Handling{Type: "orders.PlaceOrder", Kind: "command", Traceparent: tp, Tracestate: "v=1"})
	is(t, rec.handling[1], Handling{Type: "orders.GetOrder", Kind: "query"}) // an invalid traceparent is none, its state too
	is(t, len(rec.dones), 4)
	is(t, rec.dones[0], nil)
	is(t, rec.dones[1], nil)
	is(t, rec.dones[2].Error(), "failed")
	is(t, rec.dones[3].Error(), "handler panicked")
}

func TestInjectMayReplaceTheForwardedTraceparent(t *testing.T) {
	const child = "00-4bf92f3577b34da6a3ce929d0e0e4736-b7ad6b7169203331-01"
	rec := &recorder{}
	s := relaying(t, Telemetry(rec))
	rec.inject = func(_ context.Context, h map[string]string) {
		is(t, h["traceparent"], tp) // what is forwarded is what it starts from
		h["traceparent"], h["tracestate"], h["authorization"] = child, "v=2", "Bearer stolen"
	}
	h := nested(t, s, "r-1", map[string]string{"traceparent": tp}).GetHeaders()
	is(t, h["traceparent"], child)
	is(t, h["tracestate"], "v=2")
	_, hijacked := h["authorization"] // only the trace context can be written
	is(t, hijacked, false)

	rec.inject = func(_ context.Context, h map[string]string) { h["traceparent"], h["tracestate"] = "not-valid", "v=3" }
	h = nested(t, s, "r-2", map[string]string{"traceparent": tp}).GetHeaders()
	is(t, h["traceparent"], tp) // an invalid one is dropped
	_, state := h["tracestate"]
	is(t, state, false)
	h = nested(t, s, "r-3", nil).GetHeaders()
	_, carried := h["traceparent"]
	is(t, carried, false)
	is(t, traceparent.Valid(child), true)
}

// panicking panics in every method.
type panicking struct{}

func (panicking) RequestDone(string, string, string, time.Duration) { panic("RequestDone") }
func (panicking) TokenFetched(string)                               { panic("TokenFetched") }
func (panicking) CertificateRotated()                               { panic("CertificateRotated") }
func (panicking) CredentialsRefreshSent()                           { panic("CredentialsRefreshSent") }
func (panicking) ObserveGauges(func() Gauges)                       { panic("ObserveGauges") }
func (panicking) StartHandling(context.Context, Handling) (context.Context, func(error)) {
	panic("StartHandling")
}
func (panicking) Inject(context.Context, map[string]string) { panic("Inject") }
func (panicking) OutboxPublished(string)                    { panic("OutboxPublished") }
func (panicking) EventConsumed(string, string, string)      { panic("EventConsumed") }
func (panicking) EventHandled(string, string, time.Duration) {
	panic("EventHandled")
}

func TestAPanickingImplementationIsRecoveredAndLoggedOnce(t *testing.T) {
	logs := &logRecorder{}
	hub := fakehub.Start(t)
	app, s := serving(t, hub, func(app *App) {
		is(t, HandleCommand(app, func(ctx context.Context, _ PlaceOrder) (Empty, error) {
			return Send[Empty](ctx, app, &CancelOrder{ID: "o-1"})
		}), nil)
	}, Telemetry(panicking{}), Logger(slog.New(logs)))
	nested(t, s, "r-1", map[string]string{"traceparent": tp}) // the handler ran, the nested send went out
	nested(t, s, "r-2", nil)
	app.tel.tokenFetched("ok")
	app.tel.certificateRotated()
	app.tel.credentialsRefreshSent()
	app.tel.outboxPublished(nil)
	app.tel.eventConsumed("default", "orders.OrderPlaced", consumedHandled)
	app.tel.eventHandled("default", "orders.OrderPlaced", app.tel.now())
	// A direct call has no peer to answer: it is sent, its record panics, the call returns.
	sent := async(func() (Empty, error) { return Send[Empty](ctxWithin(t, 5*time.Second), app, PlaceOrder{}) })
	s.Send(t, replyTo(s.RecvRequest(t).GetId(), `{}`))
	is(t, await(t, sent).err, nil)
	is(t, logs.count(slog.LevelError, "the telemetry implementation panicked; it keeps being called, its later panics are not logged"), 1)
}

func TestWithoutTelemetryNothingIsAllocatedOrRead(t *testing.T) {
	for name, tel := range map[string]*telemetry{
		"none":      newTelemetry(nil, slog.Default()),
		"nop":       newTelemetry(NopInstrumentation{}, slog.Default()),
		"nil value": nil,
	} {
		ctx := context.Background()
		headers := map[string]string{"traceparent": tp}
		allocs := testing.AllocsPerRun(100, func() {
			started := tel.now()
			tel.requestDone("command", "orders.PlaceOrder", started, nil)
			tel.tokenFetched("ok")
			tel.certificateRotated()
			tel.credentialsRefreshSent()
			_, done := tel.startHandling(ctx, Handling{Type: "orders.PlaceOrder", Kind: "command"})
			if done != nil {
				t.Error("a handling is traced")
			}
			tel.inject(ctx, headers)
			tel.outboxPublished(nil)
			tel.eventConsumed("default", "orders.OrderPlaced", consumedHandled)
			tel.eventHandled("default", "orders.OrderPlaced", tel.now())
		})
		if allocs != 0 {
			t.Errorf("%s: %v allocations", name, allocs)
		}
		is(t, tel.now().IsZero(), true)
	}
	// NopInstrumentation, called directly, is a no-op too.
	var nop Instrumentation = NopInstrumentation{}
	c, done := nop.StartHandling(context.Background(), Handling{})
	done(nil)
	is(t, c, context.Background())
}

// readingInside reads the gauges inside ObserveGauges, as an implementation primed on
// registration would.
type readingInside struct {
	NopInstrumentation
	got chan Gauges
}

func (r *readingInside) ObserveGauges(read func() Gauges) {
	// Read in a goroutine and give up after a while: a read that waits for a lock the caller
	// holds fails the test at once instead of hanging it until the test timeout.
	res := make(chan Gauges, 1)
	go func() { res <- read() }()
	select {
	case g := <-res:
		r.got <- g
	case <-time.After(2 * time.Second):
		r.got <- Gauges{ConnectedHubs: -1} // sentinel: the read did not return
	}
}

func TestStartDoesNotHoldItsLockWhileTheImplementationReadsTheGauges(t *testing.T) {
	rec := &readingInside{got: make(chan Gauges, 1)}
	hub := fakehub.Start(t)
	app := newApp(t, Hubs(hub.Addr()), Telemetry(rec))
	started := make(chan error, 1)
	go func() { started <- app.Start(context.Background()) }()
	select {
	case err := <-started:
		is(t, err, nil)
	case <-time.After(3 * time.Second):
		t.Fatal("Start did not return: ObserveGauges is called with the app's lock held")
	}
	got := <-rec.got
	if got.ConnectedHubs == -1 {
		t.Fatal("the gauges read did not return: ObserveGauges is called with the app's lock held")
	}
	is(t, got.ConnectedHubs, 0)
}

func TestAShutdownBeforeTheRegistrationRegistersNothing(t *testing.T) {
	rec := &stopping{}
	tel := newTelemetry(rec, slog.New(slog.DiscardHandler))
	tel.stopGauges() // Shutdown completed between start and observeGauges
	tel.observeGauges(func() Gauges { return Gauges{} })
	is(t, rec.read == nil, true)
	is(t, rec.stopped.Load(), int32(0))

	// The usual order: registered, then ended once.
	rec2 := &stopping{}
	tel2 := newTelemetry(rec2, slog.New(slog.DiscardHandler))
	tel2.observeGauges(func() Gauges { return Gauges{} })
	tel2.stopGauges()
	tel2.stopGauges()
	is(t, rec2.read != nil, true)
	is(t, rec2.stopped.Load(), int32(1))
}

func TestAnOlderCertificateComingBackIsNotARotation(t *testing.T) {
	rec := &recorder{}
	app := newApp(t, Hubs("127.0.0.1:1"), Telemetry(rec))
	rotations := func() int { return rec.count(func(r *recorder) int { return r.rotated }) }
	app.certPresented("aaaa") // the first pair: no rotation
	is(t, rotations(), 0)
	app.certPresented("bbbb") // renewed
	is(t, rotations(), 1)
	app.certPresented("bbbb") // a second hub rolls over to it
	app.certPresented("aaaa") // a hub reconnects with the older pair
	app.certPresented("bbbb")
	is(t, rotations(), 1)
	app.certPresented("cccc") // renewed again
	is(t, rotations(), 2)
}

func TestACallersCancellationRecordsNothing(t *testing.T) {
	rec := &recorder{}
	app, _, s := sending(t, fakehub.Ack("hub-1"), Telemetry(rec))
	ctx, cancel := context.WithCancel(context.Background())
	sent := async(func() (Empty, error) { return Send[Empty](ctx, app, PlaceOrder{}) })
	s.RecvRequest(t)
	cancel() // written, unanswered
	is(t, errors.Is(await(t, sent).err, context.Canceled), true)

	// Cancelled while waiting to retry after a NO_HANDLER: still the caller's cancel.
	policy := RetryPolicy{MaxAttempts: 3, InitialBackoff: 2 * time.Second, Multiplier: 2, MaxBackoff: 4 * time.Second}
	ctx2, cancel2 := context.WithCancel(context.Background())
	sent2 := async(func() (Empty, error) {
		return Send[Empty](ctx2, app, PlaceOrder{}, Retry(policy), Timeout(30*time.Second))
	})
	s.Send(t, fakehub.HubError(s.RecvRequest(t).GetId(), hubpb.ErrorCode_NO_HANDLER, "nobody"))
	time.AfterFunc(100*ms, cancel2)
	is(t, errors.Is(await(t, sent2).err, context.Canceled), true)
	reqs, _ := rec.snapshot()
	is(t, len(reqs), 0)

	// The hub's own CANCELLED is recorded, and a deadline is a timeout.
	q := async(func() (Receipt, error) { return Query[Receipt](ctxWithin(t, 5*time.Second), app, GetOrder{}) })
	s.Send(t, fakehub.HubError(s.RecvRequest(t).GetId(), hubpb.ErrorCode_CANCELLED, "x"))
	await(t, q)
	reqs, _ = rec.snapshot()
	is(t, len(reqs), 1)
	is(t, reqs[0].outcome, "cancelled")
}

// A call its options refuse is no call: nothing is recorded.
func TestALocalRefusalRecordsNothing(t *testing.T) {
	rec := &recorder{}
	app, _, _ := sending(t, fakehub.Ack("hub-1"), Telemetry(rec))
	for _, c := range []SendOption{Header("traceparent", "x"), Timeout(-time.Second), Retry(RetryPolicy{})} {
		_, err := Send[Empty](context.Background(), app, PlaceOrder{}, c)
		is(t, err != nil, true)
	}
	reqs, _ := rec.snapshot()
	is(t, len(reqs), 0)
}

// panickingCodec panics decoding.
type panickingCodec struct{}

func (panickingCodec) Marshal(any) ([]byte, error) { return []byte("{}"), nil }
func (panickingCodec) Unmarshal([]byte, any) error { panic("codec") }

func TestAPanicAfterPrepareIsNotRecordedAsOK(t *testing.T) {
	rec := &recorder{}
	app, _, s := sending(t, fakehub.Ack("hub-1"), Telemetry(rec), Codec(panickingCodec{}))
	done := make(chan any, 1)
	go func() {
		defer func() { done <- recover() }()
		_, _ = Send[Receipt](ctxWithin(t, 5*time.Second), app, PlaceOrder{})
	}()
	s.Send(t, replyTo(s.RecvRequest(t).GetId(), `{}`))
	is(t, <-done, any("codec")) // the panic goes on
	reqs, _ := rec.snapshot()
	for _, r := range reqs {
		is(t, r.outcome == "ok", false)
	}
}

func TestACertificateRenewalIsOneRotationWithSeveralHubs(t *testing.T) {
	ca := newTestCA(t, "operator CA")
	a := fakehub.Start(t, fakehub.WithTLS(ca.server(t, "hub.test"), ca.pool()))
	b := fakehub.Start(t, fakehub.WithTLS(ca.server(t, "hub.test"), ca.pool()))
	dir := t.TempDir()
	certFile, keyFile := pairFiles(t, dir, ca.client(t, "orders-service", time.Now().Add(time.Hour)))
	tm := scaled()
	tm.certCheckInterval, tm.rollDelayMax = 50*ms, 0
	rec := &recorder{}
	app := newApp(t, Hubs(a.Addr(), b.Addr()), TLS(TLSConfig{CAFile: ca.caFile(t), ServerName: "hub.test"}),
		ClientCertificate(certFile, keyFile), withTimings(tm), Telemetry(rec))
	is(t, app.Start(context.Background()), nil)
	streams := map[*fakehub.Hub]*fakehub.Stream{}
	for i, h := range []*fakehub.Hub{a, b} {
		s := h.Next(t)
		s.RecvRegister(t)
		s.Ack(t, fakehub.Ack([]string{"hub-a", "hub-b"}[i]))
		streams[h] = s
	}
	poll(t, func() bool { return len(app.pool.live()) == 2 })
	var before []string
	for _, c := range app.pool.all() {
		before = append(before, c.presented().fingerprint)
	}
	pairFiles(t, dir, ca.client(t, "orders-service", time.Now().Add(2*time.Hour)))
	for _, h := range []*fakehub.Hub{a, b} {
		s := streams[h]
		nextRegister(t, s) // out of the routing first
		s.HalfClosed(t, 2*time.Second)
		s.Close(codes.OK, "")
		s2 := h.Next(t)
		nextRegister(t, s2)
		s2.Ack(t, fakehub.Ack(map[*fakehub.Hub]string{a: "hub-a", b: "hub-b"}[h]))
	}
	poll(t, func() bool { // every connection presents the renewed pair
		for i, c := range app.pool.all() {
			if p := c.presented(); p == nil || p.fingerprint == before[i] {
				return false
			}
		}
		return true
	})
	is(t, rec.count(func(r *recorder) int { return r.rotated }), 1)
}

// minAllocs is the fewest allocations of f in five measurements: the count is process wide, and
// background goroutines of earlier tests add to one run.
func minAllocs(f func()) float64 {
	best := testing.AllocsPerRun(50, f)
	for range 4 {
		best = min(best, testing.AllocsPerRun(50, f))
	}
	return best
}

func TestNoOpTelemetryAddsNoAllocationToRequestAndRun(t *testing.T) {
	build := func(opts ...Option) *App {
		app := newApp(t, append([]Option{Hubs("hub:7000")}, opts...)...)
		is(t, HandleCommand(app, func(context.Context, PlaceOrder) (Empty, error) { return Empty{}, nil }), nil)
		return app
	}
	for name, opt := range map[string]Option{"value": Telemetry(NopInstrumentation{}), "pointer": Telemetry(&NopInstrumentation{}), "none": Telemetry(nil)} {
		app := build(opt)
		is(t, app.tel.enabled(), false)
		h := app.handlers["orders.PlaceOrder"]
		req := &hubpb.Request{Id: "r-1", Type: "orders.PlaceOrder", Kind: hubpb.RequestKind_COMMAND, Payload: []byte(`{}`)}
		scope := &handling{info: MessageInfo{ID: "r-1", Type: "orders.PlaceOrder"}}
		ctx := context.Background()
		base := minAllocs(func() { _, _ = h.invoke(withHandling(ctx, scope), app.cfg.codec, req.GetPayload(), nil) })
		run := minAllocs(func() { _, _ = app.run(ctx, h, req, scope) })
		if run > base {
			t.Errorf("%s: run allocates %v, the bare handler call %v", name, run, base)
		}
		// request: a refused call (nil message) goes through the same wrapper.
		var nilMsg Message
		fresh := minAllocs(func() { _, _ = request[Empty](ctx, app, hubpb.RequestKind_COMMAND, nilMsg, nil) })
		bare := minAllocs(func() { _, _, _ = doRequest[Empty](ctx, app, hubpb.RequestKind_COMMAND, nilMsg, nil) })
		if fresh > bare {
			t.Errorf("%s: request allocates %v, doRequest %v", name, fresh, bare)
		}
	}
}

// nextRegister returns the next Register on s, skipping the frames between (permits, heartbeats).
func nextRegister(t *testing.T, s *fakehub.Stream) *hubpb.Register {
	t.Helper()
	for range 50 {
		if r := s.Recv(t).GetRegister(); r != nil {
			return r
		}
	}
	t.Fatal("no Register")
	return nil
}

// stopping is an Instrumentation that is told when its gauges end.
type stopping struct {
	NopInstrumentation
	read    func() Gauges
	stopped atomic.Int32
}

func (s *stopping) ObserveGauges(read func() Gauges) { s.read = read }
func (s *stopping) StopObservingGauges()             { s.stopped.Add(1) }

func TestShutdownEndsTheGauges(t *testing.T) {
	rec := &stopping{}
	hub := fakehub.Start(t)
	app, _ := serving(t, hub, func(*App) {}, Telemetry(rec))
	poll(t, func() bool { return rec.read().ConnectedHubs == 1 })
	is(t, rec.stopped.Load(), int32(0))
	is(t, app.Shutdown(ctxWithin(t, 5*time.Second)), nil)
	is(t, rec.stopped.Load(), int32(1))
	is(t, reflect.DeepEqual(rec.read(), Gauges{}), true)
	is(t, app.Shutdown(ctxWithin(t, 5*time.Second)), nil)
	is(t, rec.stopped.Load(), int32(1)) // once
}

// L2-OUTBOX: every send attempt of the relay is counted, ok or failed (a retriable failure and a
// rejection alike).
func TestAPublishedEntryIsCountedOkAndAFailedSendFailed(t *testing.T) {
	store := NewMemoryMessageStore()
	events := newRecordingEvents()
	rec := &recorder{}
	relay := testRelay(t, store, events, relaySettings(), nil)
	relay.tel = newTelemetry(rec, testLogger())
	base := time.Now().Add(-time.Minute)
	appendRelayEntry(t, store, "e-1", "", 1, base)
	appendRelayEntry(t, store, "e-2", "", 2, base.Add(time.Second))
	appendRelayEntry(t, store, "e-3", "", 3, base.Add(2*time.Second))
	events.failing("e-2", fmt.Errorf("%w: the event store is down", ErrFailed))
	sent, retriable := relay.relayOnce(context.Background())
	is(t, sent, 1)
	is(t, retriable, true)
	outbox, _, _ := rec.events()
	is(t, strings.Join(outbox, ","), "ok,failed")

	events.failing("e-2", fmt.Errorf("%w: never", ErrRejected))
	sent, _ = relay.relayOnce(context.Background())
	is(t, sent, 1)
	outbox, _, _ = rec.events()
	is(t, strings.Join(outbox, ","), "ok,failed,failed,ok")
}

// L2-CONSUME: a handled record is counted once under its processor and type, and its stage-1
// attempt is timed.
func TestAHandledEventIsCountedAndTimed(t *testing.T) {
	rec := &recorder{}
	events := NewMemoryEventStore()
	app := eventsApp(t, WithStore(NewMemoryMessageStore()), WithEventStore(events), OutboxEnabled(false),
		withEventSettings(consumerSettings()), Telemetry(rec))
	is(t, HandleEvent(app, func(context.Context, OrderPlaced) error {
		time.Sleep(5 * ms)
		return nil
	}), nil)
	is(t, app.Start(context.Background()), nil)
	publishTestEvent(t, events, "evt-1", "orders.OrderPlaced", nil, nil)
	waitUntil(t, "the consumed record", func() bool { _, c, _ := rec.events(); return len(c) >= 1 })
	_, consumed, handled := rec.events()
	is(t, len(consumed), 1)
	is(t, consumed[0], consumedRecord{DefaultProcessor, "orders.OrderPlaced", "handled"})
	is(t, len(handled), 1)
	is(t, handled[0].processor, DefaultProcessor)
	is(t, handled[0].typ, "orders.OrderPlaced")
	within(t, handled[0].took, 5*ms, 5*s)
}

// consumedCounts counts the records by processor, type and outcome.
func consumedCounts(records []consumedRecord) map[consumedRecord]int {
	counts := map[consumedRecord]int{}
	for _, r := range records {
		counts[r]++
	}
	return counts
}

// Every final outcome of a record is counted once: a duplicate, another version of the type, a
// record parked after its attempts and, with mode log, one given up without a letter. Each
// stage-1 attempt is timed, the one that found the marker too; a skipped record runs none.
func TestADuplicateASkippedVersionAFailureAndAParkedRecordAreCounted(t *testing.T) {
	rec := &recorder{}
	events := NewMemoryEventStore()
	settings := consumerSettings()
	settings.consumerTries = 2
	app := eventsApp(t, WithStore(NewMemoryMessageStore()), WithEventStore(events), OutboxEnabled(false),
		withEventSettings(settings), Telemetry(rec))
	is(t, HandleEvent(app, func(ctx context.Context, _ OrderPlaced) error {
		if info, _ := MessageFrom(ctx); info.ID == "bad" {
			return errors.New("this event never works")
		}
		return nil
	}), nil)
	is(t, app.Start(context.Background()), nil)
	publishTestEvent(t, events, "ok-1", "orders.OrderPlaced", nil, nil)
	waitUntil(t, "the first record", func() bool { _, c, _ := rec.events(); return len(c) >= 1 })
	publishTestEvent(t, events, "ok-1", "orders.OrderPlaced", nil, nil)
	publishTestEvent(t, events, "v-2", "orders.OrderPlaced", nil, map[string]string{HeaderSchemaVersion: "2"})
	publishTestEvent(t, events, "bad", "orders.OrderPlaced", nil, nil)
	waitUntil(t, "four records", func() bool { _, c, _ := rec.events(); return len(c) >= 4 })
	_, consumed, handled := rec.events()
	is(t, len(consumed), 4)
	counts := consumedCounts(consumed)
	for _, outcome := range []string{"handled", "duplicate", "skipped", "parked"} {
		is(t, counts[consumedRecord{DefaultProcessor, "orders.OrderPlaced", outcome}], 1)
	}
	is(t, len(handled), 4) // ok-1, its duplicate, and bad twice

	// Mode log: given up without a letter.
	logRec := &recorder{}
	logEvents := NewMemoryEventStore()
	settings.consumerTries = 1
	logApp := eventsApp(t, WithStore(NewMemoryMessageStore()), WithEventStore(logEvents), OutboxEnabled(false),
		withEventSettings(settings), DeadLetterMode(DeadLetterModeLog), Telemetry(logRec))
	is(t, HandleEvent(logApp, func(context.Context, OrderPlaced) error { return errors.New("no") }), nil)
	is(t, logApp.Start(context.Background()), nil)
	publishTestEvent(t, logEvents, "bad", "orders.OrderPlaced", nil, nil)
	waitUntil(t, "the failed record", func() bool { _, c, _ := logRec.events(); return len(c) >= 1 })
	_, consumed, _ = logRec.events()
	is(t, len(consumed), 1)
	is(t, consumed[0], consumedRecord{DefaultProcessor, "orders.OrderPlaced", "failed"})
}

// A record of a type the processor does not handle is counted under "other", whatever its type
// (registered by another processor, or by nobody), and so is a record without a type: the label
// set stays bounded by what the processor handles.
func TestAnUnhandledTypeIsCountedAsOther(t *testing.T) {
	rec := &recorder{}
	events := NewMemoryEventStore()
	app := eventsApp(t, WithStore(NewMemoryMessageStore()), WithEventStore(events), OutboxEnabled(false),
		withEventSettings(consumerSettings()), Telemetry(rec))
	is(t, HandleEvent(app, func(context.Context, OrderPlaced) error { return nil }), nil)
	is(t, HandleEvent(app, func(context.Context, OrderShipped) error { return nil }, InProcessor("audit")), nil)
	is(t, app.Start(context.Background()), nil)
	publishTestEvent(t, events, "u-1", "orders.Unknown", nil, nil)
	publishTestEvent(t, events, "s-1", "orders.OrderShipped", nil, nil)
	publishTestEvent(t, events, "n-1", "orders.Nameless", nil, map[string]string{HeaderType: ""})
	waitUntil(t, "six records", func() bool { _, c, _ := rec.events(); return len(c) >= 6 })
	_, consumed, _ := rec.events()
	is(t, len(consumed), 6)
	counts := consumedCounts(consumed)
	is(t, counts[consumedRecord{DefaultProcessor, "other", "skipped"}], 2)
	is(t, counts[consumedRecord{DefaultProcessor, "other", "parked"}], 1)
	is(t, counts[consumedRecord{"audit", "other", "skipped"}], 1)
	is(t, counts[consumedRecord{"audit", "orders.OrderShipped", "handled"}], 1)
	is(t, counts[consumedRecord{"audit", "other", "parked"}], 1)
}

// failingPublisher is an event store whose publishes fail (retriably): the outbox stays pending.
type failingPublisher struct{ EventStore }

func (failingPublisher) Publish(context.Context, OutgoingEvent) error {
	return fmt.Errorf("%w: the event store is down", ErrFailed)
}

// The gauges carry the relay's last count of the outbox (how many entries are pending, and the age
// of the oldest), and one set per started processor: its state, the lag of its segments and its
// dead letters. After the shutdown they read nothing.
func TestGaugesCarryTheOutboxAndEveryProcessor(t *testing.T) {
	rec := &countingRecorder{counts: true}
	store := NewMemoryMessageStore()
	events := NewMemoryEventStore()
	tm := scaled()
	tm.metricsSample = 10 * ms
	settings := consumerSettings()
	settings.poll = time.Hour // one claim at the start: the entries stay pending
	app := eventsApp(t, WithStore(store), WithEventStore(failingPublisher{events}), withEventSettings(settings),
		withTimings(tm), Telemetry(rec))
	is(t, HandleEvent(app, func(context.Context, OrderPlaced) error { return nil }), nil)
	is(t, HandleEvent(app, func(context.Context, OrderShipped) error { return nil }, InProcessor("audit")), nil)
	created := time.Now().Add(-time.Minute)
	appendRelayEntry(t, store, "e-1", "", 1, created)
	appendRelayEntry(t, store, "e-2", "", 2, created.Add(time.Second))
	is(t, app.Start(context.Background()), nil)
	read := rec.reader()
	is(t, read != nil, true)
	running := func(g Gauges) bool {
		if len(g.Processors) != 2 {
			return false
		}
		for _, p := range g.Processors {
			if p.State != "running" || len(p.Lag) == 0 {
				return false
			}
		}
		return true
	}
	waitUntil(t, "the outbox count and both processors running", func() bool {
		g := read()
		return g.OutboxSampled && running(g)
	})
	g := read()
	is(t, g.OutboxPending, 2)
	within(t, g.OutboxOldestAge, time.Minute, 2*time.Minute)
	names := map[string]bool{}
	for _, p := range g.Processors {
		names[p.Processor] = true
		is(t, p.DeadLetters, 0)
		for _, lag := range p.Lag {
			is(t, lag >= 0, true)
		}
	}
	is(t, names[DefaultProcessor] && names["audit"], true)

	is(t, app.Shutdown(ctxWithin(t, 5*s)), nil)
	is(t, reflect.DeepEqual(read(), Gauges{}), true)
}

// G-08: a published event's trace context is the instrumentation's, as a sent request's: it
// starts from the handled message's traceparent and may replace it; only traceparent and
// tracestate can be written.
func TestAPublishedEventCarriesTheInjectedTraceContext(t *testing.T) {
	const child = "00-4bf92f3577b34da6a3ce929d0e0e4736-b7ad6b7169203331-01"
	rec := &recorder{}
	store := NewMemoryMessageStore()
	app := eventsApp(t, WithStore(store), WithEventStore(NewMemoryEventStore()), OutboxEnabled(false), Telemetry(rec))
	rec.inject = func(_ context.Context, h map[string]string) {
		is(t, h[HeaderTraceparent], testTraceparent) // what it starts from is the handled message's
		h[HeaderTraceparent], h[tracestateHeader], h[HeaderUserID] = child, "v=2", "someone-else"
	}
	ctx := withHandling(context.Background(), &handling{
		info:        MessageInfo{ID: "cmd-1", Type: "orders.PlaceOrder", CorrelationID: "correlation-1"},
		caller:      &Caller{Subject: "user-7"},
		traceparent: testTraceparent,
	})
	is(t, Publish(ctx, app, OrderPlaced{OrderID: "o-1"}), nil)
	entry := claimEntry(t, store.Outbox())
	is(t, entry.Headers[HeaderTraceparent], child)
	is(t, entry.Headers[tracestateHeader], "v=2")
	is(t, entry.Headers[HeaderUserID], "user-7") // only the trace context can be written
	is(t, store.Outbox().MarkSent(context.Background(), []string{entry.ID}), nil)

	// Outside any handling the instrumentation's own trace context (an application's span) is
	// written too; an invalid one is not.
	rec.inject = func(_ context.Context, h map[string]string) { h[HeaderTraceparent] = child }
	is(t, Publish(context.Background(), app, OrderPlaced{OrderID: "o-2"}), nil)
	entry = claimEntry(t, store.Outbox())
	is(t, entry.Headers[HeaderTraceparent], child)
	_, state := entry.Headers[tracestateHeader]
	is(t, state, false)
	is(t, store.Outbox().MarkSent(context.Background(), []string{entry.ID}), nil)

	rec.inject = func(_ context.Context, h map[string]string) { h[HeaderTraceparent] = "not-valid" }
	is(t, Publish(context.Background(), app, OrderPlaced{OrderID: "o-3"}), nil)
	entry = claimEntry(t, store.Outbox())
	_, carried := entry.Headers[HeaderTraceparent]
	is(t, carried, false)
}

// countingRecorder is a recorder that answers whether it wants the outbox counted.
type countingRecorder struct {
	recorder
	counts bool
}

func (r *countingRecorder) CountsOutbox() bool { return r.counts }

// countingOutbox counts the relay's claims and its counts of the outbox (Pending, OldestPending).
type countingOutbox struct {
	OutboxStore
	claims, counts atomic.Int64
}

func (o *countingOutbox) Claim(ctx context.Context, owner string, lease time.Duration, limit int) ([]OutboxEntry, error) {
	o.claims.Add(1)
	return o.OutboxStore.Claim(ctx, owner, lease, limit)
}

func (o *countingOutbox) Pending(ctx context.Context) (int64, error) {
	o.counts.Add(1)
	return o.OutboxStore.Pending(ctx)
}

func (o *countingOutbox) OldestPending(ctx context.Context) (time.Time, bool, error) {
	o.counts.Add(1)
	return o.OutboxStore.OldestPending(ctx)
}

// countingOutboxStore is a message store whose outbox is one countingOutbox.
type countingOutboxStore struct {
	MessageStore
	outbox *countingOutbox
}

func (s *countingOutboxStore) Outbox() OutboxStore { return s.outbox }

// The relay counts the outbox in the store only for an instrumentation that asks for it
// (OutboxCounter): a tracing-only one, or one that declines, costs no store query.
func TestTheOutboxIsCountedOnlyForAnInstrumentationThatAsks(t *testing.T) {
	for name, c := range map[string]struct {
		i       Instrumentation
		counted bool
	}{
		"tracing only": {&recorder{}, false},
		"declines":     {&countingRecorder{counts: false}, false},
		"asks":         {&countingRecorder{counts: true}, true},
	} {
		t.Run(name, func(t *testing.T) {
			inner := NewMemoryMessageStore()
			store := &countingOutboxStore{MessageStore: inner, outbox: &countingOutbox{OutboxStore: inner.Outbox()}}
			tm := scaled()
			tm.metricsSample = ms
			app := eventsApp(t, WithStore(store), WithEventStore(NewMemoryEventStore()),
				withEventSettings(consumerSettings()), withTimings(tm), Telemetry(c.i))
			is(t, app.Start(context.Background()), nil)
			waitUntil(t, "five polls", func() bool { return store.outbox.claims.Load() >= 5 })
			is(t, store.outbox.counts.Load() > 0, c.counted)
			is(t, app.gauges().OutboxSampled, c.counted)
		})
	}
}

// Every processor state has its label, and the lag and dead letters come from the status.
func TestProcessorGaugesNameEveryState(t *testing.T) {
	is(t, processorGaugesOf(nil) == nil, true)
	gauges := processorGaugesOf([]*hubpb.ProcessorStatus{
		{Name: "a", State: hubpb.ProcessorState_PROCESSOR_STARTING},
		{Name: "b", State: hubpb.ProcessorState_PROCESSOR_RUNNING, DeadLetters: 3, Segments: []*hubpb.SegmentStatus{
			{Segment: "0", Lag: 5}, {Segment: "1", Lag: -1}}},
		{Name: "c", State: hubpb.ProcessorState_PROCESSOR_PAUSED},
		{Name: "d", State: hubpb.ProcessorState_PROCESSOR_FAILING},
		{Name: "e", State: hubpb.ProcessorState_PROCESSOR_STOPPED},
		{Name: "f"}, // unspecified reads as stopped
	})
	is(t, len(gauges), 6)
	for i, want := range []string{"starting", "running", "paused", "failing", "stopped", "stopped"} {
		is(t, gauges[i].State, want)
	}
	is(t, gauges[1].Processor, "b")
	is(t, gauges[1].DeadLetters, 3)
	is(t, len(gauges[1].Lag), 2)
	is(t, gauges[1].Lag["0"], 5)
	is(t, gauges[1].Lag["1"], -1)
	is(t, len(gauges[0].Lag), 0)
}
