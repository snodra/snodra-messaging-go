package snodra

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/snodra/snodra-messaging-go/internal/traceparent"
)

// Instrumentation is where the library reports what it does: request timings, token fetches,
// certificate rotations, credential refreshes, the outbox relay's sends, the records its event
// processors consume and their handling times, the sagas' work (instances started and ended,
// event handlings, fired deadlines, failure notices nobody handled), the idempotent handlers'
// calls, the gauges and the handling of a request, for metrics and traces. The default is
// [NopInstrumentation]; the observability module of this repository implements it on
// OpenTelemetry (see [Telemetry]).
//
// Every method runs on a hot path of the library: an implementation must return quickly and
// never block. A panic in one is recovered and logged once; the library goes on without it.
// Every label value comes from a bounded set (a kind, a registered type, an outcome), never an
// id. Embed [NopInstrumentation] in an implementation: it can then implement only some of the
// methods, and a method added to this interface later does not break it.
type Instrumentation interface {
	// RequestDone records one Send or Query call of msgType through the hubs, from the call to
	// its result with every retry included; a call its caller cancels (context.Canceled), one its
	// options refuse and one answered in-process are not reported.
	// kind is "command" or "query"; outcome is "ok", "no_handler", "timeout",
	// "handler_disconnected", "resource_exhausted", "handler_error", "denied",
	// "invalid_request" (also an answer that does not decode),
	// "cancelled" (the hub's CANCELLED), "unavailable" (no hub took the request, or its
	// stream broke before the answer) or "error".
	RequestDone(kind, msgType, outcome string, took time.Duration)
	// TokenFetched records one fetch of an access token by [NewClientCredentials]: result is
	// "ok", "http_error" (a non-success status without an OAuth2 error body), "oauth_error" (an
	// OAuth2 error body), "io_error" (the request did not complete, or the secret could not be
	// read) or "bad_response" (a success answer that is no usable token response).
	TokenFetched(result string)
	// CertificateRotated records a client certificate pair presented to a hub after another one
	// before it.
	CertificateRotated()
	// CredentialsRefreshSent records a credentials refresh written to a hub stream.
	CredentialsRefreshSent()
	// ObserveGauges is called once, by [App.Start]: read returns the library's gauges as they
	// are now, from memory; call it whenever the gauges are collected. It is safe to call from
	// any goroutine. ObserveGauges itself must return without calling [App.Shutdown]: a
	// Shutdown waits for it to return, so it would never end.
	ObserveGauges(read func() Gauges)
	// StartHandling starts the handling of a request by a handler of this instance, before
	// the handler runs. The context it returns is the handler's (a span can live in it, and
	// the requests the handler sends carry it to Inject); the function it returns is called
	// once when the handler is done, with its error (nil on success).
	StartHandling(ctx context.Context, h Handling) (context.Context, func(err error))
	// Inject lets the implementation put the trace context of ctx on the headers of a request
	// about to be sent, or of an event being published: it may set "traceparent" and
	// "tracestate" in headers. Any other key, and a "traceparent" that is not a valid W3C one, is
	// ignored.
	Inject(ctx context.Context, headers map[string]string)
	// OutboxPublished records one send attempt of the outbox relay: outcome is "ok" when the
	// event store took the event, else "failed" (a failure retried later, an event given up, a
	// send cut by the shutdown).
	OutboxPublished(outcome string)
	// EventConsumed records the final outcome of one record in one event processor, once per
	// record and processor (a record left for a redelivery records nothing until then).
	// eventType is the record's type when the processor handles it, else "other" (also for a
	// record without a type). outcome is "handled" (its stage 1 ran, or only the sagas of the
	// default processor), "duplicate" (its stage-1 marker or its own dead letter existed),
	// "skipped" (a type the processor does not handle, or another version of one it does),
	// "failed" (given up without a dead letter: mode log, or a store without dead letters) or
	// "parked" (taken by the dead letters: mode collection or event-store).
	EventConsumed(processor, eventType, outcome string)
	// EventHandled records one stage-1 attempt of a processor for a delivered record (its
	// transaction, marker and handlers), whether the handlers ran, failed or found the marker;
	// eventType is a type the processor handles.
	EventHandled(processor, eventType string, took time.Duration)
	// SagaStarted records a saga instance of sagaType that an event created, once its handling
	// committed.
	SagaStarted(sagaType string)
	// SagaEnded records a saga instance of sagaType that an event or a deadline ended, once its
	// handling committed.
	SagaEnded(sagaType string)
	// SagaEvent records one handling of an event by a saga type: outcome is "handled" (it was
	// applied to an instance, or started one), "no_match" (no live instance matched and it starts
	// none), "conflict" (an attempt lost a race for an instance or its marker: one per lost
	// attempt; the last is then parked) or "parked" (its attempts failed and it was parked). A
	// duplicate records nothing.
	SagaEvent(sagaType, outcome string)
	// DeadlineFired records a deadline of a saga whose handler ran, once its firing committed;
	// name is the deadline's name.
	DeadlineFired(name string)
	// ExternalCall records how one call of an idempotent handler ended; handler is the handled
	// message's type. outcome is "succeeded" (the body ran and its success was recorded),
	// "replayed" (the stored reply of an earlier success was returned), "failed" (the body failed
	// for good, or a stored failure was returned), "retryable" (the body asked for a later
	// attempt, another call of the key is in flight, or a de-duplicating partner's success could
	// not be recorded) or "unknown" (the external system may or may not have acted).
	ExternalCall(handler, outcome string)
	// SagaCommandFailure records a SagaCommandFailed nothing in this service handled (no saga
	// took it and no ordinary handler handles it, or its delivery was given up), commandType the
	// failed command's type and reason the stored reason ("NO_HANDLER", "DENIED", "INVALID",
	// "FAILED", "UNKNOWN_OUTCOME" or "EXHAUSTED"); also a saga's event the outbox refused, under
	// the event's type with the reason "INVALID".
	SagaCommandFailure(commandType, reason string)
	// NoticeReceived records one notice a hub sent about a contract this instance uses (see
	// [OnNotice]): kind is "deprecated", "incompatible" or "unknown" (a kind a later hub added),
	// typ the contract's message type.
	NoticeReceived(kind, typ string)
}

// A GaugesStopper is an Instrumentation that wants to know when the gauges it was given by
// ObserveGauges end: [App.Shutdown] calls StopObservingGauges once, as it finishes, and the
// read function it was given reads zeros from then on. One Instrumentation serves one App.
type GaugesStopper interface {
	StopObservingGauges()
}

// An OutboxCounter is an Instrumentation that says whether it wants the outbox gauges
// ([Gauges].OutboxPending and OutboxOldestAge). Counting them costs the outbox relay two store
// queries every few seconds, so the relay counts only for an Instrumentation that implements this
// and answers true; one that does not (a tracing-only one, for example) is never counted for, and
// its OutboxSampled stays false. CountsOutbox is asked once, when the App is built.
type OutboxCounter interface {
	CountsOutbox() bool
}

// A SagaCounter is an Instrumentation that says whether it wants the saga gauges ([Gauges].
// SagasActive, SagaDispatchPending and DeadlinesDue). Counting them costs an instance that runs
// sagas two store queries every 15 s and one after each poll of its deadline scheduler (every
// second by default), so the library counts only for an Instrumentation that implements this and
// answers true; one that does not (a tracing-only one, for example) is never counted for, and its
// SagasSampled stays false and DeadlinesDue nil. CountsSagas is asked once, when the App is built.
type SagaCounter interface {
	CountsSagas() bool
}

// Gauges are the library's gauges at one moment. The outbox and processor values are sampled in
// the background (the outbox by the relay after a poll, the processors from the status the
// instance reports), at most every few seconds, so reading them never waits for a store.
// Processors, the maps in it and the saga maps are shared: an implementation only reads them.
type Gauges struct {
	// HandlersInFlight is the requests from the hubs whose handler runs now (or waits for a
	// handler slot).
	HandlersInFlight int64
	// ConnectedHubs is the hubs with an acknowledged stream.
	ConnectedHubs int64
	// OutboxSampled is true once this instance's outbox relay has counted the outbox; until
	// then (in an instance without a relay, and for an Instrumentation that is no
	// [OutboxCounter] asking for it) OutboxPending and OutboxOldestAge mean nothing.
	OutboxSampled bool
	// OutboxPending is the outbox entries neither sent nor given up, held by any instance, at
	// the relay's last count.
	OutboxPending int64
	// OutboxOldestAge is the age now of the oldest of those entries at the relay's last count;
	// 0 when none was pending.
	OutboxOldestAge time.Duration
	// Processors has one entry per event processor this instance started.
	Processors []ProcessorGauges
	// SagasSampled is true once this instance has counted its sagas in the message store (only
	// with saga types, for a [SagaCounter] asking for it); until then SagasActive and
	// SagaDispatchPending mean nothing.
	SagasSampled bool
	// SagasActive is the live (not ended) saga instances per saga type, held by any instance, at
	// the last count (every 15 s). Every saga type registered here is in it, and a type counted
	// once stays in it, at 0 when it has no live instance any more.
	SagasActive map[string]int64
	// SagaDispatchPending is the commands and events saga handlers recorded that the relay has not
	// dispatched yet (and not given up on), at the last count.
	SagaDispatchPending int64
	// DeadlinesDue is the scheduled deadlines past their due time per deadline name, as counted
	// after the deadline scheduler's last poll; nil before the first count. A name counted once
	// stays in it, at 0 when none of its deadlines is overdue any more.
	DeadlinesDue map[string]int64
}

// ProcessorGauges are one event processor's gauges, from the status the instance reports to the
// hubs.
type ProcessorGauges struct {
	// Processor is the processor's name ("default", or the ProcessingGroup name).
	Processor string
	// State is "starting", "running", "paused", "failing" or "stopped".
	State string
	// Lag is the records behind the head of every segment assigned to this instance, -1 when
	// that lag is unknown.
	Lag map[string]int64
	// DeadLetters is the processor's dead letters as last counted (mode collection; 0 in the
	// other modes).
	DeadLetters int64
}

// Handling describes a request a handler is about to handle.
type Handling struct {
	// Type is the message type, for example "orders.PlaceOrder".
	Type string
	// Kind is "command" or "query".
	Kind string
	// Traceparent is the request's traceparent header when it is a valid W3C one, else "".
	Traceparent string
	// Tracestate is the request's tracestate header, only with a valid Traceparent.
	Tracestate string
}

// NopInstrumentation is the default [Instrumentation]: it does nothing, at no cost. Embed it to
// implement only some of the methods.
type NopInstrumentation struct{}

func (NopInstrumentation) RequestDone(string, string, string, time.Duration) {}
func (NopInstrumentation) TokenFetched(string)                               {}
func (NopInstrumentation) CertificateRotated()                               {}
func (NopInstrumentation) CredentialsRefreshSent()                           {}
func (NopInstrumentation) ObserveGauges(func() Gauges)                       {}
func (NopInstrumentation) StartHandling(ctx context.Context, _ Handling) (context.Context, func(error)) {
	return ctx, func(error) {}
}
func (NopInstrumentation) Inject(context.Context, map[string]string)  {}
func (NopInstrumentation) OutboxPublished(string)                     {}
func (NopInstrumentation) EventConsumed(string, string, string)       {}
func (NopInstrumentation) EventHandled(string, string, time.Duration) {}
func (NopInstrumentation) SagaStarted(string)                         {}
func (NopInstrumentation) SagaEnded(string)                           {}
func (NopInstrumentation) SagaEvent(string, string)                   {}
func (NopInstrumentation) DeadlineFired(string)                       {}
func (NopInstrumentation) ExternalCall(string, string)                {}
func (NopInstrumentation) SagaCommandFailure(string, string)          {}
func (NopInstrumentation) NoticeReceived(string, string)              {}

// Telemetry reports what the library does to i, for example the one of the observability module of this
// repository. See [Instrumentation]. A nil i is the default, [NopInstrumentation].
func Telemetry(i Instrumentation) Option {
	return func(c *config) error {
		c.telemetry = i
		return nil
	}
}

// telemetry is what the library calls: the configured Instrumentation, or nothing. A nil
// *telemetry and one without an implementation do nothing, allocate nothing and read no clock.
// A panic of the implementation is recovered and logged, once.
type telemetry struct {
	i      Instrumentation // nil: nothing is reported
	log    *slog.Logger
	logged atomic.Bool
	// countsOutbox: i is an OutboxCounter that asked for the outbox count; countsSagas: i is a
	// SagaCounter that asked for the saga gauges.
	countsOutbox bool
	countsSagas  bool

	gmu          sync.Mutex // orders ObserveGauges and StopObservingGauges
	gaugesObsd   bool       // ObserveGauges was called
	gaugesStoppd bool       // the app is shut down: no registration after this
}

func newTelemetry(i Instrumentation, log *slog.Logger) *telemetry {
	switch i.(type) {
	case NopInstrumentation, *NopInstrumentation:
		i = nil
	}
	t := &telemetry{i: i, log: log}
	if c, ok := i.(OutboxCounter); ok {
		func() {
			defer t.guard("CountsOutbox")
			t.countsOutbox = c.CountsOutbox()
		}()
	}
	if c, ok := i.(SagaCounter); ok {
		func() {
			defer t.guard("CountsSagas")
			t.countsSagas = c.CountsSagas()
		}()
	}
	return t
}

// wantsOutboxCount is true when the implementation asked for the outbox gauges.
func (t *telemetry) wantsOutboxCount() bool { return t.enabled() && t.countsOutbox }

// wantsSagaCount is true when the implementation asked for the saga gauges.
func (t *telemetry) wantsSagaCount() bool { return t.enabled() && t.countsSagas }

// enabled is true when an implementation is configured.
func (t *telemetry) enabled() bool { return t != nil && t.i != nil }

// guard, deferred, recovers a panic of the implementation's method.
func (t *telemetry) guard(method string) {
	if r := recover(); r != nil && t.logged.CompareAndSwap(false, true) {
		t.log.Error("the telemetry implementation panicked; it keeps being called, its later panics are not logged",
			"method", method, "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
	}
}

// now is the start of a timed call; the zero time when nothing is reported.
func (t *telemetry) now() time.Time {
	if !t.enabled() {
		return time.Time{}
	}
	return time.Now()
}

// requestDone reports a Send or Query of typ that began at started (from now) and ended with err.
func (t *telemetry) requestDone(kind, typ string, started time.Time, err error) {
	if !t.enabled() || started.IsZero() || err != nil && refusedOrCancelled(err) {
		return
	}
	defer t.guard("RequestDone")
	t.i.RequestDone(kind, typ, requestOutcome(err), time.Since(started))
}

func (t *telemetry) tokenFetched(result string) {
	if !t.enabled() {
		return
	}
	defer t.guard("TokenFetched")
	t.i.TokenFetched(result)
}

func (t *telemetry) certificateRotated() {
	if !t.enabled() {
		return
	}
	defer t.guard("CertificateRotated")
	t.i.CertificateRotated()
}

func (t *telemetry) credentialsRefreshSent() {
	if !t.enabled() {
		return
	}
	defer t.guard("CredentialsRefreshSent")
	t.i.CredentialsRefreshSent()
}

// observeGauges hands the implementation read; a read that panics reads zeros. After the
// app's shutdown it hands nothing: a registration made then would never be ended. The ordering
// lock is held while the implementation runs, so a Shutdown racing this call waits for it and
// then ends the registration it made; read does not take that lock. An implementation that
// called Shutdown from ObserveGauges would wait for that lock for ever: its doc forbids it.
func (t *telemetry) observeGauges(read func() Gauges) {
	if !t.enabled() {
		return
	}
	t.gmu.Lock()
	defer t.gmu.Unlock()
	if t.gaugesStoppd {
		return
	}
	t.gaugesObsd = true
	defer t.guard("ObserveGauges")
	t.i.ObserveGauges(func() Gauges {
		defer func() { _ = recover() }()
		return read()
	})
}

// stopGauges tells the implementation, when it asks to know, that the app is shut down.
func (t *telemetry) stopGauges() {
	if !t.enabled() {
		return
	}
	t.gmu.Lock()
	defer t.gmu.Unlock()
	if t.gaugesStoppd {
		return
	}
	t.gaugesStoppd = true
	if !t.gaugesObsd {
		return // never registered: nothing to end
	}
	if s, ok := t.i.(GaugesStopper); ok {
		defer t.guard("StopObservingGauges")
		s.StopObservingGauges()
	}
}

// startHandling starts the handling of a request: the handler's context, and the function to
// call when it is done. Without an implementation (or when it panics) ctx stays as it is.
func (t *telemetry) startHandling(ctx context.Context, h Handling) (hctx context.Context, done func(error)) {
	if !t.enabled() {
		return ctx, nil
	}
	hctx = ctx
	defer func() {
		if r := recover(); r != nil {
			t.guard2(r, "StartHandling")
			hctx, done = ctx, nil
		}
	}()
	c, d := t.i.StartHandling(ctx, h)
	if c == nil {
		c = ctx
	}
	if d == nil {
		return c, nil
	}
	return c, func(err error) {
		defer t.guard("StartHandling (done)")
		d(err)
	}
}

// guard2 is guard for a panic already recovered.
func (t *telemetry) guard2(r any, method string) {
	if t.logged.CompareAndSwap(false, true) {
		t.log.Error("the telemetry implementation panicked; it keeps being called, its later panics are not logged",
			"method", method, "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
	}
}

// inject lets the implementation set the traceparent and tracestate of headers, the headers of a
// request about to be sent with ctx: it works on a copy of those two, and a traceparent that
// is not a valid one is dropped (headers keep what they had).
func (t *telemetry) inject(ctx context.Context, headers map[string]string) {
	if !t.enabled() {
		return
	}
	scratch := map[string]string{}
	if tp, ok := headers[traceparentHeader]; ok {
		scratch[traceparentHeader] = tp
	}
	func() {
		defer t.guard("Inject")
		t.i.Inject(ctx, scratch)
	}()
	if tp, ok := scratch[traceparentHeader]; ok && traceparent.Valid(tp) {
		headers[traceparentHeader] = tp
		if ts, ok := scratch[tracestateHeader]; ok {
			headers[tracestateHeader] = ts
		}
	}
}

const tracestateHeader = "tracestate"

// The outcomes of a consumed record (EventConsumed), and the type label of a record whose type
// its processor does not handle.
const (
	consumedHandled   = "handled"
	consumedDuplicate = "duplicate"
	consumedSkipped   = "skipped"
	consumedFailed    = "failed"
	consumedParked    = "parked"
	otherEventType    = "other"
)

// outboxPublished records one send of the relay that ended with err (nil: the event store took it).
func (t *telemetry) outboxPublished(err error) {
	if !t.enabled() {
		return
	}
	outcome := "ok"
	if err != nil {
		outcome = "failed"
	}
	defer t.guard("OutboxPublished")
	t.i.OutboxPublished(outcome)
}

// eventConsumed records the final outcome of one record in processor.
func (t *telemetry) eventConsumed(processor, eventType, outcome string) {
	if !t.enabled() {
		return
	}
	defer t.guard("EventConsumed")
	t.i.EventConsumed(processor, eventType, outcome)
}

// eventHandled records one stage-1 attempt of processor that began at started (from now).
func (t *telemetry) eventHandled(processor, eventType string, started time.Time) {
	if !t.enabled() || started.IsZero() {
		return
	}
	defer t.guard("EventHandled")
	t.i.EventHandled(processor, eventType, time.Since(started))
}

// The outcomes of a saga's event handling (SagaEvent) and of an idempotent call (ExternalCall).
const (
	sagaEventHandled  = "handled"
	sagaEventNoMatch  = "no_match"
	sagaEventConflict = "conflict"
	sagaEventParked   = "parked"
	externalSucceeded = "succeeded"
	externalReplayed  = "replayed"
	externalFailed    = "failed"
	externalRetryable = "retryable"
	externalUnknown   = "unknown"
)

func (t *telemetry) sagaStarted(sagaType string) {
	if !t.enabled() {
		return
	}
	defer t.guard("SagaStarted")
	t.i.SagaStarted(sagaType)
}

func (t *telemetry) sagaEnded(sagaType string) {
	if !t.enabled() {
		return
	}
	defer t.guard("SagaEnded")
	t.i.SagaEnded(sagaType)
}

func (t *telemetry) sagaEvent(sagaType, outcome string) {
	if !t.enabled() {
		return
	}
	defer t.guard("SagaEvent")
	t.i.SagaEvent(sagaType, outcome)
}

func (t *telemetry) deadlineFired(name string) {
	if !t.enabled() {
		return
	}
	defer t.guard("DeadlineFired")
	t.i.DeadlineFired(name)
}

func (t *telemetry) externalCall(handler, outcome string) {
	if !t.enabled() {
		return
	}
	defer t.guard("ExternalCall")
	t.i.ExternalCall(handler, outcome)
}

// sagaCommandFailure records a failure notice nothing handled (or an event the outbox refused).
func (t *telemetry) sagaCommandFailure(commandType string, reason FailureReason) {
	if !t.enabled() {
		return
	}
	defer t.guard("SagaCommandFailure")
	t.i.SagaCommandFailure(commandType, string(reason))
}

// noticeReceived reports a hub notice of kind about the contract of typ.
func (t *telemetry) noticeReceived(kind, typ string) {
	if !t.enabled() {
		return
	}
	defer t.guard("NoticeReceived")
	t.i.NoticeReceived(kind, typ)
}

// refusedOrCancelled is true for an error that records no call: the caller's own cancellation,
// and a call its options refused (a reserved header, an invalid option).
func refusedOrCancelled(err error) bool {
	var refused *localRefusal
	return errors.Is(err, context.Canceled) || errors.As(err, &refused)
}

// requestOutcome is the outcome label of a call that ended with err (nil: "ok"). It is the hub's
// outcome names for an [*Error], "unavailable" when no hub took the request or its stream broke
// before the answer, "invalid_request" for an answer that does not decode, "timeout" for the
// caller's own deadline, and "error" for anything else. The caller's own cancellation is not an
// outcome: a call it ends records nothing (see requestDone).
func requestOutcome(err error) string {
	if err == nil {
		return "ok"
	}
	var e *Error
	if errors.As(err, &e) {
		switch e.Code {
		case CodeNoHandler:
			return "no_handler"
		case CodeTimeout:
			return "timeout"
		case CodeHandlerDisconnected:
			return "handler_disconnected"
		case CodeResourceExhausted:
			return "resource_exhausted"
		case CodeHandlerError:
			return "handler_error"
		case CodeUnauthenticated, CodePermissionDenied:
			return "denied"
		case CodeInvalidRequest:
			return "invalid_request"
		case CodeCancelled:
			return "cancelled"
		}
		return "handler_error"
	}
	var u *undecodableReply
	var r *localRefusal
	switch {
	case errors.As(err, &u):
		return "invalid_request"
	case errors.As(err, &r):
		return "invalid_request"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, ErrOutcomeUnknown), errors.Is(err, ErrNeverSent):
		return "unavailable"
	}
	return "error"
}

// localRefusal is the error of a call refused before anything was built or sent: a reserved
// header, a negative timeout, an invalid retry policy.
type localRefusal struct{ err error }

func (e *localRefusal) Error() string { return e.err.Error() }
func (e *localRefusal) Unwrap() error { return e.err }

// undecodableReply is the error of a call whose answer does not decode as the wanted type.
type undecodableReply struct {
	typ string
	err error
}

func (e *undecodableReply) Error() string {
	return fmt.Sprintf("snodra: cannot decode the answer of %s: %v", e.typ, e.err)
}
func (e *undecodableReply) Unwrap() error { return e.err }

// kindLabel is the kind label of a request: "command" or "query".
func kindLabel(commandKind bool) string {
	if commandKind {
		return "command"
	}
	return "query"
}
