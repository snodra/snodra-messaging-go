package observability

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	snodra "github.com/snodra/snodra-messaging-go"
)

// ScopeName is the instrumentation scope of the library's instruments and spans: "snodra", the
// scope every official library uses
// (https://snodra.damoreira.com/docs/library-authors/messages/#trace-context).
const ScopeName = "snodra"

// The instrument names of the library.
const (
	requestDuration      = "snodra.hub.client.request.duration"
	handlersInFlight     = "snodra.hub.client.handlers.in.flight"
	connectedHubs        = "snodra.hub.client.connected.hubs"
	tokenFetches         = "snodra.hub.client.token.fetches"
	certificateRotations = "snodra.hub.client.certificate.rotations"
	credentialsRefreshes = "snodra.hub.client.credentials.refreshes.sent"
	notices              = "snodra.hub.client.notices"
	outboxPublished      = "snodra.outbox.published"
	outboxPending        = "snodra.outbox.pending"
	outboxOldestAge      = "snodra.outbox.oldest.age"
	eventsConsumed       = "snodra.events.consumed"
	eventHandlerDuration = "snodra.event.handler.duration"
	processorState       = "snodra.processor.state"
	processorLag         = "snodra.processor.lag"
	deadLetters          = "snodra.dead.letters"
	sagasStarted         = "snodra.sagas.started"
	sagasEnded           = "snodra.sagas.ended"
	sagaEvents           = "snodra.saga.events"
	sagasActive          = "snodra.sagas.active"
	sagaDispatchPending  = "snodra.saga.dispatch.pending"
	sagaCommandFailures  = "snodra.saga.command.failures"
	deadlinesFired       = "snodra.deadlines.fired"
	deadlinesDue         = "snodra.deadlines.due"
	externalCalls        = "snodra.external.calls"
)

// processorStates are the values of the state attribute of snodra.processor.state.
var processorStates = []string{"starting", "running", "paused", "failing", "stopped"}

// durationBoundaries are the bucket boundaries of the request duration, in seconds: the hub's.
var durationBoundaries = []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60}

// Option configures [New].
type Option func(*options)

type options struct {
	meters metric.MeterProvider
	traces trace.TracerProvider
	prop   propagation.TextMapPropagator
}

// WithMeterProvider records the metrics on mp instead of the global meter provider.
func WithMeterProvider(mp metric.MeterProvider) Option {
	return func(o *options) { o.meters = mp }
}

// WithTracerProvider starts the spans on tp instead of the global tracer provider.
func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(o *options) { o.traces = tp }
}

// WithPropagator reads and writes the trace context with p instead of the global propagator.
func WithPropagator(p propagation.TextMapPropagator) Option {
	return func(o *options) { o.prop = p }
}

// instrumentation is the snodra.Instrumentation on OpenTelemetry.
type instrumentation struct {
	snodra.NopInstrumentation // for a method added to the interface later

	meter  metric.Meter
	tracer trace.Tracer
	prop   propagation.TextMapPropagator // nil: the global one, or W3C trace context when that is none

	propOnce sync.Once
	resolved propagation.TextMapPropagator // prop, or what it stands for, from the first use on

	mu  sync.Mutex
	reg metric.Registration // the gauge callback; nil before ObserveGauges and after the app's shutdown

	duration  metric.Float64Histogram
	tokens    metric.Int64Counter
	rotations metric.Int64Counter
	refreshes metric.Int64Counter
	notices   metric.Int64Counter
	published metric.Int64Counter
	consumed  metric.Int64Counter
	handled   metric.Float64Histogram
	started   metric.Int64Counter
	ended     metric.Int64Counter
	sagaEvts  metric.Int64Counter
	fired     metric.Int64Counter
	calls     metric.Int64Counter
	failures  metric.Int64Counter

	outboxZeroed atomic.Bool // both outcomes of snodra.outbox.published exist, at 0 or more

	lagMu sync.Mutex
	// assigned are the segments of the last read, by processor; a segment that left since reads 0
	// at the next collection.
	assigned map[lagKey]struct{}
}

// lagKey names one segment of one processor.
type lagKey struct{ processor, segment string }

// New is the Instrumentation to pass to snodra.Telemetry; one Instrumentation serves one App (the
// gauges it observes are that App's). By default it uses the global meter provider, tracer
// provider and propagator, as they are when New runs for the providers and when the first request
// is handled or sent for the propagator. When no propagator is installed (Go's default is one that
// does nothing) it reads and writes the W3C trace context (traceparent and tracestate); to turn
// that off, pass WithPropagator(propagation.NewCompositeTextMapPropagator()), which is used as
// given.
//
// The hub-client counter series exist at 0 from the start (but snodra.hub.client.notices, whose
// series start with their first notice), and both outcomes of snodra.outbox.published from the
// relay's first count of the outbox, so a rate or increase sees the first event. A
// snodra.events.consumed series starts with its first record, a saga counter's series with its
// first count.
func New(opts ...Option) snodra.Instrumentation {
	var o options
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.meters == nil {
		o.meters = otel.GetMeterProvider()
	}
	if o.traces == nil {
		o.traces = otel.GetTracerProvider()
	}
	i := &instrumentation{
		meter:  o.meters.Meter(ScopeName),
		tracer: o.traces.Tracer(ScopeName),
		prop:   o.prop,
	}
	// Instrument builders report an error only for an invalid name, and give a working no-op
	// instrument with it: there is nothing to do with one.
	i.duration, _ = i.meter.Float64Histogram(requestDuration,
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(durationBoundaries...),
		metric.WithDescription("Commands and queries sent through the hub, from the call to its result (retries included), per kind, type and outcome"))
	i.tokens, _ = i.meter.Int64Counter(tokenFetches,
		metric.WithDescription("Access token fetches by result"))
	i.rotations, _ = i.meter.Int64Counter(certificateRotations,
		metric.WithDescription("Client certificate pairs adopted from the files"))
	i.refreshes, _ = i.meter.Int64Counter(credentialsRefreshes,
		metric.WithDescription("ClientMessage.credentials written to the hubs"))
	i.notices, _ = i.meter.Int64Counter(notices,
		metric.WithDescription("Notices received from the hubs about a contract this instance uses, per kind (deprecated, incompatible, unknown) and type"))
	i.published, _ = i.meter.Int64Counter(outboxPublished,
		metric.WithDescription("Outbox send attempts by outcome"))
	i.consumed, _ = i.meter.Int64Counter(eventsConsumed,
		metric.WithDescription("Records consumed per event processor, by final outcome"))
	i.handled, _ = i.meter.Float64Histogram(eventHandlerDuration,
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(durationBoundaries...),
		metric.WithDescription("Stage-1 handling time of a consumed record"))
	// The saga counters have no description.
	i.started, _ = i.meter.Int64Counter(sagasStarted)
	i.ended, _ = i.meter.Int64Counter(sagasEnded)
	i.sagaEvts, _ = i.meter.Int64Counter(sagaEvents)
	i.fired, _ = i.meter.Int64Counter(deadlinesFired)
	i.calls, _ = i.meter.Int64Counter(externalCalls)
	i.failures, _ = i.meter.Int64Counter(sagaCommandFailures)
	ctx := context.Background()
	for _, result := range []string{"ok", "http_error", "oauth_error", "io_error", "bad_response"} {
		i.tokens.Add(ctx, 0, metric.WithAttributeSet(attribute.NewSet(attribute.String("result", result))))
	}
	i.rotations.Add(ctx, 0)
	i.refreshes.Add(ctx, 0)
	return i
}

// propagator is the one to use now.
func (i *instrumentation) propagator() propagation.TextMapPropagator {
	i.propOnce.Do(func() {
		switch p := otel.GetTextMapPropagator(); {
		case i.prop != nil:
			i.resolved = i.prop
		case len(p.Fields()) > 0:
			i.resolved = p
		default:
			i.resolved = propagation.TraceContext{} // none installed: the protocol's own trace context
		}
	})
	return i.resolved
}

func (i *instrumentation) RequestDone(kind, msgType, outcome string, took time.Duration) {
	i.duration.Record(context.Background(), took.Seconds(), metric.WithAttributeSet(attribute.NewSet(
		attribute.String("kind", kind),
		attribute.String("type", msgType),
		attribute.String("outcome", outcome))))
}

func (i *instrumentation) TokenFetched(result string) {
	i.tokens.Add(context.Background(), 1, metric.WithAttributeSet(attribute.NewSet(attribute.String("result", result))))
}

func (i *instrumentation) CertificateRotated() {
	i.rotations.Add(context.Background(), 1)
}

func (i *instrumentation) CredentialsRefreshSent() {
	i.refreshes.Add(context.Background(), 1)
}

func (i *instrumentation) OutboxPublished(outcome string) {
	i.published.Add(context.Background(), 1, metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", outcome))))
}

func (i *instrumentation) EventConsumed(processor, eventType, outcome string) {
	i.consumed.Add(context.Background(), 1, metric.WithAttributeSet(attribute.NewSet(
		attribute.String("processor", processor),
		attribute.String("type", eventType),
		attribute.String("outcome", outcome))))
}

func (i *instrumentation) EventHandled(processor, eventType string, took time.Duration) {
	i.handled.Record(context.Background(), took.Seconds(), metric.WithAttributeSet(attribute.NewSet(
		attribute.String("processor", processor),
		attribute.String("type", eventType))))
}

func (i *instrumentation) SagaStarted(sagaType string) {
	i.started.Add(context.Background(), 1, metric.WithAttributeSet(attribute.NewSet(attribute.String("type", sagaType))))
}

func (i *instrumentation) SagaEnded(sagaType string) {
	i.ended.Add(context.Background(), 1, metric.WithAttributeSet(attribute.NewSet(attribute.String("type", sagaType))))
}

func (i *instrumentation) SagaEvent(sagaType, outcome string) {
	i.sagaEvts.Add(context.Background(), 1, metric.WithAttributeSet(attribute.NewSet(
		attribute.String("type", sagaType),
		attribute.String("outcome", outcome))))
}

func (i *instrumentation) DeadlineFired(name string) {
	i.fired.Add(context.Background(), 1, metric.WithAttributeSet(attribute.NewSet(attribute.String("name", name))))
}

func (i *instrumentation) ExternalCall(handler, outcome string) {
	i.calls.Add(context.Background(), 1, metric.WithAttributeSet(attribute.NewSet(
		attribute.String("handler", handler),
		attribute.String("outcome", outcome))))
}

func (i *instrumentation) SagaCommandFailure(commandType, reason string) {
	i.failures.Add(context.Background(), 1, metric.WithAttributeSet(attribute.NewSet(
		attribute.String("type", commandType),
		attribute.String("reason", reason))))
}

func (i *instrumentation) NoticeReceived(kind, typ string) {
	i.notices.Add(context.Background(), 1, metric.WithAttributeSet(attribute.NewSet(
		attribute.String("kind", kind),
		attribute.String("type", typ))))
}

// gauges are the observable instruments, all read by one callback.
type gauges struct {
	handlers, hubs, pending, state, lag, letters metric.Int64ObservableGauge
	active, dispatch, due                        metric.Int64ObservableGauge
	oldest                                       metric.Float64ObservableGauge
}

// ObserveGauges registers the gauges, read together by one callback.
func (i *instrumentation) ObserveGauges(read func() snodra.Gauges) {
	var g gauges
	var errs []error
	int64Gauge := func(name, description string) metric.Int64ObservableGauge {
		gauge, err := i.meter.Int64ObservableGauge(name, metric.WithDescription(description))
		errs = append(errs, err)
		return gauge
	}
	g.handlers = int64Gauge(handlersInFlight, "Incoming hub requests being handled or waiting for a handler permit")
	g.hubs = int64Gauge(connectedHubs, "Hubs with an acknowledged stream")
	g.pending = int64Gauge(outboxPending, "Outbox documents not yet published (and not given up on)")
	g.state = int64Gauge(processorState, "1 for the processor's current state")
	g.lag = int64Gauge(processorLag, "Records behind the head per assigned segment")
	g.letters = int64Gauge(deadLetters, "Dead letters of the processor (mode collection)")
	g.active = int64Gauge(sagasActive, "Live (not ended) saga instances")
	g.dispatch = int64Gauge(sagaDispatchPending, "Commands and events saga handlers recorded that the relay has not dispatched yet (and not given up on)")
	g.due = int64Gauge(deadlinesDue, "Scheduled deadlines past their due time")
	var err error
	g.oldest, err = i.meter.Float64ObservableGauge(outboxOldestAge, metric.WithUnit("s"),
		metric.WithDescription("Age of the oldest unpublished outbox document, 0 when none"))
	errs = append(errs, err)
	if err := errors.Join(errs...); err != nil {
		otel.Handle(err)
		return
	}
	reg, err := i.meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		i.observe(o, g, read())
		return nil
	}, g.handlers, g.hubs, g.pending, g.oldest, g.state, g.lag, g.letters, g.active, g.dispatch, g.due)
	if err != nil {
		otel.Handle(err)
		return
	}
	i.mu.Lock()
	old := i.reg
	i.reg = reg
	i.mu.Unlock()
	if old != nil {
		_ = old.Unregister()
	}
}

// CountsOutbox asks the relay for the outbox gauges (snodra.OutboxCounter): it counts the
// outbox in the store every few seconds for them.
func (i *instrumentation) CountsOutbox() bool { return true }

// CountsSagas asks for the saga gauges (snodra.SagaCounter): an instance with sagas counts its
// live instances and pending dispatch entries every 15 s, and its overdue deadlines after every
// poll of its deadline scheduler, in the store.
func (i *instrumentation) CountsSagas() bool { return true }

// observe records the gauges of one read. The outbox gauges exist once the relay has counted the
// outbox, and with them both outcomes of snodra.outbox.published (at 0 until a send). The saga
// gauges exist once the sagas were counted, a deadline name's once it was counted overdue (a type
// or name counted once keeps reading, at 0 when it has nothing). A segment
// whose lag is unknown has no lag series (0 means caught up); one that left the assignment since
// the last read reads 0 once, then its series ends: a series that stopped at its last value would
// read, next to its new owner's, as a lag nobody has. That 0 is observed once per instrumentation:
// with several metric readers on the meter provider only the reader that collects first sees it.
func (i *instrumentation) observe(o metric.Observer, g gauges, read snodra.Gauges) {
	o.ObserveInt64(g.handlers, read.HandlersInFlight)
	o.ObserveInt64(g.hubs, read.ConnectedHubs)
	if read.OutboxSampled {
		o.ObserveInt64(g.pending, read.OutboxPending)
		o.ObserveFloat64(g.oldest, max(read.OutboxOldestAge, 0).Seconds())
		if i.outboxZeroed.CompareAndSwap(false, true) {
			for _, outcome := range []string{"ok", "failed"} {
				i.published.Add(context.Background(), 0,
					metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", outcome))))
			}
		}
	}
	if read.SagasSampled {
		o.ObserveInt64(g.dispatch, read.SagaDispatchPending)
		for sagaType, n := range read.SagasActive {
			o.ObserveInt64(g.active, n, metric.WithAttributeSet(attribute.NewSet(attribute.String("type", sagaType))))
		}
	}
	for name, n := range read.DeadlinesDue {
		o.ObserveInt64(g.due, n, metric.WithAttributeSet(attribute.NewSet(attribute.String("name", name))))
	}
	assigned := map[lagKey]struct{}{}
	for _, p := range read.Processors {
		for _, state := range processorStates {
			value := int64(0)
			if state == p.State {
				value = 1
			}
			o.ObserveInt64(g.state, value, metric.WithAttributeSet(attribute.NewSet(
				attribute.String("processor", p.Processor), attribute.String("state", state))))
		}
		o.ObserveInt64(g.letters, p.DeadLetters, metric.WithAttributeSet(attribute.NewSet(
			attribute.String("processor", p.Processor))))
		for segment, lag := range p.Lag {
			assigned[lagKey{p.Processor, segment}] = struct{}{}
			if lag >= 0 {
				o.ObserveInt64(g.lag, lag, lagAttributes(p.Processor, segment))
			}
		}
	}
	i.lagMu.Lock()
	departed := i.assigned
	i.assigned = assigned
	i.lagMu.Unlock()
	for key := range departed {
		if _, still := assigned[key]; !still {
			o.ObserveInt64(g.lag, 0, lagAttributes(key.processor, key.segment))
		}
	}
}

func lagAttributes(processor, segment string) metric.ObserveOption {
	return metric.WithAttributeSet(attribute.NewSet(
		attribute.String("processor", processor), attribute.String("segment", segment)))
}

// StopObservingGauges ends the gauge callback when the App is shut down, so that it no longer
// holds the App.
func (i *instrumentation) StopObservingGauges() {
	i.mu.Lock()
	reg := i.reg
	i.reg = nil
	i.mu.Unlock()
	if reg != nil {
		if err := reg.Unregister(); err != nil {
			otel.Handle(err)
		}
	}
}

// StartHandling starts a server span named after the message type, a child of the request's
// traceparent.
func (i *instrumentation) StartHandling(ctx context.Context, h snodra.Handling) (context.Context, func(error)) {
	if h.Traceparent != "" {
		carrier := propagation.MapCarrier{"traceparent": h.Traceparent}
		if h.Tracestate != "" {
			carrier["tracestate"] = h.Tracestate
		}
		ctx = i.propagator().Extract(ctx, carrier)
	}
	ctx, span := i.tracer.Start(ctx, h.Type, trace.WithSpanKind(trace.SpanKindServer))
	return ctx, func(err error) {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}
}

// Inject writes the trace context of ctx.
func (i *instrumentation) Inject(ctx context.Context, headers map[string]string) {
	i.propagator().Inject(ctx, propagation.MapCarrier(headers))
}
