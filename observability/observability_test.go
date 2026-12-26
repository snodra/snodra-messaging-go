package observability_test

import (
	"context"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	snodra "github.com/snodra/snodra-messaging-go"
	"github.com/snodra/snodra-messaging-go/observability"
)

func is[T comparable](t testing.TB, got, want T) {
	t.Helper()
	if got != want {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func collect(t *testing.T, r *sdkmetric.ManualReader) map[string]metricdata.Metrics {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := r.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	out := map[string]metricdata.Metrics{}
	for _, sm := range rm.ScopeMetrics {
		is(t, sm.Scope.Name, "snodra") // C1: the instrumentation scope every library uses
		for _, m := range sm.Metrics {
			out[m.Name] = m
		}
	}
	return out
}

func attrs(kv ...string) attribute.Set {
	var a []attribute.KeyValue
	for i := 0; i < len(kv); i += 2 {
		a = append(a, attribute.String(kv[i], kv[i+1]))
	}
	return attribute.NewSet(a...)
}

func TestInstrumentNamesAndLabels(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	i := observability.New(observability.WithMeterProvider(mp))
	i.RequestDone("command", "orders.PlaceOrder", "ok", 30*time.Millisecond)
	i.RequestDone("query", "orders.GetOrder", "timeout", 2*time.Second)
	i.TokenFetched("ok")
	i.TokenFetched("ok")
	i.TokenFetched("oauth_error")
	i.CertificateRotated()
	i.CredentialsRefreshSent()
	i.CredentialsRefreshSent()
	calls := 0
	i.ObserveGauges(func() snodra.Gauges {
		calls++
		return snodra.Gauges{HandlersInFlight: 3, ConnectedHubs: 2}
	})

	got := collect(t, reader)
	is(t, calls, 1) // both gauges from one read

	h, ok := got["snodra.hub.client.request.duration"].Data.(metricdata.Histogram[float64])
	is(t, ok, true)
	is(t, got["snodra.hub.client.request.duration"].Unit, "s")
	is(t, len(h.DataPoints), 2)
	for _, p := range h.DataPoints {
		if !slices.Equal(p.Bounds, []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60}) {
			t.Fatalf("bounds %v", p.Bounds)
		}
		is(t, p.Count, uint64(1))
		switch {
		case p.Attributes.Equals(&[]attribute.Set{attrs("kind", "command", "type", "orders.PlaceOrder", "outcome", "ok")}[0]):
			is(t, p.Sum, 0.03)
		case p.Attributes.Equals(&[]attribute.Set{attrs("kind", "query", "type", "orders.GetOrder", "outcome", "timeout")}[0]):
			is(t, p.Sum, 2.0)
		default:
			t.Fatalf("attributes %v", p.Attributes)
		}
	}

	gauge := func(name string) int64 {
		g, ok := got[name].Data.(metricdata.Gauge[int64])
		is(t, ok, true)
		is(t, len(g.DataPoints), 1)
		is(t, g.DataPoints[0].Attributes.Len(), 0)
		is(t, got[name].Unit, "")
		return g.DataPoints[0].Value
	}
	is(t, gauge("snodra.hub.client.handlers.in.flight"), 3)
	is(t, gauge("snodra.hub.client.connected.hubs"), 2)

	counter := func(name string) metricdata.Sum[int64] {
		s, ok := got[name].Data.(metricdata.Sum[int64])
		is(t, ok, true)
		is(t, s.IsMonotonic, true)
		return s
	}
	tokens := counter("snodra.hub.client.token.fetches")
	is(t, len(tokens.DataPoints), 5) // the others stay at 0
	for _, p := range tokens.DataPoints {
		v, _ := p.Attributes.Value("result")
		switch v.AsString() {
		case "ok":
			is(t, p.Value, 2)
		case "oauth_error":
			is(t, p.Value, 1)
		case "http_error", "io_error", "bad_response":
			is(t, p.Value, 0)
		default:
			t.Fatalf("result %v", v)
		}
	}
	is(t, counter("snodra.hub.client.certificate.rotations").DataPoints[0].Value, 1)
	is(t, counter("snodra.hub.client.credentials.refreshes.sent").DataPoints[0].Value, 2)
	is(t, got["snodra.hub.client.token.fetches"].Description, "Access token fetches by result")
}

func TestTheHandlerSpanIsAChildOfTheIncomingTraceparent(t *testing.T) {
	const traceID, parentID = "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	i := observability.New(observability.WithTracerProvider(tp), observability.WithMeterProvider(sdkmetric.NewMeterProvider()),
		observability.WithPropagator(propagation.TraceContext{}))

	ctx, done := i.StartHandling(context.Background(), snodra.Handling{
		Type: "orders.PlaceOrder", Kind: "command", Traceparent: "00-" + traceID + "-" + parentID + "-01", Tracestate: "v=1"})
	headers := map[string]string{}
	i.Inject(ctx, headers)
	done(nil)

	spans := rec.Ended()
	is(t, len(spans), 1)
	span := spans[0]
	is(t, span.Name(), "orders.PlaceOrder")
	is(t, span.InstrumentationScope().Name, "snodra")
	is(t, span.SpanKind(), trace.SpanKindServer)
	is(t, span.SpanContext().TraceID().String(), traceID)
	is(t, span.Parent().SpanID().String(), parentID)
	is(t, span.Parent().IsRemote(), true)
	is(t, headers["traceparent"], "00-"+traceID+"-"+span.SpanContext().SpanID().String()+"-01")
	is(t, headers["tracestate"], "v=1")
	is(t, len(headers), 2)
}

func TestAFailedHandlingMarksItsSpan(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	i := observability.New(observability.WithTracerProvider(tp), observability.WithMeterProvider(sdkmetric.NewMeterProvider()))
	_, done := i.StartHandling(context.Background(), snodra.Handling{Type: "orders.GetOrder", Kind: "query"})
	done(context.DeadlineExceeded)
	span := rec.Ended()[0]
	is(t, span.Status().Code.String(), "Error")
	is(t, len(span.Events()), 1)
	is(t, span.Parent().IsValid(), false) // no traceparent: a new trace
}

func TestWithoutAPropagatorTheTraceContextIsStillUsed(t *testing.T) {
	// No global propagator is installed in this test binary.
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	i := observability.New(observability.WithTracerProvider(tp), observability.WithMeterProvider(sdkmetric.NewMeterProvider()))
	ctx, done := i.StartHandling(context.Background(), snodra.Handling{
		Type: "orders.PlaceOrder", Kind: "command", Traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"})
	h := map[string]string{}
	i.Inject(ctx, h)
	done(nil)
	is(t, rec.Ended()[0].SpanContext().TraceID().String(), "4bf92f3577b34da6a3ce929d0e0e4736")
	is(t, h["traceparent"] != "", true)
}

func TestWithoutAnSDKEveryCallIsSafeAndRecordsNothing(t *testing.T) {
	i := observability.New() // no SDK installed: the API's no-op providers
	i.RequestDone("command", "t", "ok", time.Millisecond)
	i.TokenFetched("ok")
	i.CertificateRotated()
	i.CredentialsRefreshSent()
	i.ObserveGauges(func() snodra.Gauges { t.Error("a no-op meter never reads"); return snodra.Gauges{} })
	ctx, done := i.StartHandling(context.Background(), snodra.Handling{Type: "t", Kind: "query"})
	done(nil)
	i.Inject(ctx, map[string]string{})
}

func TestEveryCounterSeriesExistsAtZeroFromTheStart(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	observability.New(observability.WithMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))))
	got := collect(t, reader)
	tokens := got["snodra.hub.client.token.fetches"].Data.(metricdata.Sum[int64])
	seen := map[string]int64{}
	for _, p := range tokens.DataPoints {
		v, _ := p.Attributes.Value("result")
		seen[v.AsString()] = p.Value
	}
	is(t, len(seen), 5)
	for _, r := range []string{"ok", "http_error", "oauth_error", "io_error", "bad_response"} {
		v, ok := seen[r]
		is(t, ok, true)
		is(t, v, 0)
	}
	for _, name := range []string{"snodra.hub.client.certificate.rotations", "snodra.hub.client.credentials.refreshes.sent"} {
		s := got[name].Data.(metricdata.Sum[int64])
		is(t, len(s.DataPoints), 1)
		is(t, s.DataPoints[0].Value, 0)
	}
}

func TestEveryDescriptionIsRusts(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	i := observability.New(observability.WithMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))))
	i.RequestDone("command", "t", "ok", time.Millisecond)
	i.ObserveGauges(func() snodra.Gauges { return snodra.Gauges{} })
	i.NoticeReceived("deprecated", "t")
	got := collect(t, reader)
	for name, want := range map[string]string{
		"snodra.hub.client.request.duration":           "Commands and queries sent through the hub, from the call to its result (retries included), per kind, type and outcome",
		"snodra.hub.client.handlers.in.flight":         "Incoming hub requests being handled or waiting for a handler permit",
		"snodra.hub.client.connected.hubs":             "Hubs with an acknowledged stream",
		"snodra.hub.client.token.fetches":              "Access token fetches by result",
		"snodra.hub.client.certificate.rotations":      "Client certificate pairs adopted from the files",
		"snodra.hub.client.credentials.refreshes.sent": "ClientMessage.credentials written to the hubs",
		"snodra.hub.client.notices":                    "Notices received from the hubs about a contract this instance uses, per kind (deprecated, incompatible, unknown) and type",
	} {
		is(t, got[name].Description, want)
	}
}

func TestTheGaugeCallbackEndsWithTheApp(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	i := observability.New(observability.WithMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))))
	reads := 0
	i.ObserveGauges(func() snodra.Gauges { reads++; return snodra.Gauges{ConnectedHubs: 1} })
	collect(t, reader)
	is(t, reads, 1)
	stopper, ok := i.(snodra.GaugesStopper)
	is(t, ok, true)
	stopper.StopObservingGauges()
	stopper.StopObservingGauges() // twice is harmless
	collect(t, reader)
	is(t, reads, 1) // no longer read, no longer holding the app
}

// distinct is the key of the attribute set kv.
func distinct(kv ...string) attribute.Distinct {
	set := attrs(kv...)
	return set.Equivalent()
}

// sumPoints are a counter's points by their attribute set.
func sumPoints(t *testing.T, m metricdata.Metrics) map[attribute.Distinct]int64 {
	t.Helper()
	s, ok := m.Data.(metricdata.Sum[int64])
	is(t, ok, true)
	is(t, s.IsMonotonic, true)
	out := map[attribute.Distinct]int64{}
	for _, p := range s.DataPoints {
		out[p.Attributes.Equivalent()] = p.Value
	}
	return out
}

// gaugePoints are an int64 gauge's points by their attribute set.
func gaugePoints(t *testing.T, m metricdata.Metrics) map[attribute.Distinct]int64 {
	t.Helper()
	g, ok := m.Data.(metricdata.Gauge[int64])
	is(t, ok, true)
	out := map[attribute.Distinct]int64{}
	for _, p := range g.DataPoints {
		out[p.Attributes.Equivalent()] = p.Value
	}
	return out
}

// keys are the attribute keys of every point of m, the same for each.
func keys(t *testing.T, sets []attribute.Set) string {
	t.Helper()
	var first string
	for i, s := range sets {
		var names []string
		for _, kv := range s.ToSlice() {
			names = append(names, string(kv.Key))
		}
		joined := strings.Join(names, ",")
		if i == 0 {
			first = joined
		} else if joined != first {
			t.Fatalf("attribute keys %s and %s", first, joined)
		}
	}
	return first
}

func attributeSets(m metricdata.Metrics) []attribute.Set {
	var sets []attribute.Set
	switch d := m.Data.(type) {
	case metricdata.Sum[int64]:
		for _, p := range d.DataPoints {
			sets = append(sets, p.Attributes)
		}
	case metricdata.Gauge[int64]:
		for _, p := range d.DataPoints {
			sets = append(sets, p.Attributes)
		}
	case metricdata.Gauge[float64]:
		for _, p := range d.DataPoints {
			sets = append(sets, p.Attributes)
		}
	case metricdata.Histogram[float64]:
		for _, p := range d.DataPoints {
			sets = append(sets, p.Attributes)
		}
	}
	return sets
}

// eventGauges are gauges with the outbox counted and two processors.
func eventGauges() snodra.Gauges {
	return snodra.Gauges{
		OutboxSampled:   true,
		OutboxPending:   3,
		OutboxOldestAge: 90 * time.Second,
		Processors: []snodra.ProcessorGauges{
			{Processor: "default", State: "running", Lag: map[string]int64{"0": 5, "1": 0, "2": -1}, DeadLetters: 2},
			{Processor: "audit", State: "paused", Lag: map[string]int64{}, DeadLetters: 0},
		},
	}
}

func TestEventInstrumentsHaveTheDocumentedNamesUnitsAndAttributes(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	i := observability.New(observability.WithMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))))
	i.OutboxPublished("ok")
	i.OutboxPublished("ok")
	i.OutboxPublished("failed")
	i.EventConsumed("default", "orders.OrderPlaced", "handled")
	i.EventConsumed("default", "orders.OrderPlaced", "handled")
	i.EventConsumed("audit", "other", "skipped")
	i.EventHandled("default", "orders.OrderPlaced", 30*time.Millisecond)
	i.EventHandled("default", "orders.OrderPlaced", 2*time.Second)
	i.ObserveGauges(eventGauges)
	got := collect(t, reader)

	for name, want := range map[string]struct{ unit, keys, description string }{
		"snodra.outbox.published":       {"", "outcome", "Outbox send attempts by outcome"},
		"snodra.events.consumed":        {"", "outcome,processor,type", "Records consumed per event processor, by final outcome"},
		"snodra.event.handler.duration": {"s", "processor,type", "Stage-1 handling time of a consumed record"},
		"snodra.outbox.pending":         {"", "", "Outbox documents not yet published (and not given up on)"},
		"snodra.outbox.oldest.age":      {"s", "", "Age of the oldest unpublished outbox document, 0 when none"},
		"snodra.processor.state":        {"", "processor,state", "1 for the processor's current state"},
		"snodra.processor.lag":          {"", "processor,segment", "Records behind the head per assigned segment"},
		"snodra.dead.letters":           {"", "processor", "Dead letters of the processor (mode collection)"},
	} {
		m, ok := got[name]
		if !ok {
			t.Fatalf("no instrument %s", name)
		}
		is(t, m.Unit, want.unit)
		is(t, m.Description, want.description)
		is(t, keys(t, attributeSets(m)), want.keys)
	}

	published := sumPoints(t, got["snodra.outbox.published"])
	is(t, len(published), 2)
	is(t, published[distinct("outcome", "ok")], 2)
	is(t, published[distinct("outcome", "failed")], 1)

	consumed := sumPoints(t, got["snodra.events.consumed"])
	is(t, len(consumed), 2)
	is(t, consumed[distinct("processor", "default", "type", "orders.OrderPlaced", "outcome", "handled")], 2)
	is(t, consumed[distinct("processor", "audit", "type", "other", "outcome", "skipped")], 1)

	h, ok := got["snodra.event.handler.duration"].Data.(metricdata.Histogram[float64])
	is(t, ok, true)
	is(t, len(h.DataPoints), 1)
	p := h.DataPoints[0]
	is(t, p.Attributes.Equals(&[]attribute.Set{attrs("processor", "default", "type", "orders.OrderPlaced")}[0]), true)
	is(t, p.Count, uint64(2))
	is(t, math.Abs(p.Sum-2.03) < 1e-9, true)
	if !slices.Equal(p.Bounds, []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60}) {
		t.Fatalf("bounds %v", p.Bounds)
	}

	pending := gaugePoints(t, got["snodra.outbox.pending"])
	is(t, len(pending), 1)
	is(t, pending[distinct()], 3)
	age, ok := got["snodra.outbox.oldest.age"].Data.(metricdata.Gauge[float64])
	is(t, ok, true)
	is(t, len(age.DataPoints), 1)
	is(t, age.DataPoints[0].Value, 90.0)

	lag := gaugePoints(t, got["snodra.processor.lag"])
	is(t, len(lag), 2) // an unknown lag has no series
	is(t, lag[distinct("processor", "default", "segment", "0")], 5)
	is(t, lag[distinct("processor", "default", "segment", "1")], 0)

	letters := gaugePoints(t, got["snodra.dead.letters"])
	is(t, len(letters), 2)
	is(t, letters[distinct("processor", "default")], 2)
	is(t, letters[distinct("processor", "audit")], 0)
}

func TestProcessorStateIsOneForTheCurrentStateOnly(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	i := observability.New(observability.WithMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))))
	i.ObserveGauges(eventGauges)
	state := gaugePoints(t, collect(t, reader)["snodra.processor.state"])
	is(t, len(state), 10) // every state of each processor
	for _, processor := range []struct{ name, current string }{{"default", "running"}, {"audit", "paused"}} {
		for _, s := range []string{"starting", "running", "paused", "failing", "stopped"} {
			want := int64(0)
			if s == processor.current {
				want = 1
			}
			v, ok := state[distinct("processor", processor.name, "state", s)]
			is(t, ok, true)
			is(t, v, want)
		}
	}
}

// A segment that leaves the assignment reads 0 at the next collection, then its series goes away:
// a series that stopped at its last value would read, next to its new owner's, as a lag nobody
// has. A segment whose lag becomes unknown has no series at once.
func TestADepartedSegmentReadsZeroOnceThenGoesAway(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	i := observability.New(observability.WithMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))))
	lags := []map[string]int64{
		{"0": 5, "1": 7},
		{"0": 4, "1": -1}, // 1 is still assigned, its lag unknown
		{"1": 3},          // 0 left
		{"1": 3},
	}
	n := 0
	i.ObserveGauges(func() snodra.Gauges {
		g := snodra.Gauges{Processors: []snodra.ProcessorGauges{{Processor: "default", State: "running", Lag: lags[n]}}}
		n++
		return g
	})
	seg := func(s string) attribute.Distinct { return distinct("processor", "default", "segment", s) }
	lag := func() map[attribute.Distinct]int64 { return gaugePoints(t, collect(t, reader)["snodra.processor.lag"]) }

	first := lag()
	is(t, len(first), 2)
	second := lag()
	is(t, len(second), 1)
	is(t, second[seg("0")], 4)
	third := lag()
	is(t, len(third), 2)
	is(t, third[seg("0")], 0) // departed: 0 once
	is(t, third[seg("1")], 3)
	fourth := lag()
	is(t, len(fourth), 1)
	_, still := fourth[seg("0")]
	is(t, still, false)
}

// The outbox gauges, and both outcomes of the send counter at 0, appear once the relay counted the
// outbox; a service without a relay exports none of them.
func TestTheOutboxSeriesAppearWithTheRelaysFirstCount(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	i := observability.New(observability.WithMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))))
	sampled := false
	i.ObserveGauges(func() snodra.Gauges {
		return snodra.Gauges{OutboxSampled: sampled, OutboxPending: 0}
	})
	got := collect(t, reader)
	for _, name := range []string{"snodra.outbox.pending", "snodra.outbox.oldest.age", "snodra.outbox.published"} {
		if m, ok := got[name]; ok && len(attributeSets(m)) > 0 {
			t.Fatalf("%s exported before the relay counted the outbox", name)
		}
	}
	sampled = true
	got = collect(t, reader)
	is(t, gaugePoints(t, got["snodra.outbox.pending"])[distinct()], 0)
	is(t, got["snodra.outbox.oldest.age"].Data.(metricdata.Gauge[float64]).DataPoints[0].Value, 0.0)
	published := sumPoints(t, got["snodra.outbox.published"])
	is(t, len(published), 2)
	is(t, published[distinct("outcome", "ok")], 0)
	is(t, published[distinct("outcome", "failed")], 0)
}

// The relay counts the outbox in the store only for an instrumentation that asks: this one does.
func TestTheInstrumentationAsksForTheOutboxCount(t *testing.T) {
	c, ok := observability.New(observability.WithMeterProvider(sdkmetric.NewMeterProvider())).(snodra.OutboxCounter)
	is(t, ok, true)
	is(t, c.CountsOutbox(), true)
}

// The saga, deadline and external-call instruments: names, units, descriptions, attribute keys
// and values. The counters have no description; a counter series starts with its first count.
func TestSagaInstrumentsHaveTheDocumentedNamesAndAttributes(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	i := observability.New(observability.WithMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))))
	got := collect(t, reader)
	for _, name := range []string{"snodra.sagas.started", "snodra.sagas.ended", "snodra.saga.events",
		"snodra.deadlines.fired", "snodra.external.calls", "snodra.saga.command.failures"} {
		if m, ok := got[name]; ok && len(attributeSets(m)) > 0 {
			t.Fatalf("%s has a series before its first count", name)
		}
	}
	i.SagaStarted("orders")
	i.SagaStarted("orders")
	i.SagaEnded("orders")
	for _, outcome := range []string{"handled", "handled", "no_match", "conflict", "parked"} {
		i.SagaEvent("orders", outcome)
	}
	i.DeadlineFired("timeout")
	for _, outcome := range []string{"succeeded", "replayed", "failed", "retryable", "unknown", "unknown"} {
		i.ExternalCall("orders.Charge", outcome)
	}
	i.SagaCommandFailure("orders.ResolveOrder", "DENIED")
	i.SagaCommandFailure("orders.OrderShipped", "INVALID")
	i.ObserveGauges(func() snodra.Gauges {
		return snodra.Gauges{
			SagasSampled:        true,
			SagasActive:         map[string]int64{"orders": 2, "billing": 0},
			SagaDispatchPending: 3,
			DeadlinesDue:        map[string]int64{"timeout": 1, "reminder": 0},
		}
	})
	got = collect(t, reader)

	for name, want := range map[string]struct{ unit, keys, description string }{
		"snodra.sagas.started":         {"", "type", ""},
		"snodra.sagas.ended":           {"", "type", ""},
		"snodra.saga.events":           {"", "outcome,type", ""},
		"snodra.deadlines.fired":       {"", "name", ""},
		"snodra.external.calls":        {"", "handler,outcome", ""},
		"snodra.saga.command.failures": {"", "reason,type", ""},
		"snodra.sagas.active":          {"", "type", "Live (not ended) saga instances"},
		"snodra.saga.dispatch.pending": {"", "", "Commands and events saga handlers recorded that the relay has not dispatched yet (and not given up on)"},
		"snodra.deadlines.due":         {"", "name", "Scheduled deadlines past their due time"},
	} {
		m, ok := got[name]
		if !ok {
			t.Fatalf("no instrument %s", name)
		}
		is(t, m.Unit, want.unit)
		is(t, m.Description, want.description)
		is(t, keys(t, attributeSets(m)), want.keys)
	}

	started := sumPoints(t, got["snodra.sagas.started"])
	is(t, len(started), 1)
	is(t, started[distinct("type", "orders")], 2)
	is(t, sumPoints(t, got["snodra.sagas.ended"])[distinct("type", "orders")], 1)
	events := sumPoints(t, got["snodra.saga.events"])
	is(t, len(events), 4)
	is(t, events[distinct("type", "orders", "outcome", "handled")], 2)
	for _, outcome := range []string{"no_match", "conflict", "parked"} {
		is(t, events[distinct("type", "orders", "outcome", outcome)], 1)
	}
	is(t, sumPoints(t, got["snodra.deadlines.fired"])[distinct("name", "timeout")], 1)
	calls := sumPoints(t, got["snodra.external.calls"])
	is(t, len(calls), 5)
	for _, outcome := range []string{"succeeded", "replayed", "failed", "retryable"} {
		is(t, calls[distinct("handler", "orders.Charge", "outcome", outcome)], 1)
	}
	is(t, calls[distinct("handler", "orders.Charge", "outcome", "unknown")], 2)
	failures := sumPoints(t, got["snodra.saga.command.failures"])
	is(t, len(failures), 2)
	is(t, failures[distinct("type", "orders.ResolveOrder", "reason", "DENIED")], 1)
	is(t, failures[distinct("type", "orders.OrderShipped", "reason", "INVALID")], 1)

	active := gaugePoints(t, got["snodra.sagas.active"])
	is(t, len(active), 2)
	is(t, active[distinct("type", "orders")], 2)
	is(t, active[distinct("type", "billing")], 0)
	pending := gaugePoints(t, got["snodra.saga.dispatch.pending"])
	is(t, len(pending), 1)
	is(t, pending[distinct()], 3)
	due := gaugePoints(t, got["snodra.deadlines.due"])
	is(t, len(due), 2)
	is(t, due[distinct("name", "timeout")], 1)
	is(t, due[distinct("name", "reminder")], 0)
}

// The saga gauges exist once the sampler counted the store, the deadline gauge once a poll
// counted the overdue deadlines; a service without sagas exports none of them.
func TestTheSagaGaugesAppearWithTheFirstCount(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	i := observability.New(observability.WithMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))))
	var g snodra.Gauges
	i.ObserveGauges(func() snodra.Gauges { return g })
	got := collect(t, reader)
	for _, name := range []string{"snodra.sagas.active", "snodra.saga.dispatch.pending", "snodra.deadlines.due"} {
		if m, ok := got[name]; ok && len(attributeSets(m)) > 0 {
			t.Fatalf("%s exported before the first count", name)
		}
	}
	g = snodra.Gauges{SagasSampled: true, SagasActive: map[string]int64{"orders": 0}, DeadlinesDue: map[string]int64{}}
	got = collect(t, reader)
	is(t, gaugePoints(t, got["snodra.saga.dispatch.pending"])[distinct()], 0)
	is(t, gaugePoints(t, got["snodra.sagas.active"])[distinct("type", "orders")], 0)
	if m, ok := got["snodra.deadlines.due"]; ok && len(attributeSets(m)) > 0 {
		t.Fatal("a deadline series without a name that was ever due")
	}
}

// The library counts the saga gauges in the store only for an instrumentation that asks: this
// one does.
func TestTheInstrumentationAsksForTheSagaCount(t *testing.T) {
	c, ok := observability.New(observability.WithMeterProvider(sdkmetric.NewMeterProvider())).(snodra.SagaCounter)
	is(t, ok, true)
	is(t, c.CountsSagas(), true)
}

// snodra.hub.client.notices counts the hub notices by kind and type; its series start with their
// first notice (type is a contract this instance uses, unknown in advance).
func TestNoticesAreCountedByKindAndType(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	i := observability.New(observability.WithMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))))
	if m, ok := collect(t, reader)["snodra.hub.client.notices"]; ok && len(attributeSets(m)) > 0 {
		t.Fatal("snodra.hub.client.notices has a series before its first notice")
	}
	i.NoticeReceived("deprecated", "orders.PlaceOrder")
	i.NoticeReceived("deprecated", "orders.PlaceOrder")
	i.NoticeReceived("incompatible", "orders.OrderPlaced")
	i.NoticeReceived("unknown", "orders.PlaceOrder")
	m := collect(t, reader)["snodra.hub.client.notices"]
	is(t, m.Unit, "")
	is(t, m.Data.(metricdata.Sum[int64]).IsMonotonic, true)
	is(t, keys(t, attributeSets(m)), "kind,type")
	points := sumPoints(t, m)
	is(t, len(points), 3)
	is(t, points[distinct("kind", "deprecated", "type", "orders.PlaceOrder")], 2)
	is(t, points[distinct("kind", "incompatible", "type", "orders.OrderPlaced")], 1)
	is(t, points[distinct("kind", "unknown", "type", "orders.PlaceOrder")], 1)
}
