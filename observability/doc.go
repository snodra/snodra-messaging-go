// Package observability reports what snodra-messaging-go does to OpenTelemetry: the library's metrics
// and the traces of the requests its handlers serve. It implements snodra.Instrumentation on
// the OpenTelemetry API only; the application installs the SDK and its exporters.
//
//	app, err := snodra.New(
//		snodra.ServiceName("orders-service"),
//		snodra.Telemetry(observability.New()),
//	)
//
// New uses the global meter provider, tracer provider and propagator, so install them before
// New (or pass them with WithMeterProvider, WithTracerProvider and WithPropagator). With none
// installed the API's no-op providers record nothing, which costs a few small allocations per
// request (the attributes); for none at all, do not pass the instrumentation to the library. One
// Instrumentation serves one App: its gauges are that App's, and end at its Shutdown.
//
// # Metrics
//
// The instrument names, units and attributes are the same for every Snodra library, so a
// dashboard works for services written with any of them. A Prometheus export turns the dots into underscores, adds
// the unit (s becomes _seconds) and _total to a counter.
//
//   - snodra.hub.client.request.duration (histogram, s; kind, type, outcome): a Send or Query,
//     from the call to its result, retries included. kind is command or query; outcome is ok,
//     no_handler, timeout, handler_disconnected, resource_exhausted, handler_error, denied,
//     invalid_request, cancelled, unavailable or error.
//   - snodra.hub.client.handlers.in.flight (gauge): requests from the hubs whose handler runs.
//   - snodra.hub.client.connected.hubs (gauge): hubs with an acknowledged stream.
//   - snodra.hub.client.token.fetches (counter; result): OAuth2 access token fetches by result
//     (ok, http_error, oauth_error, io_error, bad_response). Every counter series exists at 0
//     from the start.
//   - snodra.hub.client.certificate.rotations (counter): client certificate pairs presented
//     after the first.
//   - snodra.hub.client.credentials.refreshes.sent (counter): credential refreshes written to
//     the hubs.
//   - snodra.hub.client.notices (counter; kind, type): notices the hubs sent about a contract
//     this instance uses (see snodra.OnNotice): kind is deprecated, incompatible or unknown (a
//     kind a later hub added), type the contract's message type. Its series start with their
//     first notice.
//   - snodra.outbox.published (counter; outcome): send attempts of the outbox relay, ok or
//     failed. Both series exist at 0 from the relay's first count of the outbox.
//   - snodra.outbox.pending (gauge): outbox entries neither sent nor given up, held by any
//     instance, as the relay last counted them (at most every 5 s).
//   - snodra.outbox.oldest.age (gauge, s): the age of the oldest of them, 0 when none. The two
//     outbox gauges exist only in an instance whose relay runs, once it counted the outbox. The
//     instrumentation asks for that count (it is a snodra.OutboxCounter): the relay then runs two
//     store queries every 5 s; an Instrumentation that does not ask is never counted for.
//   - snodra.events.consumed (counter; processor, type, outcome): the final outcome of each record
//     in each event processor: handled, duplicate, skipped (a type the processor does not handle,
//     or another version of one it does), failed (given up without a dead letter) or parked (taken
//     by the dead letters). type is the record's type when the processor handles it, else other.
//   - snodra.event.handler.duration (histogram, s; processor, type): each stage-1 attempt of a
//     delivered record (its transaction, marker and handlers), whether the handlers ran, failed
//     or found the marker.
//   - snodra.processor.state (gauge; processor, state): for every processor this instance
//     started, 1 for its state now (starting, running, paused, failing or stopped) and 0 for the
//     four others.
//   - snodra.processor.lag (gauge; processor, segment): the records behind the head of each segment
//     assigned here whose lag is known (an unknown lag has no series; 0 means caught up). A
//     segment that leaves the assignment reads 0 at the next collection, then its series ends;
//     with several metric readers only the one that collects first sees that 0.
//   - snodra.dead.letters (gauge; processor): the processor's dead letters as last counted (mode
//     collection; 0 in the other modes).
//   - snodra.sagas.started, snodra.sagas.ended (counters; type): saga instances an event started,
//     and that an event or a deadline ended, per saga type, once the handling committed.
//   - snodra.saga.events (counter; type, outcome): each handling of an event by a saga type:
//     handled, no_match (no live instance matched and it starts none), conflict (an attempt lost a
//     race: one per lost attempt; the last is then parked) or parked. A duplicate counts nothing.
//   - snodra.deadlines.fired (counter; name): deadlines whose handler ran, per deadline name.
//   - snodra.external.calls (counter; handler, outcome): calls of an idempotent handler, handler
//     the handled message's type: succeeded, replayed (a stored success returned), failed (for
//     good, or a stored failure returned), retryable or unknown.
//   - snodra.saga.command.failures (counter; type, reason): SagaCommandFailed notices nothing in
//     the service handled (or whose delivery was given up), type the failed command's and reason
//     its stored reason (NO_HANDLER, DENIED, INVALID, FAILED, UNKNOWN_OUTCOME, EXHAUSTED); also a
//     saga's event the outbox refused, with reason INVALID.
//   - snodra.sagas.active (gauge; type): live (not ended) saga instances per saga type, held by any
//     instance, counted every 15 s; every saga type of the service reads, 0 when it has none.
//   - snodra.saga.dispatch.pending (gauge): commands and events saga handlers recorded that the
//     relay has not dispatched yet (and not given up on), counted every 15 s.
//   - snodra.deadlines.due (gauge; name): scheduled deadlines past their due time per name,
//     counted after every poll of the deadline scheduler; a name once overdue reads 0 when none is.
//
// The counters of the sagas have no description, and their series start with their first count.
// The saga gauges exist only in an instance with sagas, from its first count. The
// instrumentation asks for that count (it is a snodra.SagaCounter): the instance then runs two
// store queries every 15 s and one after every deadline poll (every second by default); an
// Instrumentation that does not ask is never counted for.
//
// The processor gauges are sampled every 5 s from the status the instance reports to the hubs,
// so an export never waits for a store or a subscription.
//
// The scope of the instruments and of the spans is [ScopeName].
//
// # Traces
//
// A request a handler serves gets a server span named after the message type, a child of the
// request's valid traceparent header (with its tracestate). The requests the handler sends,
// with the context it was given, carry the span's trace context as their traceparent and
// tracestate. A request sent outside any handler carries the trace context of the context it
// is sent with.
//
// See https://snodra.damoreira.com/docs/library-authors/messages/ (Trace context).
package observability
