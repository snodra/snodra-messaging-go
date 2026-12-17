<p align="center">
  <img alt="Snodra Messaging for Go mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging-go/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">github.com/snodra/snodra-messaging-go/observability</h1>

<p align="center">
  OpenTelemetry metrics and tracing for the Snodra messaging suite.
</p>

<p align="center">
  <a href="https://pkg.go.dev/github.com/snodra/snodra-messaging-go/observability"><img alt="Go reference" src="https://pkg.go.dev/badge/github.com/snodra/snodra-messaging-go/observability.svg"></a>
  <a href="https://snodra.damoreira.com/docs/messaging/go/api/#telemetry"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging-go/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

`observability.New()`, the core's `snodra.Instrumentation` interface on the OpenTelemetry API: the library's metrics and
the traces of the requests its handlers serve. The core only defines the interface and costs nothing without one; this
module is where OpenTelemetry lives. It uses the OpenTelemetry API only: the application installs the SDK and its
exporters.

## Install

```sh
go get github.com/snodra/snodra-messaging-go/observability@v0.24.1
```

It needs Go 1.26 or later and depends on the core module of the same version and on the OpenTelemetry Go API.

## Usage

```go
app, err := snodra.New(
	snodra.ServiceName("orders-service"),
	snodra.HubAddress("snodra-server:7000"),
	snodra.Telemetry(observability.New()), // uses the global OpenTelemetry providers
)
```

`New` uses the global meter provider, tracer provider and propagator, so install them before `New`, or pass others with
`WithMeterProvider`, `WithTracerProvider` and `WithPropagator`. With none installed the API's no-op providers record
nothing, at the cost of a few small allocations per request; for none at all, do not pass the instrumentation. One
instrumentation serves one `App`: its gauges are that app's, and end at its `Shutdown`.

The instrument names, units and attributes are the same for every Snodra library, so a dashboard works for services
written with any of them: the hub client's calls, connections and credentials (`snodra.hub.client.*`), the outbox
(`snodra.outbox.published`, `.pending`, `.oldest.age`), the consumed events and their handling time
(`snodra.events.consumed`, `snodra.event.handler.duration`), the event processors (`snodra.processor.state`,
`snodra.processor.lag`), the dead letters (`snodra.dead.letters`), the sagas (`snodra.sagas.started`, `.ended`,
`.active`, `snodra.saga.events`, `snodra.saga.dispatch.pending`, `snodra.saga.command.failures`), their deadlines
(`snodra.deadlines.fired`, `.due`) and the idempotent handlers' calls (`snodra.external.calls`). A Prometheus export
turns the dots into underscores, adds the unit (`s` becomes `_seconds`) and `_total` to a counter. The gauges are
sampled from what the app last counted or reported, so an export never waits for a store or a subscription.

A request a handler serves gets a server span named after the message type, a child of the request's valid
`traceparent` (with its `tracestate`); the requests the handler sends with the context it was given carry the span's
trace context. The instruments, their kinds and labels are listed on the
[API page](https://snodra.damoreira.com/docs/messaging/go/api/#telemetry), and in `go doc -all` for the package.

## Documentation

<https://snodra.damoreira.com/docs/messaging/go/api/#telemetry>; the dashboards and alerts:
<https://snodra.damoreira.com/docs/operations/monitoring/>; the library's pages:
<https://snodra.damoreira.com/docs/messaging/go/>.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

The tests need no Docker; they read what the module records through the OpenTelemetry SDK's in-memory reader and
span recorder:

```sh
cd observability && go test -race ./...
```

## Releases

Released with every module of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging-go#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging-go/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.
