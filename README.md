<p align="center">
  <img alt="Snodra Messaging for Go mascot" src="docs/assets/brand/svg/snodra-messaging.svg" width="160">
</p>

<h1 align="center">Snodra Messaging (Go)</h1>

<p align="center">
  Commands, queries, streams, scatter-gathers and subscriptions — events through an outbox, processors with
  control, sagas and idempotent external calls — for Go services, routed by Snodra Server.
</p>

<p align="center">
  <a href="https://github.com/snodra/snodra-messaging-go/actions/workflows/ci.yml"><img alt="ci" src="https://github.com/snodra/snodra-messaging-go/actions/workflows/ci.yml/badge.svg"></a>
  <a href="https://pkg.go.dev/github.com/snodra/snodra-messaging-go"><img alt="Go reference" src="https://pkg.go.dev/badge/github.com/snodra/snodra-messaging-go.svg"></a>
  <a href="https://github.com/snodra/snodra-messaging-go/releases"><img alt="release" src="https://img.shields.io/github/v/release/snodra/snodra-messaging-go"></a>
  <img alt="Go" src="https://img.shields.io/badge/Go-1.26+-00ADD8?logo=go&logoColor=white">
  <a href="https://snodra.damoreira.com/docs/messaging/go/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

One package, `snodra`, that gives a Go service what it needs to send and serve requests in a Snodra system, with the
same wire protocol as services written with any Snodra library: you write functions, the library keeps the hub
streams, permits, retries and timeouts.

- **Commands and queries** through Snodra Server, with deadlines, retries and routing keys. A command or a query that
  is not shared, of a type the service handles itself, is answered in-process by its own handler, without the hub;
  `snodra.AlwaysRouteThroughHub(true)` sends it through the hub like any other request.
- **A service without a hub**: `snodra.HubEnabled(false)` (`SNODRA_SERVER_ENABLED=false`) opens no stream; the service's
  own commands and queries, shared ones too, are answered in-process, a command or point query of a type none of its
  handlers takes fails at once with `NO_HANDLER` (never retried), a `ScatterGather`, `ScatterGatherStream`, `Stream` or `Subscribe` fails at once as
  never sent (no hub can take it, never retried), its events, processors and sagas run on its stores, and the saga
  relay gives up at once a command that none of its handlers takes, with the reason `NO_HANDLER`.
  `snodra.New` refuses it together with `snodra.AlwaysRouteThroughHub(true)`
  (`SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB=true`).
- **Every query mode**: point, scatter-gather, streaming and subscription; streams and updates are `iter.Seq2`.
  Commands go on `app.Commands()` and queries on `app.Queries()` (`snodra.Send[R](ctx, app.Queries(), q)`),
  events on `app.Events()`, with the names every official library uses.
- **Message contracts**: an optional `MessageVersion()` (default 1) names the version of a message type, and the
  library generates the JSON Schema of every handled request, reply, stream item, subscription type and consumed event
  from the Go types with `reflect` alone (`JSONSchema()` and `ResponseJSONSchema()` replace a generated document).
  `Register` declares one contract per handled type and one per consumed event type (`App.Contracts` reads them,
  before or after `Start`), so the hub's schema catalogue lists them, and a changed schema at the same version is refused by the hub with `FAILED_PRECONDITION`
  (`App.Rejection`). Every request carries `snodra-schema-version` and `snodra-response-schema-version`, in every mode,
  in-process answers and the saga relay included, and the hub routes it only to an instance serving exactly that
  contract. Every published event carries `snodra-schema-version`, and a consumer skips and acknowledges a record of
  another version of a type it handles.
- **Events** through an outbox: `Publish` appends the event in the transaction the context carries, and a relay in
  every instance publishes it to the event store, at least once. `Key` is the order key.
- **Event handlers** with processed-event markers: `EventHandler` runs in the `default` processor or in a named one
  (`ProcessingGroup`), each with one subscription and `processor:<processor>:<eventId>` markers, so a redelivery is
  skipped and one processor's failure does not hold another's.
- **Processors, status and control**: every started processor reports its state, segments, counters and dead-letter
  count to the hub. The dashboard pauses and resumes it persistently, and so can the service's own code
  (`App.ProcessorControl().Pause`, `.Resume`); a leased reset stops its subscription, runs the
  `ResetHandler` handlers when anything replays, deletes the replayed range's markers, and replays from earliest, latest,
  timestamp or explicit positions. `DisallowReplay()` keeps a handler out of a replay, and all control runs off the hub
  read loop.
- **Sagas**: `HandleSaga` runs in the `default` processor after the event handlers (stage 2), with associations, an
  optimistic state version, parked failures (listed, re-applied once or discarded with `App.SagaFailures`), deadlines
  and the local `SagaCommandFailed` notice. A saga records what
  it sends; a relay dispatches each saga's commands and events after its transaction committed, in order under a
  lease. A command is sent by its wire type with `idempotency-key`/`saga-id`, the handled event's correlation and
  trace, and no caller identity; transient failures are retried by the relay, permanent ones come back as the notice.
  A deadline scheduler claims each due deadline with a lease, runs its handler and marks it fired in one transaction.
- **Idempotent external calls**: `IdempotentCommandHandler` and `IdempotentEventHandler` record each call in
  `external_calls` under its key, the `idempotency-key` header or a key derived from the message (`IdempotencyKey`
  for a command, the key function of an event handler): the first insert wins, a repeat after success returns the
  first reply without running the body, a permanent failure is replayed, a body cancelled with its context leaves
  the call in progress until its lease runs out, and a lapsed call is given up as unknown (or taken over with
  `ExternalIdempotent()` / `ExternalIdempotentEvent()`). `Retryable` and
  `UnknownOutcome` write the two reserved `Error.details` markers, which `IsRetryable` and `IsUnknownOutcome` read
  locally and from a hub; the saga relay owns the backoff.
- **Events from outside**: `VerifyWebhook` checks a partner's webhook request, by the shared secret in
  `X-Snodra-Webhook-Secret` or the HMAC-SHA256 of the raw body in `X-Snodra-Signature`, with the current or the
  previous secret and in constant time. `AcceptExternal` applies the decoded event to the service's event handlers and
  sagas, synchronously and once per `<source>:<dedupeKey>` (an `ingress:` marker recorded after success), and never
  publishes it.
- **Partner topics**: `ExternalSource(name, provider, translate)` reads a partner's own topic into the service's events,
  with the Kafka module's `kafka.NewExternalSource` (its own consumer group, `<service>.external.<name>`, from the
  earliest offset or, with `StartLatest`, the latest). Each record is translated and dispatched locally to the event
  handlers and sagas, never republished, once per `<name>:<dedupeKey>` or `<name>:<partition>:<offset>`, and its offset
  is committed after the dispatch. A record that keeps failing is retried, then logged and skipped: never a dead letter,
  never a stopped source.
- **Dead letters**: a record that exhausts its attempts is parked according to `DeadLetterMode`
  (`SNODRA_EVENTS_DEAD_LETTER_MODE`): `collection` keeps it in the message store's dead letters for
  `DeadLetterRetention` (`SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS`, 30 days), with list, retry,
  retry-all and discard driven from the dashboard or from the service's own code (`App.DeadLetters`: `List`, `Get`,
  `Count`, `Retry`, `RetryAll`, `Discard`, the same code); `event-store` publishes it to the `<source>.dlt` source with the
  six `snodra-dlt-*` headers, when the store declares `native-dead-letter`; `log` logs it and moves on.
- **Add-ons**: Kafka and RabbitMQ Streams for the event store; MongoDB and SQL (PostgreSQL, MySQL) for the outbox, the
  markers, the dead letters, the processor control, the external calls and the saga records; in-memory stores for
  tests. Each add-on is a module of its own, and `snodratest` is the add-on kit.
- **Testing**: `snodratest.NewSagaFixture` drives one saga with events and time on the library's own saga runtime,
  in memory (`GivenEvents`, `WhenEvent`, `WhenCommandFailed`, `WhenTimeElapses`, then `ExpectDispatchedCommands`,
  `ExpectPublishedEvents`, `ExpectScheduledDeadline`, `ExpectSagaEnded` and the rest), failing the test with what it
  expected and what it found; `snodratest.NewInMemory` runs the service's app on the in-memory stores without a hub,
  publishes events to it and reads back what it published, its dead letters and its processed markers;
  `snodratest.NewHub` is an in-process hub on a loopback port that routes commands and queries (point,
  scatter-gather, streaming, subscription) between the services connected to it, with `Registered`, `Control`
  (a processor control request to one instance) and `Notify` (a hub notice), so services are tested against each other without a container.
- **Settings**: every setting is an option and a `SNODRA_*` variable that `FromEnv` reads, with the shared defaults:
  the hub connection, the events (`SubscriptionPrefix`, the outbox relay, the consumer, the dead letters), the sagas
  (`SagasEnabled`, `SagasMaxAttempts`, `SagasRelay`), the deadlines (`Deadlines`) and the idempotent calls
  (`ExternalCallsLease`). Each add-on's `FromEnv` reads its connection and, for the message stores, the retentions;
  the RabbitMQ Streams one also a password file, a load balancer and the CA files (TLS needs one).
- **The hub connection**: registration, heartbeats, reconnects, flow control, several hubs and an ordered shutdown;
  the hubs' notices about a deprecated or incompatible contract are logged, counted and passed to `OnNotice`.
  `App.Ready` waits until every hub acknowledged the registration and fails at once with a
  `RegistrationRejectedError` when one refuses it; `App.HandlersInFlight` and `App.AwaitHandlersIdle` tell the
  requests being served.
- **Credentials and identity**: a token (static, or a file read again), an OAuth2 JWT (renewed) or a client
  certificate (rolled over to a renewed pair), with `App.AuthStatus` for a health check (the kind, the token's expiry,
  the last fetch error, the fetches, refreshes and certificate rotations; never a secret); the caller's token verified
  against the issuer's keys, and guards on handlers, among them `RequireMessage`, which reads the decoded message.
- **Telemetry** behind an interface, with an OpenTelemetry implementation in the separate `observability` module:
  the hub client's metrics, the outbox (`snodra.outbox.published`, `.pending`, `.oldest.age`), the consumed events
  and their handling time (`snodra.events.consumed`, `snodra.event.handler.duration`), the event processors
  (`snodra.processor.state`, `snodra.processor.lag`), the dead letters (`snodra.dead.letters`), the sagas
  (`snodra.sagas.started`, `.ended`, `.active`, `snodra.saga.events`, `snodra.saga.dispatch.pending`,
  `snodra.saga.command.failures`), their deadlines (`snodra.deadlines.fired`, `.due`) and the idempotent handlers'
  calls (`snodra.external.calls`), the hubs' notices (`snodra.hub.client.notices`); a handled request's server span, whose trace context the requests and events it
  sends carry.
- **Checked by tests anyone can run**: the 39 checks of the conformance runner, the event-store and message-store
  kits on every add-on, and an interop run in which one saga continues across services on shared stores.

## Install

```sh
go get github.com/snodra/snodra-messaging-go@v0.25.1
go get github.com/snodra/snodra-messaging-go/observability@v0.25.1   # optional: OpenTelemetry

# One event store and one message store, when the service publishes or handles events:
go get github.com/snodra/snodra-messaging-go/kafka@v0.25.1           # Kafka event store, and partner topics
go get github.com/snodra/snodra-messaging-go/rabbitmq@v0.25.1        # RabbitMQ Streams event store
go get github.com/snodra/snodra-messaging-go/mongo@v0.25.1           # MongoDB message store
go get github.com/snodra/snodra-messaging-go/sql@v0.25.1             # SQL message store (PostgreSQL, MySQL)
```

The modules are on the Go module proxy and need Go 1.26 or later; the core depends only on gRPC and protobuf. The
modules of a release share its version. Each add-on depends on the core and on its own store client, never the reverse.

## Add-ons

| Add-on | Module | Holds |
|---|---|---|
| Kafka event store | [`github.com/snodra/snodra-messaging-go/kafka`](kafka/) | Events, in ordered partitions; it also reads a partner's topic (`NewExternalSource`) |
| RabbitMQ Streams event store | [`github.com/snodra/snodra-messaging-go/rabbitmq`](rabbitmq/) | Events, in partitioned streams |
| MongoDB message store | [`github.com/snodra/snodra-messaging-go/mongo`](mongo/) | Outbox, markers, dead letters, processor control, external calls and saga records, in the shared collections |
| SQL message store | [`github.com/snodra/snodra-messaging-go/sql`](sql/) | Outbox, markers, dead letters, processor control, external calls and saga records, in the shared V1 tables |
| OpenTelemetry | [`github.com/snodra/snodra-messaging-go/observability`](observability/) | Metrics and traces with the standard Snodra instrument names |

A service needs one event store and one message store, each passed to `snodra.New` with `WithEventStore` and
`WithStore`. The event stores follow the shared wire layouts and declare their capabilities; the message stores follow
the shared SQL V1 and MongoDB layouts. The Go event-store add-ons have no event browser, so they declare no `browse`.
The settings and guarantees are on <https://snodra.damoreira.com/docs/add-ons/>.

## A message type

```go
// A message is a Go type with a MessageType method: the wire name, declared once, on the type.
type PlaceOrder struct {
	OrderID string `json:"orderId"` // "orderId" on the wire
	Cents   int64  `json:"cents"`
}

func (PlaceOrder) MessageType() string { return "orders.PlaceOrder" }
```

A message is a Go type with a `MessageType() string` method; its payload is JSON by default (`snodra.JSON`, which coerces
nothing, by the library authors' [case table](https://snodra.damoreira.com/docs/library-authors/messages/#decoding-a-field);
see `snodra.Codec`). An
optional `MessageVersion() uint32` names the version of its contract (1 by default), and the library generates its
JSON Schema from the Go type; `JSONSchema()` and `ResponseJSONSchema()` replace a generated document with a checked-in
one, and a type it cannot describe fails the registration, and so `Start`, before any connection opens. A result type,
such as `Receipt`, needs no `MessageType` of its own.

## A handler

```go
app, err := snodra.New(snodra.ServiceName("orders-service"), snodra.FromEnv())
if err != nil {
	return err
}
err = snodra.CommandHandler(app, func(ctx context.Context, cmd PlaceOrder) (Receipt, error) {
	return Receipt{OrderID: cmd.OrderID, Total: cmd.Cents}, nil
})
if err != nil {
	return err
}
return app.Run(ctx) // connects to every hub, serves until ctx ends, then shuts down in order
```

A guard may read the message: only the customer who owns an order may cancel it (the caller's token is checked
against `snodra.JWKS` first):

```go
err = snodra.CommandHandler(app, cancelOrder, snodra.RequireMessage(func(c snodra.Caller, cmd CancelOrder) bool {
	return cmd.CustomerID == c.Subject
}))
```

Settings are options, and `snodra.FromEnv()` reads the `SNODRA_*` variables; options given after it win:

```go
app, err := snodra.New(
	snodra.ServiceName("orders-service"),
	snodra.FromEnv(),                       // the SNODRA_* variables
	snodra.SubscriptionPrefix("orders-v2"), // options after FromEnv win
	snodra.SagasRelay(snodra.SagasRelayConfig{SendTimeout: 30 * time.Second}),
	snodra.ExternalCallsLease(10*time.Minute),
)
```

## An event

An event is a message type too. Build the service with one event store and one message store, publish inside the
transaction that holds the service's own writes, and handle it in the processor that owns the subscription:

```go
app, err := snodra.New(snodra.ServiceName("orders-service"), snodra.FromEnv(),
	snodra.WithStore(store),       // the message store: the outbox and the processed-event markers
	snodra.WithEventStore(events), // the event store: where the relay publishes and the processors read
)
if err != nil {
	return err
}
err = snodra.CommandHandler(app, func(ctx context.Context, cmd PlaceOrder) (Receipt, error) {
	// One transaction: the service's own writes and the outbox entry commit together.
	txctx, tx, err := store.Begin(ctx)
	if err != nil {
		return Receipt{}, err
	}
	defer func() { _ = tx.Rollback(txctx) }() // a no-op after the commit
	err = snodra.Publish(txctx, app.Events(), OrderPlaced{OrderID: cmd.OrderID, Total: cmd.Cents}, snodra.Key(cmd.OrderID))
	if err != nil {
		return Receipt{}, err
	}
	if err := tx.Commit(txctx); err != nil {
		return Receipt{}, err
	}
	return Receipt{OrderID: cmd.OrderID, Total: cmd.Cents}, nil
})
if err != nil {
	return err
}
// In this service or any other: the handler's writes and its processed-event marker commit together.
err = snodra.EventHandler(app, func(ctx context.Context, e OrderPlaced) error {
	return projectOrder(ctx, e)
}, snodra.ProcessingGroup("orders"))
if err != nil {
	return err
}
return app.Run(ctx)
```

The relay in every instance publishes what the outbox holds, at least once; a redelivered event finds its
`processor:orders:<eventId>` marker and is skipped. `snodra.Key` is the order key: events with one key reach a
processor in publish order. A handler without `ProcessingGroup` runs in the `default` processor.

The service's own code works the dead letters and the pause as the hub's dashboard does: in mode `collection`,
`app.DeadLetters().Retry(ctx, id)` returns a `RetryResult` whose outcome is `RetryRetried`, `RetryFailed`,
`RetryBlocked` (behind its key's head) and so on, and `app.ProcessorControl().Pause(ctx, "orders")` pauses the processor on
every instance. It also works the parked saga events, which the dashboard does not: `app.SagaFailures().Retry(ctx, id)`
applies a parked saga event once.

## Hub notices

A hub with the `snodra-catalog` add-on tells an instance when a contract it sends, serves or consumes is deprecated or
breaks its type's compatibility policy (`ServerMessage.notice`). The library logs each one at WARN, once per (kind, type,
payload version, response version, event) per stream session, naming the hub, the contract and the hub's message; counts it
with `Instrumentation.NoticeReceived`, which the `observability` module exports as `snodra.hub.client.notices{kind,type}`
(`kind` = `deprecated`, `incompatible`, or `unknown` for a kind a later hub added); and hands it to every `OnNotice`
callback:

```go
app, err := snodra.New(
	snodra.ServiceName("orders-service"),
	snodra.FromEnv(),
	snodra.OnNotice(func(n snodra.Notice) {
		if n.Kind == snodra.NoticeDeprecated {
			fmt.Printf("%s v%d is deprecated: %s\n", n.Type, n.PayloadVersion, n.Message)
			if !n.RetireAt.IsZero() { // the zero time: no retirement date
				fmt.Printf("it retires at %s\n", n.RetireAt.Format(time.RFC3339))
			}
		}
	}),
)
```

Callbacks run one notice at a time on a goroutine of their own, never on the stream's read loop; one that panics is
logged with its stack and the stream goes on. `App.Shutdown` waits at most 1 s for the notices still queued, then drops
them. A notice never stops the instance: it keeps working. `snodratest.Hub.Notify` sends one in a test.

For an `Instrumentation` of your own: the interface gained `NoticeReceived(kind, typ string)` in v0.25.0. An
implementation that embeds `snodra.NopInstrumentation` (as the interface's documentation asks) keeps compiling and
counts nothing until it implements the method; one that does not embed it must add the method.

## Documentation

The hub must be Snodra Server 0.8 or later: the library speaks the `hub.proto` of 0.10.0 (CI tests against 0.10.0),
whose additions since 0.8 an older hub never sends, and a 0.7 hub
reports a dead-letter retry the library answers `Skipped` as a failure. The hub's schema catalogue is on by default and
refuses a `Register` without contracts (this library declares them). Go generates its own schemas and the generators
of the libraries differ, so a service in another language that serves the same type must declare the same
checked-in schema as this one
([Services in different languages](https://snodra.damoreira.com/docs/library-authors/contracts/#services-in-different-languages)).

- [Quick start](https://snodra.damoreira.com/docs/messaging/go/quickstart/),
  [configuration](https://snodra.damoreira.com/docs/messaging/go/configuration/) (every `SNODRA_*` variable, the core's
  and the add-ons'), [API](https://snodra.damoreira.com/docs/messaging/go/api/) (events, the outbox, the relay and
  processors: [Go API, Events](https://snodra.damoreira.com/docs/messaging/go/api/#events)) and
  [testing](https://snodra.damoreira.com/docs/messaging/go/testing/) (the saga fixture, the in-memory service, the
  add-on kits and the conformance runner): **<https://snodra.damoreira.com/docs/messaging/go/>**, and `go doc -all`
  for the package.
- The add-ons: [Add-ons](https://snodra.damoreira.com/docs/add-ons/), and each module's README.
- A complete service: [`examples/quickstart`](examples/quickstart/main.go).
- The library speaks the Snodra protocol (`snodra.hub.v1`) and follows the
  [library specification](https://snodra.damoreira.com/docs/library-authors/).
- The other languages: <https://snodra.damoreira.com/>.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

## Releases

Versions are cut by CI from the commit types. Never push a tag. When the checks pass on a push to
`main`, the subjects since the last `v*` tag decide. Any `feat` is the next minor. Otherwise any `fix`
or `perf` is the next patch. Anything else (`docs`, `test`, `chore`, `ci`, `refactor`, `build`,
`style`) releases nothing.

The six modules share one version, and each has its own tag: `vX.Y.Z` for
`github.com/snodra/snodra-messaging-go` and `observability/vX.Y.Z`, `kafka/vX.Y.Z`, `rabbitmq/vX.Y.Z`, `mongo/vX.Y.Z`
and `sql/vX.Y.Z` for the add-on modules under it. CI commits `release: X.Y.Z` (`Version` in `version.go`, the
requirement of each add-on's `go.mod` on the root module with its hashes in `go.sum`, the `go.work` replacement, and
the `go get` lines of this README and of the five module READMEs, which name `@vX.Y.Z`) and tags that commit six
times. Before anything is pushed, every module is built and tested as a consumer gets them, from the new tags. A last job, which builds nothing, pushes the commit and all six tags together or not at all. The
release workflow then has the Go proxy fetch every version and creates the GitHub release. Pull
before you push: `main` then carries that commit.

- Below 1.0.0, any `type!:` subject and any line starting `BREAKING CHANGE:` in a message count as a
  minor, never a major. 1.0.0 is declared by hand.
- A revert (`Revert "feat: ..."`, `revert:`) is not a release reason. The reverted change stays in the
  last published version until the next `feat`, `fix` or `perf`.
- Only tags shaped `vN.N.N` count. The highest one reachable from `main` is the last release.
- The Go proxy keeps a version forever: a tag is never moved or deleted. A wrong release is fixed by the next one.
- `scripts/next-version.sh` holds the rule. `for t in scripts/*.test.sh; do sh "$t"; done` tests it.

If a release fails after the push (the tags exist, the GitHub release does not), use **Re-run failed jobs**
on that run: every step is safe to repeat. Or run the `release` workflow by hand with the existing `vX.Y.Z`
tag. **Re-run all jobs** on a run that released does nothing, because `main` has moved to its release
commit. If it fails before the push, nothing was pushed: fix the cause and re-run the failed jobs (while `main`
has not moved), or push the fix, whose run releases.

## License

[Apache-2.0](LICENSE) © 2026 Guilherme D'Amoreira.
