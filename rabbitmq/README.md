<p align="center">
  <img alt="Snodra Messaging for Go mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging-go/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">github.com/snodra/snodra-messaging-go/rabbitmq</h1>

<p align="center">
  The RabbitMQ Streams event store for the Snodra messaging suite.
</p>

<p align="center">
  <a href="https://pkg.go.dev/github.com/snodra/snodra-messaging-go/rabbitmq"><img alt="Go reference" src="https://pkg.go.dev/badge/github.com/snodra/snodra-messaging-go/rabbitmq.svg"></a>
  <a href="https://snodra.damoreira.com/docs/add-ons/rabbitmq-streams-event-store/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging-go/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

The RabbitMQ Streams event store add-on: the core's `snodra.EventStore` on RabbitMQ 3.13 or later with the stream
plugin. Publishers append a service's events to a super stream and every processor reads them as a single active
consumer of its own name, on the layout the published
[RabbitMQ Streams wire rules](https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#rabbitmq-streams-wire-rules)
fix.

## Install

```sh
go get github.com/snodra/snodra-messaging-go/rabbitmq@v0.23.1
```

It needs Go 1.26 or later and depends on the core module of the same version and on `rabbitmq-stream-go-client`,
for AMQP 1.0 message encoding. The core never imports a stream client; this module is where it lives.

## Usage

```go
// Open validates the settings and, with SNODRA_RABBITMQ_MANAGEMENT_URL set, asks the
// management API once whether it can declare replay; New does the same without asking.
events, err := rabbitmq.Open(ctx, rabbitmq.FromEnv())
if err != nil {
	return err
}
defer func() { _ = events.Close() }() // after the app shut down
app, err := snodra.New(snodra.ServiceName("orders-service"), snodra.FromEnv(),
	snodra.WithEventStore(events), // the super stream the relay publishes to and the processors read
	snodra.WithStore(store),       // the message store: the outbox and the processed-event markers
)
if err != nil {
	return err
}
return app.Run(ctx)
```

### Settings

`rabbitmq.FromEnv()` reads the `SNODRA_RABBITMQ_*` variables: the hosts (`rabbitmq` by default), port (5552, 5551 with
TLS), virtual host (`/`), user and password (`guest`) or a password file, which wins over the password, TLS (1.2 or
later) and its CA file (TLS needs one), a load balancer in front of the nodes, the management API's URL, login, password
file and CA file, the offset-store bounds and the timings every library shares: `SNODRA_RABBITMQ_CONFIRM_TIMEOUT_MS`
(30 s), `SNODRA_RABBITMQ_REQUEST_TIMEOUT_MS` (10 s), `SNODRA_RABBITMQ_STATUS_REFRESH_MS` (5 s, how often a subscription
reads the end of each active partition its lag is counted against) and `SNODRA_RABBITMQ_MANAGEMENT_TIMEOUT_MS` (5 s),
each also in its unit form (`SNODRA_RABBITMQ_STATUS_REFRESH=5s`), never both. A boolean is `true`/`false`, `on`/`off`,
`yes`/`no` or `1`/`0` in any case, and a blank variable is unset. A value that does not parse makes `New` fail with
`snodra.ErrInvalid`, naming the variable. A printed or logged (`log/slog`) `rabbitmq.Config` hides both passwords.
`New` does not connect: nothing connects before the first call.

### The streams are the infrastructure's

The store never creates or changes a stream. The infrastructure creates a super stream for the events source and, for
the dead-letter mode `event-store`, a plain stream for `<source>.dlt`:

```sh
rabbitmq-streams add_super_stream snodra.events --partitions 6
rabbitmqadmin declare queue --name snodra.events.dlt --type stream --durable true
```

### Guarantees

A source is a super stream (`snodra.events`, partition streams `snodra.events-0` to `-N`); a plain stream (the
dead-letter stream `snodra.events.dlt`) is read and written as one partition. A segment is the partition stream's
suffix after `<source>-` (`3`), `0` for a plain stream, and a position is the offset in decimal.

- An event is one AMQP 1.0 message, published with protocol version 1, no sub-entry batching and no compression:
  exactly one data section (the JSON payload), the event id as the message id, `application/json` as the content
  type, the key as the `x-routing-key` annotation (absent when the event has none), and every header an application
  property.
- The partition is murmur3 x86_32 of the routing key's UTF-8 bytes (the event's key, else its id), seed 104729, taken
  unsigned, modulo the partitions in the broker's order, so one key from any Snodra publisher lands on one partition
  and keeps its order there.
- A subscription is the consumer name `<prefix>.<processor>` (the prefix is the service name by default) on every
  partition, with `single-active-consumer=true` and a random `snodra-member` per instance, so the broker spreads the
  partitions and the management API tells the instances apart.
- The offset stored per partition is the next one to read, stored every 10 000 acknowledgements or 5 s and always on
  deactivation and close; a consumer with none starts at the first offset.
- A dead letter goes to the plain stream `<source>.dlt`.

The store declares `lag` and `native-dead-letter` always, and `replay` only when the management API is configured
(only it lists the instances reading a subscription, which a reset needs); `Open` also leaves `replay` out when the
API's metrics collection is off. It has no event browser and declares no `browse`. It is safe for concurrent use;
`Close` releases the publisher's connections, and each subscription is closed by its caller.

The official Go client cannot set `snodra-member` on its consumers, which the wire rules require, so this module speaks
the stream protocol's low-level commands itself and keeps the official client for AMQP 1.0 encoding (`SPEC-GAPS.md`,
SG-43).

## Documentation

The add-on's settings and guarantees: <https://snodra.damoreira.com/docs/add-ons/rabbitmq-streams-event-store/>; every
Go setting: <https://snodra.damoreira.com/docs/messaging/go/configuration/#rabbitmq-streams-rabbitmqfromenv>; the
library's pages: <https://snodra.damoreira.com/docs/messaging/go/>. Where the public specification leaves a choice,
[SPEC-GAPS.md](https://github.com/snodra/snodra-messaging-go/blob/main/SPEC-GAPS.md) records what this library does.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

The tests start RabbitMQ 4.4 with the stream and management plugins through Testcontainers (pinned by digest) and run
the event-store conformance kit (`snodratest`) against it; without a working Docker they skip and the unit tests still
run:

```sh
cd rabbitmq && go test -race ./...
```

## Releases

Released with every module of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging-go#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging-go/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.
