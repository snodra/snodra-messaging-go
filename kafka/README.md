<p align="center">
  <img alt="Snodra Messaging for Go mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging-go/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">github.com/snodra/snodra-messaging-go/kafka</h1>

<p align="center">
  The Kafka event store for the Snodra messaging suite, and a reader of a partner's Kafka topic.
</p>

<p align="center">
  <a href="https://pkg.go.dev/github.com/snodra/snodra-messaging-go/kafka"><img alt="Go reference" src="https://pkg.go.dev/badge/github.com/snodra/snodra-messaging-go/kafka.svg"></a>
  <a href="https://snodra.damoreira.com/docs/add-ons/kafka-event-store/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging-go/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

The Kafka event store add-on: the core's `snodra.EventStore` on Apache Kafka, on the layout the published
[Kafka wire rules](https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#kafka-wire-rules) fix, so a
record any official Snodra library writes is read here and the other way round. It also reads a partner's own topic
into the service's events (`NewExternalSource`).

## Install

```sh
go get github.com/snodra/snodra-messaging-go/kafka@v0.25.2
```

It needs Go 1.26 or later and depends on the core module of the same version and on franz-go. The core never imports a
Kafka client; this module is where it lives.

## Usage

```go
events, err := kafka.New(kafka.FromEnv()) // SNODRA_KAFKA_*; nothing connects before the first call
if err != nil {
	return err
}
defer func() { _ = events.Close() }() // after the app shut down
app, err := snodra.New(snodra.ServiceName("orders-service"), snodra.FromEnv(),
	snodra.WithEventStore(events), // where the relay publishes and the processors read
	snodra.WithStore(store),       // the message store: the outbox and the processed-event markers
)
if err != nil {
	return err
}
return app.Run(ctx)
```

### Settings

`kafka.FromEnv()` reads the shared Kafka variables, the same in every Snodra library
([configuration](https://snodra.damoreira.com/docs/library-authors/configuration/#kafka-add-on)):

| Variable | `kafka.Config` field | Default |
|---|---|---|
| `SNODRA_KAFKA_BOOTSTRAP_SERVERS` | `BootstrapServers` | `broker:19092` |
| `SNODRA_KAFKA_SECURITY_PROTOCOL` | `SecurityProtocol` | none (franz-go's: plaintext) |
| `SNODRA_KAFKA_SASL_MECHANISM`, `_USERNAME`, `_PASSWORD`, `_PASSWORD_FILE` | `SASLMechanism`, `SASLUsername`, `SASLPassword`, `SASLPasswordFile` | none |
| `SNODRA_KAFKA_TLS_CA_FILE`, `_CLIENT_CERT_FILE`, `_CLIENT_KEY_FILE` | `TLSCAFile`, `TLSClientCertFile`, `TLSClientKeyFile` | none |
| `SNODRA_KAFKA_ADMIN_TIMEOUT_MS` (or `SNODRA_KAFKA_ADMIN_TIMEOUT=10s`) | `AdminTimeout` | 10 s |
| `SNODRA_KAFKA_STATUS_REFRESH_MS` (or `SNODRA_KAFKA_STATUS_REFRESH=1s`) | `StatusRefresh` | 1 s |
| `SNODRA_KAFKA_MAX_POLL_RECORDS` | `MaxPollRecords` | 100 |

The security fields map onto franz-go: the protocol and the TLS files onto `kgo.DialTLSConfig`, the SASL fields onto
`kgo.SASL` with franz-go's `PLAIN` or SCRAM mechanism; the password file wins over the password. A user needs its
password and the mechanism, a client certificate its key, and a protocol the other fields contradict is refused.
`Options` is the pass-through, extra franz-go options for every client (a logger, a client id, timeouts). A subset
field and the option for the same client setting (`kgo.DialTLSConfig`, `kgo.DialTLS` or `kgo.Dialer` for the protocol
and the TLS files, `kgo.SASL` for the SASL fields), both set, fail `New` naming both. The old
`SNODRA_KAFKA_BOOTSTRAP` is refused naming its replacement. The store sets the group, the topic, the reset offset, the
group protocol, the partitioner and the commit behavior itself. `New` does not connect: the producer, the admin client
and every subscription connect on their first call. What `FromEnv` could not read, an empty bootstrap list, a
`MaxPollRecords` below 1, a `StatusRefresh` or `AdminTimeout` that is not positive, or an option franz-go refuses
fails `New` with `snodra.ErrInvalid`.

### Guarantees

A source is a topic, a segment one of its partitions (the partition number in decimal) and a position an offset (in
decimal); a subscription's name is its consumer group, `<prefix>.<processor>` (the prefix is the service name by
default).

- One record per event: the value is the event's JSON payload, the key the event's key (an empty key is a key; an
  event without one has no record key), and every header a record header.
- A keyed record goes to the partition the Java client's default partitioner picks: murmur2 of the key's bytes (seed
  `0x9747b28c`), masked positive, modulo the partitions. One key lands on one partition whatever the publishing library
  is, and its events keep their order there.
- A processor reads in the consumer group `<prefix>.<processor>`, on the classic group protocol with the `range`
  assignor, so the members of every official library meet in one group.
- The committed offset is the next one to read (acknowledging offset N stores N+1); a new group starts at the earliest
  offset.
- The producer compresses no record batch by default; a `kgo.ProducerBatchCompression` option in `Config.Options`
  chooses another codec, which every consumer of the topic must then decode.
- A dead letter goes to `<source>.dlt`.

The store declares `replay`, `lag` and `native-dead-letter`. It has no event browser and declares no `browse`. It never
creates or changes topics: the infrastructure does. It is safe for concurrent use; `Close` releases the producer and
the admin client, and each subscription is closed by its caller.

### A partner's topic

`kafka.NewExternalSource(name, service, cfg)` reads a partner's own topic, in a consumer group of its own
(`<service>.external.<name>`), from the earliest offset or, with `StartAt: kafka.StartLatest`, from what is produced
after the group joined. It is passed to `snodra.New` with `snodra.ExternalSource` under the same name, whatever the
service's own event store is:

```go
const service = "orders-service" // the app's own name: the source's group is built from it
printer, err := kafka.NewExternalSource("printer", service, kafka.ExternalSourceConfig{
	Topic: "printer.events", // group "orders-service.external.printer", SNODRA_KAFKA_BOOTSTRAP_SERVERS's cluster
	// StartAt: kafka.StartLatest, // a new group skips what the topic already holds
})
if err != nil {
	log.Fatal(err)
}
defer func() { _ = printer.Close() }() // after the app shut down
app, err := snodra.New(snodra.FromEnv(), snodra.ServiceName(service), snodra.WithStore(snodra.NewMemoryMessageStore()),
	snodra.ExternalSource("printer", printer, func(r snodra.ExternalRecord) (*snodra.TranslatedEvent, error) {
		var n PrinterNotification
		if err := json.Unmarshal(r.Payload, &n); err != nil {
			return nil, fmt.Errorf("%w: %w", snodra.ErrInvalid, err) // unreadable: skipped at once
		}
		if n.Status != "printed" {
			return nil, nil // ignored, acknowledged
		}
		return &snodra.TranslatedEvent{Event: PostcardPrinted{JobID: n.JobID}, DedupeKey: n.DeliveryID}, nil
	}))
```

Each record is translated and dispatched locally to the service's event handlers and sagas, never republished, once
per dedupe key (`<name>:<partition>:<offset>` by default), and its offset is committed after the dispatch. A record
that keeps failing is retried, then logged and skipped: never a dead letter, never a stopped source.
`kgo.AllowAutoTopicCreation` is refused: a source never creates the partner's topic.

## Documentation

The add-on's settings and guarantees: <https://snodra.damoreira.com/docs/add-ons/kafka-event-store/>; every Go
setting: <https://snodra.damoreira.com/docs/messaging/go/configuration/#kafka-kafkafromenv>; partner topics:
<https://snodra.damoreira.com/docs/messaging/go/api/#partner-topics>; the library's pages:
<https://snodra.damoreira.com/docs/messaging/go/>.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

The tests start Apache Kafka through Testcontainers (pinned by digest) and run the event-store conformance kit
(`snodratest`) against it; without a working Docker they skip and the unit tests still run:

```sh
cd kafka && go test -race ./...
```

`SNODRA_KAFKA_TEST_FLAVOUR=redpanda` runs them against Redpanda instead (`apache`, the default, is Apache Kafka), and
`SNODRA_KAFKA_TEST_IMAGE` replaces the flavour's pinned image. The `kafka-compat` workflow runs them against both on
every push to `main` and weekly; the results: <https://snodra.damoreira.com/docs/add-ons/kafka-compatible-brokers/>.

## Releases

Released with every module of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging-go#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging-go/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.
