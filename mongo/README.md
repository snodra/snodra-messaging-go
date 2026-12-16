<p align="center">
  <img alt="Snodra Messaging for Go mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging-go/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">github.com/snodra/snodra-messaging-go/mongo</h1>

<p align="center">
  The MongoDB message store for the Snodra messaging suite.
</p>

<p align="center">
  <a href="https://pkg.go.dev/github.com/snodra/snodra-messaging-go/mongo"><img alt="Go reference" src="https://pkg.go.dev/badge/github.com/snodra/snodra-messaging-go/mongo.svg"></a>
  <a href="https://snodra.damoreira.com/docs/add-ons/mongodb-message-store/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging-go/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

The MongoDB message-store add-on: the core's `snodra.MessageStore` over the service's own MongoDB database. It keeps
the outbox, the processed-event markers and the rest of the message-store ports in the collections and with the
document fields every Snodra library writes, as specified by the published
[MongoDB layout](https://snodra.damoreira.com/docs/library-authors/mongodb-layout/), so data written by another
Snodra library stays readable without a migration.

## Install

```sh
go get github.com/snodra/snodra-messaging-go/mongo@v0.22.1
```

It needs Go 1.26 or later and depends on the core module of the same version and on the official MongoDB Go driver
(v2). The core never imports a database client; this module is where it lives.

## Usage

```go
// SNODRA_STORE_MONGO_URI and SNODRA_STORE_MONGO_DATABASE; nothing connects before the first call.
store, err := mongo.New(mongo.FromEnv())
if err != nil {
	return err
}
defer func() { _ = store.Close(context.Background()) }() // after the app shut down
app, err := snodra.New(snodra.ServiceName("orders-service"), snodra.FromEnv(),
	snodra.WithStore(store),       // the outbox, the markers and every other message-store port
	snodra.WithEventStore(events), // where the relay publishes and the processors read
)
if err != nil {
	return err
}
return app.Run(ctx) // Start creates the indexes, or checks them with SNODRA_STORE_INIT_SCHEMA=false
```

### Settings

`mongo.FromEnv()` reads `SNODRA_STORE_MONGO_URI` (required), `SNODRA_STORE_MONGO_DATABASE` (optional when the URI names a
database; set, it wins) and the retentions,
each positive: `SNODRA_OUTBOX_RETENTION_MS` (7 days), `SNODRA_IDEMPOTENCY_RETENTION_MS` (30 days),
`SNODRA_EXTERNAL_CALLS_RETENTION_MS` (30 days), `SNODRA_SAGAS_ENDED_RETENTION_MS` (30 days),
`SNODRA_SAGAS_DISPATCH_RETENTION_MS` (7 days), `SNODRA_SAGAS_FAILED_RETENTION_MS` (30 days) and
`SNODRA_DEADLINES_RETENTION_MS` (7 days), into `mongo.Config`'s `OutboxRetention`, `IdempotencyRetention`,
`ExternalCallsRetention`, `SagasEndedRetention`, `SagasDispatchRetention`, `SagasFailedRetention` and
`DeadlinesRetention`. Each also takes its unit form (`SNODRA_OUTBOX_RETENTION=7d`), never both. An unset or blank
variable keeps the default; a value that does not parse makes `New` fail with `snodra.ErrInvalid`, naming the variable. A printed
or logged `mongo.Config` shows of its connection string only the scheme. A service that already owns a
`*mongo.Client` passes it to `mongo.NewWithClient` instead; `Close` then leaves that client open.

### The transaction is the service's

The store's transactions are MongoDB multi-document transactions on a client session, which MongoDB runs only on a
replica set (a single-node one is enough). `store.Begin` starts one and returns a context that carries it: an outbox
append or a processed-event marker recorded with that context commits or rolls back with the service's own writes,
and the driver joins a write made with the same context to the session.

```go
err := snodra.CommandHandler(app, func(ctx context.Context, cmd PlaceOrder) (snodra.Empty, error) {
	// txctx carries the session: the service's document and the outbox entry commit together.
	txctx, tx, err := store.Begin(ctx)
	if err != nil {
		return snodra.Empty{}, err
	}
	defer func() { _ = tx.Rollback(txctx) }() // a no-op after the commit
	if _, err := store.Database().Collection("orders").InsertOne(txctx, cmd); err != nil {
		return snodra.Empty{}, err
	}
	err = snodra.Publish(txctx, app.Events(), OrderPlaced{OrderID: cmd.OrderID, Total: cmd.Cents}, snodra.Key(cmd.OrderID))
	if err != nil {
		return snodra.Empty{}, err
	}
	return snodra.Empty{}, tx.Commit(txctx)
})
```

A service that already runs a MongoDB transaction binds its session with `store.WithSession`; `store.Session` returns
the session a handler received. A write outside any transaction is a single-document write that commits on its own.
The store is safe for concurrent use, but a transaction's context is not: MongoDB sessions are not safe for concurrent
use, so one transaction's writes run one at a time.

### The layout

The store keeps the shared collections (`outbox`, `processed_events`, `dead_letters`, `processor_control`,
`external_calls`, `sagas`, `saga_dispatch`, `saga_dispatch_leases`, `deadlines`, `saga_failures`) and implements every
port: the outbox, the processed-event markers (with a reset's marker deletion), the dead letters, the processor
control, the external calls, the sagas and their dispatch, deadlines and failures.

`App.Start` hands the store the application's clock, then calls `InitSchema`, which creates every index and TTL index
idempotently (and so the collections a transaction writes to), or, with `SNODRA_STORE_INIT_SCHEMA=false`,
`CheckSchema`, which only checks them. Give every instance sharing a database the same retentions. Times the store
stamps itself (a claim's lease, an entry's sending and its failure) come from the application's clock, never the
database's. MongoDB has no notification the store listens on: the outbox relay polls.

## Documentation

The add-on's settings and guarantees: <https://snodra.damoreira.com/docs/add-ons/mongodb-message-store/>; every Go
setting: <https://snodra.damoreira.com/docs/messaging/go/configuration/#mongodb-mongofromenv>; the message-store
contract: <https://snodra.damoreira.com/docs/library-authors/message-store-add-ons/>; the library's pages:
<https://snodra.damoreira.com/docs/messaging/go/>. Where the public specification leaves a choice,
[SPEC-GAPS.md](https://github.com/snodra/snodra-messaging-go/blob/main/SPEC-GAPS.md) records what this library does.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

The tests start a single-node MongoDB replica set through Testcontainers (pinned by digest) and run the message-store
conformance kit (`snodratest`) against it; without a working Docker they skip and the unit tests still run:

```sh
cd mongo && go test -race ./...
```

## Releases

Released with every module of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging-go#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging-go/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.
