<p align="center">
  <img alt="Snodra Messaging for Go mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging-go/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">github.com/snodra/snodra-messaging-go/sql</h1>

<p align="center">
  The PostgreSQL and MySQL message store for the Snodra messaging suite.
</p>

<p align="center">
  <a href="https://pkg.go.dev/github.com/snodra/snodra-messaging-go/sql"><img alt="Go reference" src="https://pkg.go.dev/badge/github.com/snodra/snodra-messaging-go/sql.svg"></a>
  <a href="https://snodra.damoreira.com/docs/add-ons/sql-message-store/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging-go/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

The SQL message-store add-on: the core's `snodra.MessageStore` on PostgreSQL 13 or later, or MySQL 8.0.17 or later on
InnoDB with a strict `sql_mode` (MariaDB is not supported). It keeps the outbox, the processed-event markers, the dead
letters, the processor control state, the idempotent external calls and the sagas in the service's own database, in
the tables of the shared SQL layout version 1 that every Snodra library reads and writes.

## Install

```sh
go get github.com/snodra/snodra-messaging-go/sql@v0.23.0
```

It needs Go 1.26 or later and depends on the core module of the same version, `pgx` (PostgreSQL) and
`go-sql-driver/mysql` (MySQL). The core never imports a SQL driver; this module is where they live.

## Usage

```go
store, err := sql.New(sql.FromEnv()) // SNODRA_STORE_SQL_URL names the database: PostgreSQL or MySQL
if err != nil {
	return err
}
defer func() { _ = store.Close() }() // after the app shut down
app, err := snodra.New(snodra.ServiceName("orders-service"), snodra.FromEnv(),
	snodra.WithStore(store),       // the outbox, the markers and every other message-store port
	snodra.WithEventStore(events), // where the relay publishes and the processors read
)
if err != nil {
	return err
}
return app.Run(ctx) // Start applies schema version 1, or checks it with SNODRA_STORE_INIT_SCHEMA=false
```

### Settings

`sql.FromEnv()` reads `SNODRA_STORE_SQL_URL` (required), `SNODRA_STORE_SQL_DIALECT` (`postgresql` or `mysql`),
`SNODRA_STORE_SQL_NOTIFY` (`Config.Notify`, on by default) and `SNODRA_STORE_SQL_PURGE_INTERVAL_MS` (60000; `0` turns
the purge off), and the same seven retention variables as the MongoDB store (`SNODRA_OUTBOX_RETENTION_MS` and the
rest, into `Config.OutboxRetention`, `IdempotencyRetention`, `ExternalCallsRetention`, `SagasEndedRetention`,
`SagasDispatchRetention`, `SagasFailedRetention` and `DeadlinesRetention`). Every duration also takes its unit form
(`SNODRA_OUTBOX_RETENTION=7d`), never both; a boolean takes `on`/`off` too; a blank variable is unset. The URL names the
database: `postgres://` or `postgresql://` for PostgreSQL, `mysql://` or a native `go-sql-driver/mysql` DSN for MySQL;
the dialect is read from the URL when the variable is empty. The old `SNODRA_STORE_SQL_DRIVER` is refused naming
`SNODRA_STORE_SQL_DIALECT`, and `postgres` is not a dialect. A value that does not parse makes `New` fail with
`snodra.ErrInvalid`, naming the variable. A printed or logged `sql.Config` shows of its URL only the scheme.

The store owns its `*sql.DB` (`store.DB()`): ten connections by default (`Config.MaxOpenConns`), at least two, because
a write that commits on its own inside the service's transaction takes a second one. Each idempotent event in flight
takes two, so size the pool above the number of processors plus the concurrent `snodra.AcceptExternal` calls.
`SNODRA_STORE_SQL_NOTIFY=off` (`Config.Notify: new(false)`) turns off the PostgreSQL wake-up; turn it off behind PgBouncer in transaction mode.

### The transaction is the service's

`store.Begin` starts a transaction and returns a context that carries it: an outbox append or a processed-event marker
recorded with that context joins it, so the service's rows and the library's commit or roll back together.
`store.Tx` returns the `*sql.Tx` a handler received, for the service's own writes:

```go
err := snodra.CommandHandler(app, func(ctx context.Context, cmd PlaceOrder) (snodra.Empty, error) {
	txctx, tx, err := store.Begin(ctx)
	if err != nil {
		return snodra.Empty{}, err
	}
	defer func() { _ = tx.Rollback(txctx) }() // a no-op after the commit
	// The *sql.Tx the outbox entry is written in: the service's rows join it.
	sqlTx, ok := store.Tx(txctx)
	if !ok {
		return snodra.Empty{}, errors.New("no message-store transaction in this context")
	}
	if _, err := sqlTx.ExecContext(txctx, "INSERT INTO orders (id) VALUES ($1)", cmd.OrderID); err != nil { // ? on MySQL
		return snodra.Empty{}, err
	}
	err = snodra.Publish(txctx, app.Events(), OrderPlaced{OrderID: cmd.OrderID, Total: cmd.Cents}, snodra.Key(cmd.OrderID))
	if err != nil {
		return snodra.Empty{}, err
	}
	return snodra.Empty{}, tx.Commit(txctx)
})
```

A service that already runs a transaction through `database/sql` binds it with `store.WithTx` (a `*sql.Tx`) or
`store.WithConn` (a `*sql.Conn` the service keeps in a transaction of its own); the store then never commits or rolls
back the service's transaction. A store call with a context that carries none runs in a short transaction of its own.
Every transaction the store runs on its own (a claim, a purge) is READ COMMITTED; an outbox claim takes
`SELECT ... FOR UPDATE SKIP LOCKED`, so two relays on one outbox never hold the same entry.

### The layout

The schema files are the published version 1 files, byte for byte (`schema/postgresql/V1__snodra.sql` and
`schema/mysql/V1__snodra.sql`), embedded in the binary and checked against their published SHA-256 values. `App.Start`
hands the store the application's clock, then calls `InitSchema`, which applies version 1 unless the database has it
or later, under the database lock the shared layout fixes, so instances of any Snodra library starting together apply
it once; with `SNODRA_STORE_INIT_SCHEMA=false` it calls `CheckSchema`, which only checks it, for a service that runs
its own migrations. Schema versions are additive: code that knows version 1 reads a database at version 1 or later.

The bounded columns of the layout (`VARCHAR(n)`) are checked before any write: a value over its bound, or holding
U+0000, is refused with `snodra.ErrInvalid`, naming the field, and the database never truncates it. An error message
the store keeps is cut at 16 KiB of UTF-8, never inside a character.

Every port is implemented: the outbox, the processed-event markers (with a reset's marker deletion), the dead letters,
the processor control, the external calls, the sagas and their dispatch, deadlines and failures. Times the store
stamps itself come from the application's clock, never the database's. The store's background work, started by
`App.Start`, is the retention purge. On PostgreSQL an append's transaction sends `pg_notify` on `snodra_outbox` and
the store listens on a connection of its own, so a relay claims as soon as an append commits; a rollback notifies
nobody. MySQL has no such notification and the relay polls. `Close` closes the pool and ends the listener.

## Documentation

The add-on's settings and guarantees: <https://snodra.damoreira.com/docs/add-ons/sql-message-store/>; every Go
setting: <https://snodra.damoreira.com/docs/messaging/go/configuration/#sql-sqlfromenv>; the message-store contract:
<https://snodra.damoreira.com/docs/library-authors/message-store-add-ons/>; the library's pages:
<https://snodra.damoreira.com/docs/messaging/go/>. Where the public specification leaves a choice,
[SPEC-GAPS.md](https://github.com/snodra/snodra-messaging-go/blob/main/SPEC-GAPS.md) records what this library does.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

The tests start PostgreSQL and MySQL through Testcontainers (pinned by digest) and run the message-store conformance
kit (`snodratest`) against both; without a working Docker they skip and the unit tests still run:

```sh
cd sql && go test -race ./...
```

## Releases

Released with every module of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging-go#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging-go/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.
