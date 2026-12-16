package sql_test

import (
	"context"
	"errors"

	snodra "github.com/snodra/snodra-messaging-go"
	"github.com/snodra/snodra-messaging-go/sql"
)

// The examples below are the documentation's snippets (the module README's): they are compiled
// here (and only compiled: they have no Output) so they cannot rot, and readme_test.go in the root
// module checks that every Go block of sql/README.md is one of them.

type PlaceOrder struct {
	OrderID string `json:"orderId"`
	Cents   int64  `json:"cents"`
}

func (PlaceOrder) MessageType() string { return "orders.PlaceOrder" }

type OrderPlaced struct {
	OrderID string `json:"orderId"`
	Total   int64  `json:"total"`
}

func (OrderPlaced) MessageType() string { return "orders.OrderPlaced" }

func Example_usage() {
	serve := func(ctx context.Context, events snodra.EventStore) error {
		// snippet:begin sql-usage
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
		// snippet:end
	}
	_ = serve
}

func Example_transaction() {
	var (
		app   *snodra.App
		store *sql.Store
	)
	// snippet:begin sql-transaction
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
	// snippet:end
	_ = err
}
