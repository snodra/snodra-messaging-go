package mongo_test

import (
	"context"

	snodra "github.com/snodra/snodra-messaging-go"
	"github.com/snodra/snodra-messaging-go/mongo"
)

// The examples below are the documentation's snippets (the module README's): they are compiled
// here (and only compiled: they have no Output) so they cannot rot, and readme_test.go in the root
// module checks that every Go block of mongo/README.md is one of them.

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
		// snippet:begin mongo-usage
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
		// snippet:end
	}
	_ = serve
}

func Example_transaction() {
	var (
		app   *snodra.App
		store *mongo.Store
	)
	// snippet:begin mongo-transaction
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
	// snippet:end
	_ = err
}
