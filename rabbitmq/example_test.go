package rabbitmq_test

import (
	"context"

	snodra "github.com/snodra/snodra-messaging-go"
	"github.com/snodra/snodra-messaging-go/rabbitmq"
)

// The example below is the documentation's snippet (the module README's): it is compiled here
// (and only compiled: it has no Output) so it cannot rot, and readme_test.go in the root module
// checks that every Go block of rabbitmq/README.md is one of them.

func Example_usage() {
	serve := func(ctx context.Context, store snodra.MessageStore) error {
		// snippet:begin rabbitmq-usage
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
		// snippet:end
	}
	_ = serve
}
