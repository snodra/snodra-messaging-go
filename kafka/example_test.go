package kafka_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	snodra "github.com/snodra/snodra-messaging-go"
	"github.com/snodra/snodra-messaging-go/kafka"
)

// The examples below are the documentation's snippets (the module README's and the site's Go
// pages'): they are compiled here (and only compiled: they have no Output) so they cannot rot, and
// readme_test.go in the root module checks that every Go block of kafka/README.md is one of them.

func Example_usage() {
	serve := func(ctx context.Context, store snodra.MessageStore) error {
		// snippet:begin kafka-usage
		events, err := kafka.New(kafka.FromEnv()) // SNODRA_KAFKA_BOOTSTRAP; nothing connects before the first call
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
		// snippet:end
	}
	_ = serve
}

// PrinterNotification is a record the printing partner produces to its own topic.
type PrinterNotification struct {
	DeliveryID string `json:"deliveryId"`
	JobID      string `json:"jobId"`
	Status     string `json:"status"`
}

// PostcardPrinted is the service's own event for it.
type PostcardPrinted struct {
	JobID string `json:"jobId"`
}

func (PostcardPrinted) MessageType() string { return "orders.PostcardPrinted" }

func Example_partnerTopic() {
	// snippet:begin partner-topic
	const service = "orders-service" // the app's own name: the source's group is built from it
	printer, err := kafka.NewExternalSource("printer", service, kafka.ExternalSourceConfig{
		Topic: "printer.events", // group "orders-service.external.printer", SNODRA_KAFKA_BOOTSTRAP's cluster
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
	// snippet:end
	_, _ = app, err
}
