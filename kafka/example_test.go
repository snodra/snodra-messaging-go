package kafka_test

import (
	"encoding/json"
	"fmt"
	"log"

	snodra "github.com/snodra/snodra-messaging-go"
	"github.com/snodra/snodra-messaging-go/kafka"
)

// The example below is the documentation's snippet (the site's Go pages'): it is compiled here
// (and only compiled: it has no Output) so it cannot rot.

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
	app, err := snodra.New(snodra.FromEnv(), snodra.Service(service), snodra.WithStore(snodra.NewMemoryMessageStore()),
		snodra.ExternalSource("printer", printer, func(r snodra.ExternalRecord) (*snodra.TranslatedEvent, error) {
			var n PrinterNotification
			if err := json.Unmarshal(r.Payload, &n); err != nil {
				return nil, fmt.Errorf("%w: %v", snodra.ErrInvalid, err) // unreadable: skipped at once
			}
			if n.Status != "printed" {
				return nil, nil // ignored, acknowledged
			}
			return &snodra.TranslatedEvent{Event: PostcardPrinted{JobID: n.JobID}, DedupeKey: n.DeliveryID}, nil
		}))
	// snippet:end
	_, _ = app, err
}
