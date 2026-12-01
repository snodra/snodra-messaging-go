package kafka

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	snodra "github.com/snodra/snodra-messaging-go"
)

// partnerPrinted is the service's own event a partner's record becomes.
type partnerPrinted struct {
	JobID string `json:"jobId"`
}

func (partnerPrinted) MessageType() string { return "printing.Printed" }

func TestAnExternalSourceNamesItsGroupAfterTheServiceAndTheSource(t *testing.T) {
	source, err := NewExternalSource("printer", "orders-service", ExternalSourceConfig{
		Topic: "partner.printer", BootstrapServers: "broker-1:9092"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = source.Close() })
	if source.Name() != "printer" || source.Source() != "partner.printer" ||
		source.Subscription() != "orders-service.external.printer" {
		t.Fatalf("name %q, source %q, subscription %q", source.Name(), source.Source(), source.Subscription())
	}
	var _ snodra.ExternalSourceProvider = source

	own, err := NewExternalSource("printer", "", ExternalSourceConfig{Topic: "partner.printer",
		GroupID: "printing-replies", BootstrapServers: "broker-1:9092"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = own.Close() })
	if own.Subscription() != "printing-replies" {
		t.Fatalf("subscription %q, want the configured group", own.Subscription())
	}
}

func TestAnExternalSourceReadsTheServicesKafkaByDefault(t *testing.T) {
	t.Setenv("SNODRA_KAFKA_BOOTSTRAP", "k1:9092,k2:9092")
	source, err := NewExternalSource("printer", "orders-service", ExternalSourceConfig{Topic: "partner.printer"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = source.Close() })
	if source.store.bootstrap != "k1:9092,k2:9092" {
		t.Fatalf("bootstrap %q", source.store.bootstrap)
	}
}

func TestAnExternalSourceRefusesWhatCannotWork(t *testing.T) {
	for why, c := range map[string]struct {
		name, service string
		config        ExternalSourceConfig
	}{
		"a blank name":                 {" ", "orders-service", ExternalSourceConfig{Topic: "t", BootstrapServers: "b:9092"}},
		"a blank topic":                {"printer", "orders-service", ExternalSourceConfig{Topic: " ", BootstrapServers: "b:9092"}},
		"no service and no group":      {"printer", " ", ExternalSourceConfig{Topic: "t", BootstrapServers: "b:9092"}},
		"a max poll records below one": {"printer", "orders-service", ExternalSourceConfig{Topic: "t", BootstrapServers: "b:9092", MaxPollRecords: -1}},
	} {
		source, err := NewExternalSource(c.name, c.service, c.config)
		if !errors.Is(err, snodra.ErrInvalid) {
			if source != nil {
				_ = source.Close()
			}
			t.Fatalf("%s: got %v, want ErrInvalid", why, err)
		}
	}
}

// A record a partner produced to a plain topic, without any of the suite's headers, reaches the
// translator from the source's own consumer group, starting at the earliest offset, with its
// partition as segment and its offset as position, and is committed after the dispatch.
func TestAPartnerTopicIsReadFromItsOwnGroup(t *testing.T) {
	broker := kafkaBroker(t)
	topic := uniqueTopic("partner.printer")
	createTopic(t, broker, topic, 1, nil)
	service := "orders-service-" + strings.ToLower(rand.Text())
	group := service + ".external.printer"

	// Produced before the source's group exists: a new group starts at the earliest offset.
	producer, err := kgo.NewClient(kgo.SeedBrokers(broker.bootstrap))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	record := &kgo.Record{Topic: topic, Key: []byte("job-1"), Value: []byte(`{"jobId":"j1"}`),
		Headers: []kgo.RecordHeader{{Key: "x-partner", Value: []byte("acme")}}}
	if err := producer.ProduceSync(t.Context(), record).FirstErr(); err != nil {
		t.Fatalf("producing: %v", err)
	}

	source, err := NewExternalSource("printer", service, ExternalSourceConfig{Topic: topic, BootstrapServers: broker.bootstrap})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = source.Close() }()
	if source.Subscription() != group {
		t.Fatalf("subscription %q, want %q", source.Subscription(), group)
	}

	records := make(chan snodra.ExternalRecord, 4)
	handled := make(chan snodra.MessageInfo, 4)
	app, err := snodra.New(snodra.Service(service), snodra.Hubs("127.0.0.1:1"),
		snodra.Logger(slog.New(slog.NewTextHandler(io.Discard, nil))),
		snodra.WithStore(snodra.NewMemoryMessageStore()), snodra.WithEventStore(snodra.NewMemoryEventStore()),
		snodra.OutboxEnabled(false),
		snodra.ExternalSource("printer", source, func(r snodra.ExternalRecord) (*snodra.TranslatedEvent, error) {
			records <- r
			var body partnerPrinted
			if err := json.Unmarshal(r.Payload, &body); err != nil {
				return nil, err
			}
			return &snodra.TranslatedEvent{Event: body}, nil
		}))
	if err != nil {
		t.Fatal(err)
	}
	if err := snodra.HandleEvent(app, func(ctx context.Context, e partnerPrinted) error {
		info, _ := snodra.MessageFrom(ctx)
		handled <- info
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	stopped := false
	shutdown := func() {
		if stopped {
			return
		}
		stopped = true
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = app.Shutdown(ctx)
	}
	defer shutdown()

	var got snodra.ExternalRecord
	select {
	case got = <-records:
	case <-time.After(60 * time.Second):
		t.Fatal("no record reached the translator")
	}
	if got.Source != topic || got.Segment != "0" || got.Position != "0" {
		t.Fatalf("source %q, segment %q, position %q", got.Source, got.Segment, got.Position)
	}
	if got.Key == nil || *got.Key != "job-1" || got.Headers["x-partner"] != "acme" || string(got.Payload) != `{"jobId":"j1"}` {
		t.Fatalf("the record as produced: key %v, headers %v, payload %s", got.Key, got.Headers, got.Payload)
	}
	var info snodra.MessageInfo
	select {
	case info = <-handled:
	case <-time.After(30 * time.Second):
		t.Fatal("the handler did not run")
	}
	if info.ID != "printer:0:0" || info.Headers[snodra.HeaderSource] != "printer" {
		t.Fatalf("id %q, source %q", info.ID, info.Headers[snodra.HeaderSource])
	}
	// Committed after the dispatch, in the source's own group: the next offset to read.
	shutdown()
	waitCommitted(t, broker, group, topic, 0, 1)
}
