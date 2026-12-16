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
	t.Setenv("SNODRA_KAFKA_BOOTSTRAP_SERVERS", "k1:9092,k2:9092")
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

// The configured start position is the consumer's reset offset, whatever reset option the
// source's own options name; a processor's subscription keeps the earliest.
func TestTheStartPositionReachesTheConsumer(t *testing.T) {
	resetOf := func(t *testing.T, sub snodra.EventSubscription) int64 {
		t.Helper()
		s := sub.(*subscription)
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = s.Close(ctx)
		})
		offset, ok := s.client.OptValue(kgo.ConsumeResetOffset).(kgo.Offset)
		if !ok {
			t.Fatal("the consumer has no reset offset")
		}
		return offset.EpochOffset().Offset
	}
	const earliest, latest = -2, -1 // franz-go's AtStart and AtEnd
	for _, c := range []struct {
		start   StartPosition
		options []kgo.Opt
		want    int64
	}{
		{StartEarliest, nil, earliest},
		{StartLatest, nil, latest},
		{StartEarliest, []kgo.Opt{kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd())}, earliest},
		{StartLatest, []kgo.Opt{kgo.ConsumeResetOffset(kgo.NewOffset().AtStart())}, latest},
	} {
		source, err := NewExternalSource("printer", "orders-service", ExternalSourceConfig{
			Topic: "partner.printer", BootstrapServers: "127.0.0.1:1", StartAt: c.start, Options: c.options})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = source.Close() })
		sub, err := source.Subscribe(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if got := resetOf(t, sub); got != c.want {
			t.Fatalf("%v with %d options: the reset offset is %d, want %d", c.start, len(c.options), got, c.want)
		}
	}
	store, err := New(Config{BootstrapServers: "127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	sub, err := store.Subscribe(t.Context(), snodra.SubscriptionSpec{Name: "orders-service.default", Source: "orders"})
	if err != nil {
		t.Fatal(err)
	}
	if got := resetOf(t, sub); got != earliest {
		t.Fatalf("a processor's subscription starts at %d, want the earliest", got)
	}
}

func TestAnExternalSourceNeverCreatesTheTopic(t *testing.T) {
	_, err := NewExternalSource("printer", "orders-service", ExternalSourceConfig{Topic: "partner.printer",
		BootstrapServers: "127.0.0.1:1", Options: []kgo.Opt{kgo.AllowAutoTopicCreation()}})
	if !errors.Is(err, snodra.ErrInvalid) || !strings.Contains(err.Error(), "AllowAutoTopicCreation") {
		t.Fatalf("got %v, want ErrInvalid naming the option", err)
	}
	_, err = NewExternalSource("printer", "orders-service", ExternalSourceConfig{Topic: "partner.printer",
		BootstrapServers: "127.0.0.1:1", StartAt: StartPosition(7)})
	if !errors.Is(err, snodra.ErrInvalid) {
		t.Fatalf("an unknown start position: got %v, want ErrInvalid", err)
	}
}

// A group that starts at the latest offset does not read what the partner produced before it
// joined.
func TestAGroupStartedAtTheLatestOffsetSkipsTheTopicsHistory(t *testing.T) {
	broker := kafkaBroker(t)
	topic := uniqueTopic("partner.latest")
	createTopic(t, broker, topic, 1, nil)
	producer, err := kgo.NewClient(kgo.SeedBrokers(broker.bootstrap))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	produce := func(value string) {
		t.Helper()
		if err := producer.ProduceSync(t.Context(), &kgo.Record{Topic: topic, Value: []byte(value)}).FirstErr(); err != nil {
			t.Fatalf("producing: %v", err)
		}
	}
	produce(`{"before":true}`) // offset 0

	source, err := NewExternalSource("printer", "orders-service-"+strings.ToLower(rand.Text()), ExternalSourceConfig{
		Topic: topic, BootstrapServers: broker.bootstrap, StartAt: StartLatest})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = source.Close() }()
	created, err := source.Subscribe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	sub := created.(*subscription)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = sub.Close(ctx)
	}()
	for {
		if assigned, ok := next(t, sub, 30*time.Second).(snodra.Assigned); ok && len(assigned.Segments) > 0 {
			break
		}
	}
	// The end offset is looked up once the partition is assigned: produce until a record comes,
	// and check that the one from before never does.
	deadline := time.Now().Add(30 * time.Second)
	for {
		produce(`{"before":false}`)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		event, err := sub.Next(ctx)
		cancel()
		if err == nil {
			if delivery, ok := event.(snodra.Delivery); ok {
				if delivery.Position == "0" || string(delivery.Payload) != `{"before":false}` {
					t.Fatalf("a group started at the latest offset read %s at %s", delivery.Payload, delivery.Position)
				}
				return
			}
			continue
		}
		if time.Now().After(deadline) {
			t.Fatal("no record produced after the group joined arrived")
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
	app, err := snodra.New(snodra.ServiceName(service), snodra.HubAddress("127.0.0.1:1"),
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
	if err := snodra.EventHandler(app, func(ctx context.Context, e partnerPrinted) error {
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
