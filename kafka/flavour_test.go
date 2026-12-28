package kafka

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	snodra "github.com/snodra/snodra-messaging-go"
)

func TestTheFlavourVariableNamesTheBrokerAndItsImage(t *testing.T) {
	env := func(values map[string]string) func(string) string {
		return func(name string) string { return values[name] }
	}
	for _, tc := range []struct {
		values  map[string]string
		flavour string
		image   string
	}{
		{nil, flavourApache, kafkaImage},
		{map[string]string{flavourVariable: "apache"}, flavourApache, kafkaImage},
		{map[string]string{flavourVariable: "redpanda"}, flavourRedpanda, redpandaImage},
		{map[string]string{flavourVariable: "redpanda", imageVariable: "redpandadata/redpanda:latest"},
			flavourRedpanda, "redpandadata/redpanda:latest"},
		{map[string]string{imageVariable: "apache/kafka:4.4.0"}, flavourApache, "apache/kafka:4.4.0"},
	} {
		flavour, image, err := brokerFlavour(env(tc.values))
		if err != nil || flavour != tc.flavour || image != tc.image {
			t.Fatalf("%v: got %q %q %v, want %q %q", tc.values, flavour, image, err, tc.flavour, tc.image)
		}
	}
	_, _, err := brokerFlavour(env(map[string]string{flavourVariable: "pulsar"}))
	if err == nil || !strings.Contains(err.Error(), flavourVariable) || !strings.Contains(err.Error(), "pulsar") {
		t.Fatalf("an unknown flavour: %v, want an error naming the variable and the value", err)
	}
}

// The broker the flavour names starts, and a record produced to it is consumed back with its key,
// value and headers.
func TestTheFlavoursBrokerRoundTripsARecord(t *testing.T) {
	broker := kafkaBroker(t)
	wantFlavour, wantImage, err := brokerFlavour(os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	if broker.flavour != wantFlavour || broker.image != wantImage {
		t.Fatalf("the broker is %s (%s), want %s (%s)", broker.flavour, broker.image, wantFlavour, wantImage)
	}
	t.Logf("broker: %s %s", broker.flavour, broker.image)
	topic := uniqueTopic("roundtrip")
	createTopic(t, broker, topic, 1, nil)
	client, err := kgo.NewClient(kgo.SeedBrokers(broker.bootstrap), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	sent := &kgo.Record{Topic: topic, Key: []byte("order-1"), Value: []byte(`{"id":"1"}`),
		Headers: []kgo.RecordHeader{{Key: "snodra-id", Value: []byte("roundtrip-1")}}}
	if err := client.ProduceSync(t.Context(), sent).FirstErr(); err != nil {
		t.Fatalf("producing: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatal("the record produced was not consumed within 30 s")
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			t.Fatalf("fetching: %v", errs)
		}
		for _, record := range fetches.Records() {
			if string(record.Key) != "order-1" || string(record.Value) != `{"id":"1"}` ||
				len(record.Headers) != 1 || string(record.Headers[0].Value) != "roundtrip-1" {
				t.Fatalf("consumed %+v, want the record produced", record)
			}
			return
		}
	}
}

// The broker itself refuses an offset commit from outside a group that has a member, and the
// refusal reads as subscribers active: the reset side relies on it when an instance joins between
// its member check and its commit.
func TestTheBrokerRefusesAnOutsideCommitWhileTheGroupHasAMember(t *testing.T) {
	broker := kafkaBroker(t)
	topic := uniqueTopic("refusal")
	createTopic(t, broker, topic, 1, nil)
	group := uniqueGroup("orders-service", "refusal")
	member, err := kgo.NewClient(kgo.SeedBrokers(broker.bootstrap), kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(group), kgo.Balancers(kgo.RangeBalancer()), kgo.DisableAutoCommit())
	if err != nil {
		t.Fatal(err)
	}
	defer member.Close()
	if err := member.ProduceSync(t.Context(), &kgo.Record{Topic: topic, Value: []byte(`{}`)}).FirstErr(); err != nil {
		t.Fatalf("producing: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for len(member.PollFetches(ctx).Records()) == 0 {
		if ctx.Err() != nil {
			t.Fatal("the member read nothing within 30 s")
		}
	}
	described, err := broker.admin.DescribeGroups(t.Context(), group)
	if err != nil || len(described[group].Members) != 1 {
		t.Fatalf("describing the group: %v, members %+v", err, described[group].Members)
	}
	offsets := make(kadm.Offsets)
	offsets.Add(kadm.Offset{Topic: topic, Partition: 0, At: 0, LeaderEpoch: -1})
	responses, err := broker.admin.CommitOffsets(t.Context(), group, offsets)
	if err == nil {
		err = responses.Error()
	}
	if err == nil {
		t.Fatal("the broker let an outside commit through while the group has a member")
	}
	if refused := adminCommitError(group, err); !errors.Is(refused, snodra.ErrSubscribersActive) {
		t.Fatalf("the refusal %v reads as %v, want ErrSubscribersActive", err, refused)
	}
	// The refused commit moved nothing: the member never committed, so the group holds no offset.
	fetched, err := broker.admin.FetchOffsets(t.Context(), group)
	if err != nil {
		t.Fatalf("fetching the group's offsets: %v", err)
	}
	if committed, ok := fetched.Lookup(topic, 0); ok && committed.Err == nil && committed.At >= 0 {
		t.Fatalf("the refused commit stored offset %d", committed.At)
	}
}
