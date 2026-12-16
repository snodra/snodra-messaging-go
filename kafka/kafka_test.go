package kafka

import (
	"errors"
	"slices"
	"strings"
	"testing"

	snodra "github.com/snodra/snodra-messaging-go"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestTheCommittedOffsetIsTheNextOne(t *testing.T) {
	cases := []struct {
		position string
		want     int64
	}{
		{"0", 1},
		{"1", 2},
		{"41", 42},
	}
	for _, c := range cases {
		got, err := committedOffset(c.position)
		if err != nil {
			t.Fatalf("position %q: %v", c.position, err)
		}
		if got != c.want {
			t.Fatalf("position %q commits %d, want %d", c.position, got, c.want)
		}
	}
}

func TestBadPositionsAreInvalid(t *testing.T) {
	for _, position := range []string{"", "-1", "1.5", "x", "9223372036854775808", "007", "+5", "01"} {
		if _, err := committedOffset(position); !errors.Is(err, snodra.ErrInvalid) {
			t.Fatalf("position %q: %v, want ErrInvalid", position, err)
		}
	}
}

func TestSegmentsArePartitionNumbers(t *testing.T) {
	cases := []struct {
		segment string
		want    int32
	}{
		{"0", 0},
		{"3", 3},
		{"007", 7},
	}
	for _, c := range cases {
		got, err := parseSegment(c.segment)
		if err != nil {
			t.Fatalf("segment %q: %v", c.segment, err)
		}
		if got != c.want {
			t.Fatalf("segment %q is %d, want %d", c.segment, got, c.want)
		}
	}
	for _, segment := range []string{"", "-1", "1.5", "x", "2147483648"} {
		if _, err := parseSegment(segment); !errors.Is(err, snodra.ErrInvalid) {
			t.Fatalf("segment %q: %v, want ErrInvalid", segment, err)
		}
	}
}

// SG-38, B15: Compare orders canonical offsets by value and refuses anything else as invalid.
func TestCompareRefusesAPositionThatIsNotAnOffset(t *testing.T) {
	store := &EventStore{}
	cases := []struct {
		a, b string
		want int
	}{
		{"9", "10", -1},
		{"10", "9", 1},
		{"7", "7", 0},
	}
	for _, c := range cases {
		got, err := store.Compare("0", c.a, c.b)
		if err != nil || sign(got) != c.want {
			t.Fatalf("compare(%q, %q) = %d, %v, want sign %d", c.a, c.b, got, err, c.want)
		}
	}
	for _, pair := range [][2]string{{"07", "7"}, {"7", "x"}, {"x", "7"}, {"+7", "7"}} {
		if _, err := store.Compare("0", pair[0], pair[1]); !errors.Is(err, snodra.ErrInvalid) {
			t.Fatalf("compare(%q, %q): %v, want ErrInvalid", pair[0], pair[1], err)
		}
	}
}

func sign(value int) int {
	switch {
	case value < 0:
		return -1
	case value > 0:
		return 1
	default:
		return 0
	}
}

func TestTheStoreIsNamedAndDeclaresReplayLagAndDeadLetters(t *testing.T) {
	store, err := New(Config{BootstrapServers: "127.0.0.1:1"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = store.Close() }()
	if got := store.Name(); got != "kafka" {
		t.Fatalf("name %q", got)
	}
	want := []snodra.Capability{
		snodra.CapabilityReplay,
		snodra.CapabilityLag,
		snodra.CapabilityNativeDeadLetter,
	}
	got := store.Capabilities()
	if len(got) != len(want) {
		t.Fatalf("capabilities %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("capabilities %v, want %v", got, want)
		}
	}
	if snodra.Supports(store, snodra.CapabilityBrowse) {
		t.Fatal("the store declares no browse: the Go library has no event browser")
	}
}

func TestNewRefusesBadSettings(t *testing.T) {
	cases := []Config{
		{},
		{BootstrapServers: " "},
		{BootstrapServers: "h:1", MaxPollRecords: -1},
		{BootstrapServers: "h:1", StatusRefresh: -1},
		{BootstrapServers: "h:1", AdminTimeout: -1},
	}
	for _, config := range cases {
		store, err := New(config)
		if err == nil {
			_ = store.Close()
			t.Fatalf("config %+v was accepted", config)
		}
		if !errors.Is(err, snodra.ErrInvalid) {
			t.Fatalf("config %+v: %v, want ErrInvalid", config, err)
		}
	}
}

// The producer compresses nothing by default, the codec every consumer reads without an optional
// library; a Config.Options entry replaces that default when a deployment wants another one.
func TestTheProducerDefaultsToNoCompression(t *testing.T) {
	store, err := New(Config{BootstrapServers: "127.0.0.1:1"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = store.Close() }()
	got, ok := store.producer.OptValue(kgo.ProducerBatchCompression).([]kgo.CompressionCodec)
	if !ok {
		t.Fatalf("the producer's compression setting is %T", store.producer.OptValue(kgo.ProducerBatchCompression))
	}
	if want := []kgo.CompressionCodec{kgo.NoCompression()}; !slices.Equal(got, want) {
		t.Fatalf("the producer's default compression is %v, want no compression", got)
	}
}

func TestAProducerCompressionOptionReplacesTheDefault(t *testing.T) {
	gzip := kgo.ProducerBatchCompression(kgo.GzipCompression())
	store, err := New(Config{BootstrapServers: "127.0.0.1:1", Options: []kgo.Opt{gzip}})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = store.Close() }()
	got, ok := store.producer.OptValue(kgo.ProducerBatchCompression).([]kgo.CompressionCodec)
	if !ok {
		t.Fatalf("the producer's compression setting is %T", store.producer.OptValue(kgo.ProducerBatchCompression))
	}
	if want := []kgo.CompressionCodec{kgo.GzipCompression()}; !slices.Equal(got, want) {
		t.Fatalf("the producer's compression is %v, want gzip", got)
	}
}

func TestARecordHeaderIsLookedUpByName(t *testing.T) {
	headers := map[string]string{
		"source":        "orders-service",
		"userId":        "u-1",
		"timestamp":     "2026-01-02T03:04:05.000Z",
		"correlationId": "c-1",
		"id":            "e-1",
		"type":          "orders.Placed",
		"traceparent":   "00-trace",
	}
	record := recordHeaders(headers)
	want := []string{
		"correlationId",
		"traceparent",
		"userId",
		"type",
		"id",
		"timestamp",
		"source",
	}
	if len(record) != len(want) {
		t.Fatalf("headers %v, want %v", record, want)
	}
	for i, header := range record {
		if header.Key != want[i] {
			t.Fatalf("header %d is %q, want %q", i, header.Key, want[i])
		}
		if string(header.Value) != headers[header.Key] {
			t.Fatalf("header %q is %q, want %q", header.Key, header.Value, headers[header.Key])
		}
	}
	if recordHeaders(nil) != nil {
		t.Fatal("no headers, no record headers")
	}
}

func TestAnEmptyKeyIsAKey(t *testing.T) {
	if eventKey(nil) != nil {
		t.Fatal("no key, no record key")
	}
	empty := ""
	key := eventKey(&empty)
	if key == nil || len(key) != 0 {
		t.Fatalf("an empty key is a key, got %v", key)
	}
	value := "order-1"
	if got := string(eventKey(&value)); got != "order-1" {
		t.Fatalf("key %q", got)
	}
}

func TestPublishFailuresAreRejectedOrFailed(t *testing.T) {
	rejected := []error{
		kerr.MessageTooLarge,
		kerr.InvalidRecord,
		kerr.InvalidTopicException,
		kerr.RecordListTooLarge,
		kerr.TopicAuthorizationFailed,
		kerr.ClusterAuthorizationFailed,
		kerr.InvalidRequest,
		kerr.UnsupportedForMessageFormat,
		kerr.InvalidTimestamp,
		kerr.PolicyViolation,
	}
	for _, err := range rejected {
		if got := publishError(err); !errors.Is(got, snodra.ErrRejected) {
			t.Fatalf("%v: %v, want ErrRejected", err, got)
		}
	}
	failed := []error{
		kerr.RequestTimedOut,
		kerr.BrokerNotAvailable,
		kerr.UnknownTopicOrPartition,
		kerr.NotEnoughReplicas,
		errors.New("a transport failure"),
	}
	for _, err := range failed {
		if got := publishError(err); !errors.Is(got, snodra.ErrFailed) {
			t.Fatalf("%v: %v, want ErrFailed", err, got)
		}
	}
}

func TestAPublishWithoutASourceIsRejected(t *testing.T) {
	store, err := New(Config{BootstrapServers: "127.0.0.1:1"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = store.Close() }()
	if err := store.Publish(t.Context(), snodra.OutgoingEvent{Source: " "}); !errors.Is(err, snodra.ErrRejected) {
		t.Fatalf("publish without a source: %v, want ErrRejected", err)
	}
}

func TestSubscribeAndAdminRefuseAnEmptyNameOrSource(t *testing.T) {
	store, err := New(Config{BootstrapServers: "127.0.0.1:1"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = store.Close() }()
	if _, err := store.Subscribe(t.Context(), snodra.SubscriptionSpec{}); !errors.Is(err, snodra.ErrInvalid) {
		t.Fatalf("subscribe: %v, want ErrInvalid", err)
	}
	if _, err := store.Admin(snodra.SubscriptionSpec{Name: "orders-service.default"}); !errors.Is(err, snodra.ErrInvalid) {
		t.Fatalf("admin: %v, want ErrInvalid", err)
	}
}

func TestTakeErrorReturnsTheLatestTroubleOnce(t *testing.T) {
	sub := &subscription{}
	if got := sub.TakeError(); got != "" {
		t.Fatalf("a subscription with no trouble: %q", got)
	}
	sub.setError("kafka: the first trouble")
	sub.setError("kafka: the latest trouble")
	if got, want := sub.TakeError(), "kafka: the latest trouble"; got != want {
		t.Fatalf("TakeError: %q, want %q", got, want)
	}
	if got := sub.TakeError(); got != "" {
		t.Fatalf("TakeError after a read: %q, want empty", got)
	}
}

// B6/B7: an ack or a redelivery at or past the head is invalid; a redelivery ahead of the next
// position is invalid (never a seek forward), and the next one itself changes nothing.
func TestARedeliveryOnlyMovesBackAndNothingPassesTheHead(t *testing.T) {
	s := &subscription{partitions: map[int32]*partitionState{0: {position: 5, acked: -1, committed: -1, head: 8, leaderEpoch: -1}}, rewind: map[int32]int64{}, wake: make(chan struct{}, 1)}
	for _, position := range []string{"8", "9"} {
		if err := s.Ack("0", position); !errors.Is(err, snodra.ErrInvalid) {
			t.Fatalf("ack %s: %v", position, err)
		}
		if err := s.Redeliver("0", position); !errors.Is(err, snodra.ErrInvalid) {
			t.Fatalf("redeliver %s: %v", position, err)
		}
	}
	if err := s.Redeliver("0", "6"); !errors.Is(err, snodra.ErrInvalid) || !strings.Contains(err.Error(), "only moves back") {
		t.Fatalf("redeliver ahead of the next: %v", err)
	}
	if err := s.Redeliver("0", "5"); err != nil {
		t.Fatalf("redeliver the next: %v", err)
	}
	if got := s.partitions[0].position; got != 5 {
		t.Fatalf("the position moved to %d", got)
	}
	// A delivery past the last refreshed head moves the head an ack is checked against.
	s.partitions[0].position = 10
	if err := s.partitions[0].belowHead(0, 9); err != nil {
		t.Fatalf("9 is below a head moved by a delivery: %v", err)
	}
}
