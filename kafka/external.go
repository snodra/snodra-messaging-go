package kafka

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"

	snodra "github.com/snodra/snodra-messaging-go"
)

// StartPosition is where a source's consumer group starts reading when it has no committed offset
// yet (a new group); once it has one, it goes on from there.
type StartPosition int

const (
	// StartEarliest reads the partner's topic from its earliest offset: everything it still
	// holds is applied. The default.
	StartEarliest StartPosition = iota
	// StartLatest reads only what the partner produces after the group joined.
	StartLatest
)

// String returns "earliest" or "latest".
func (p StartPosition) String() string {
	switch p {
	case StartEarliest:
		return "earliest"
	case StartLatest:
		return "latest"
	}
	return fmt.Sprintf("StartPosition(%d)", int(p))
}

// offset is the franz-go reset offset of p.
func (p StartPosition) offset() kgo.Offset {
	if p == StartLatest {
		return kgo.NewOffset().AtEnd()
	}
	return kgo.NewOffset().AtStart()
}

// ExternalSourceConfig is a partner's Kafka topic read into the service's own events.
type ExternalSourceConfig struct {
	// Topic is the partner's topic. It is required. The source never creates it.
	Topic string
	// GroupID is the consumer group the source reads in; empty is "<service>.external.<name>".
	GroupID string
	// BootstrapServers is the partner's cluster, `host:port` entries separated by commas; empty
	// is the service's own Kafka, SNODRA_KAFKA_BOOTSTRAP_SERVERS (default `broker:19092`), as
	// FromEnv reads it. Only the broker list is taken over: the partner's security is Options.
	BootstrapServers string
	// StartAt is where a new group starts reading: StartEarliest (the default) or StartLatest.
	StartAt StartPosition
	// Options are extra franz-go options for the source's clients, for the connection to the
	// partner's cluster (TLS, SASL, a logger). The service's event store's options are not taken
	// over. The source sets the group, the topic, the reset offset (StartAt: a
	// kgo.ConsumeResetOffset here is overridden), the group protocol and the commit behavior
	// itself, after these. kgo.AllowAutoTopicCreation is refused: a source never creates the
	// partner's topic.
	Options []kgo.Opt
	// MaxPollRecords is the most records one poll hands the source (default 100, at least 1).
	MaxPollRecords int
}

// ExternalSource is a partner's Kafka topic as a source of the core
// (snodra.ExternalSourceProvider, passed to snodra.ExternalSource under the same name): a
// subscription of its own over the topic, in its own consumer group, whatever the service's own
// event store is. The records are read as the event store reads a processor's: the partition in
// decimal is the segment, the offset in decimal the position, a new group starts at
// ExternalSourceConfig.StartAt (the earliest offset by default), and an offset is committed (the
// next one to read) only after the core dispatched the record, ignored it or gave it up.
// Translating, retrying and the dedupe id ("<name>:<partition>:<offset>" by default) are the
// core's.
//
// Its clients connect on the first Subscribe. Close it after the app shut down.
type ExternalSource struct {
	name  string
	topic string
	group string
	start StartPosition
	store *EventStore
}

// NewExternalSource reads cfg.Topic as the source name of the service service. service must be the
// service's own name, the one snodra.ServiceName or SNODRA_SERVICE_NAME gives the app: the default
// consumer group "<service>.external.<name>" is built from it. Pass the same name to
// snodra.ExternalSource, which refuses another one.
//
// A blank name, a blank topic, no service and no group id, an unknown StartAt,
// kgo.AllowAutoTopicCreation among the options, or a setting the Kafka clients refuse fail with
// snodra.ErrInvalid. The reserved source names are refused by snodra.New, through
// snodra.ExternalSource.
func NewExternalSource(name, service string, cfg ExternalSourceConfig) (*ExternalSource, error) {
	if strings.TrimSpace(name) == "" {
		return nil, fmt.Errorf("%w: an external Kafka source needs a name", snodra.ErrInvalid)
	}
	topic := strings.TrimSpace(cfg.Topic)
	if topic == "" {
		return nil, fmt.Errorf("%w: external Kafka source '%s': the topic must not be blank", snodra.ErrInvalid, name)
	}
	group := strings.TrimSpace(cfg.GroupID)
	if group == "" {
		service = strings.TrimSpace(service)
		if service == "" {
			return nil, fmt.Errorf("%w: external Kafka source '%s' needs the service's name for its consumer group, or a group id",
				snodra.ErrInvalid, name)
		}
		group = service + ".external." + name
	}
	if cfg.StartAt != StartEarliest && cfg.StartAt != StartLatest {
		return nil, fmt.Errorf("%w: external Kafka source '%s': an unknown start position %v", snodra.ErrInvalid, name, cfg.StartAt)
	}
	bootstrap := strings.TrimSpace(cfg.BootstrapServers)
	if bootstrap == "" {
		own := FromEnv()
		if own.envErr != nil {
			return nil, fmt.Errorf("external Kafka source '%s': %w", name, own.envErr)
		}
		bootstrap = own.BootstrapServers
	}
	store, err := New(Config{BootstrapServers: bootstrap, Options: cfg.Options, MaxPollRecords: cfg.MaxPollRecords})
	if err != nil {
		return nil, fmt.Errorf("external Kafka source '%s': %w", name, err)
	}
	if create, _ := store.adminClient.OptValue(kgo.AllowAutoTopicCreation).(bool); create {
		_ = store.Close()
		return nil, fmt.Errorf("%w: external Kafka source '%s': kgo.AllowAutoTopicCreation cannot be set: a source never creates the partner's topic",
			snodra.ErrInvalid, name)
	}
	return &ExternalSource{name: name, topic: topic, group: group, start: cfg.StartAt, store: store}, nil
}

// Name is the source's name.
func (s *ExternalSource) Name() string { return s.name }

// Source is the partner's topic.
func (s *ExternalSource) Source() string { return s.topic }

// Subscription is the consumer group the source reads in.
func (s *ExternalSource) Subscription() string { return s.group }

// Subscribe joins the source's consumer group as one more instance, a new group at StartAt. A failure wraps
// snodra.ErrFailed (the core subscribes again after a backoff); a context that is done is
// returned as-is.
func (s *ExternalSource) Subscribe(ctx context.Context) (snodra.EventSubscription, error) {
	sub, err := s.store.subscribe(ctx, snodra.SubscriptionSpec{Name: s.group, Source: s.topic}, s.start.offset())
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return nil, err
		}
		return nil, fmt.Errorf("%w: subscribing %s to the partner topic %s: %w", snodra.ErrFailed, s.group, s.topic, err)
	}
	return sub, nil
}

// Close releases the source's clients; the subscriptions are left by the core. It is
// idempotent.
func (s *ExternalSource) Close() error { return s.store.Close() }

// String names the source, its topic, its group and its servers, never an option.
func (s *ExternalSource) String() string {
	return fmt.Sprintf("kafka.ExternalSource(name=%s, topic=%s, group=%s, start=%s, bootstrap=%s)", s.name, s.topic, s.group, s.start, s.store.bootstrap)
}
