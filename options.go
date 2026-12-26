package snodra

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"strings"
	"time"

	"github.com/snodra/snodra-messaging-go/internal/hubpb"
	"github.com/snodra/snodra-messaging-go/internal/uuid"
)

// config is what the options set; New validates it.
type config struct {
	service          string
	instance         string
	hubs             []string // host:port, in order, without repeats; or one dns:///name:port
	resolve          resolver // resolves a dns:/// target
	maxConcurrent    int
	maxSubscriptions int // the subscriptions served at once ([MaxSubscriptions])
	loadFactor       uint32
	tags             map[string]string
	logger           *slog.Logger
	codec            PayloadCodec
	timings          timings
	telemetry        Instrumentation // nil: nothing is reported
	noticeCallbacks  []func(Notice)  // the OnNotice callbacks, in order

	defaultTimeout time.Duration    // the sends' timeout when a call chooses none; 0: none
	retry          *RetryPolicy     // the sends' retry policy; nil: no retry
	priorities     map[string]int32 // Request.priority by type when a call chooses none
	// alwaysRouteThroughHub sends every request through a hub, also those of a type this instance
	// handles itself ([AlwaysRouteThroughHub]).
	alwaysRouteThroughHub bool
	// withoutHubs: the app connects to no hub (HubEnabled(false)).
	withoutHubs bool

	// The message store and the event store of the service, both optional: only events need
	// them.
	store      MessageStore
	eventStore EventStore
	// events is the event side's settings: source, relay, consumer and store schema.
	events eventSettings
	// sources are the partners' sources read into local events ([ExternalSource]), in order.
	sources []externalSource

	jwksURL, issuer string // the callers' tokens are verified against them; "": no token is an identity
	rolesClaim      string // where a token's roles are; "": roles
	forwardJWT      bool   // nested requests carry the handled request's authorization header

	// The instance's own credential towards the hubs: one kind (credentials.go, tls.go).
	token                 *secret         // Register.credentials.token; nil: none
	tokenFile             string          // the token's file, read before every connect; wins over token
	tokenSource           TokenSource     // Register.credentials.jwt from it; nil: none
	tls                   *TLSConfig      // TLS to the hubs; nil: plain text
	clientCert, clientKey string          // the client certificate pair (mutual TLS)
	certAtNew             *clientIdentity // the pair the files held when New checked them

	// writeHook, when set (tests), runs before a stream's writer takes each frame from the
	// outbound buffer; ctx ends with the stream.
	writeHook func(ctx context.Context, m *hubpb.ClientMessage)
}

// Format prints the instance's identity and hubs for every verb that reaches a Formatter
// (not %p or %w), never a credential.
func (c config) Format(f fmt.State, _ rune) {
	_, _ = fmt.Fprintf(f, "config{service: %s, instance: %s, hubs: %v}", c.service, c.instance, c.hubs)
}

func defaultConfig() config {
	return config{
		maxConcurrent:    256,
		maxSubscriptions: defaultMaxSubscriptions,
		loadFactor:       100,
		codec:            JSON,
		timings:          defaultTimings(),
		events:           defaultEventSettings(),
		forwardJWT:       true,
		resolve:          lookupTargets,
	}
}

// An Option configures an [App] in [New]. Options apply in order: a later one overrides an
// earlier one, [FromEnv] included.
type Option func(*config) error

// ServiceName is the logical service name the instance registers (Register.service_name), for
// example "orders-service". Required (or SNODRA_SERVICE_NAME with [FromEnv]).
func ServiceName(name string) Option {
	return func(c *config) error {
		c.service = strings.TrimSpace(name)
		return nil
	}
}

// InstanceID is the instance id (Register.instance_id), unique per process, for example a pod
// name. The default is a fresh random UUID.
func InstanceID(id string) Option {
	return func(c *config) error {
		id = strings.TrimSpace(id)
		if id == "" {
			return errors.New("snodra: Instance needs a non-empty id")
		}
		c.instance = id
		return nil
	}
}

// HubAddress is the hubs to connect to: each argument is one "host:port" entry (a "static://"
// prefix is accepted; repeats are dropped), or a single argument is "dns:///name:port" whose
// every address is a hub, resolved again every 30 s (an address that leaves the answer is drained
// and closed, a new one connected). A "host:port" needs a non-empty host (an IPv6 literal in
// brackets) and a port from 1 to 65535; any other form, including another scheme ("http://",
// "https://", "grpc://"), a path or a query, is refused at startup naming HubAddress and
// SNODRA_SERVER_ADDRESS. An address never turns TLS on or off: TLS comes only from
// SNODRA_SERVER_TLS_ENABLED ([TLS], [FromEnv]).
//
// The instance opens one stream to every hub, each with the identical registration, and knows a
// hub by its RegisterAck.hub_id: a second address answering an id already served is closed and
// parked until that hub has no other address. See
// https://snodra.damoreira.com/docs/library-authors/protocol/ (Several hubs). Required (or
// SNODRA_SERVER_ADDRESS with [FromEnv]).
func HubAddress(addresses ...string) Option {
	return func(c *config) error {
		targets, err := parseTargets(addresses)
		if err != nil {
			return err
		}
		c.hubs = targetStrings(targets)
		return nil
	}
}

// targetStrings are the targets as configured.
func targetStrings(targets []target) []string {
	out := make([]string, len(targets))
	for i, t := range targets {
		out[i] = t.String()
	}
	return out
}

// StatusInterval is how often every hub with an acknowledged stream gets an InstanceStatus (the
// hubs it is connected to, its handlers in flight); one also goes out whenever the set of
// acknowledged hubs changes. The default is 5 s, which is what the protocol asks for at most; it
// must be at least 1 ms.
func StatusInterval(d time.Duration) Option {
	return func(c *config) error {
		if d < time.Millisecond {
			return fmt.Errorf("snodra: StatusInterval must be at least 1ms, got %s", DurationText(d))
		}
		c.timings.statusInterval = d
		return nil
	}
}

// MaxConcurrentHandlers is how many handlers the instance runs at once (the permits it offers the
// hubs). The default is 256.
func MaxConcurrentHandlers(n int) Option {
	return func(c *config) error {
		if n < 1 {
			return fmt.Errorf("snodra: MaxConcurrentHandlers must be at least 1 (the hub refuses a Register without permits), got %d", n)
		}
		c.maxConcurrent = n
		return nil
	}
}

// ReconnectBackoff is the wait between two attempts to reach a hub: min, doubling up to max,
// each wait jittered by ±20 % (never above max). A refused Register waits 80 to 100 % of max.
// The default is 500 ms to 5 s. The specification caps max at 5 s and wants at least 1 s after
// a refusal, so keep max between 1.25 s and 5 s; values outside
// that range are accepted.
func ReconnectBackoff(min, max time.Duration) Option {
	return func(c *config) error {
		if err := checkBackoff(min, max, "ReconnectBackoff"); err != nil {
			return err
		}
		c.timings.backoffMin, c.timings.backoffMax = min, max
		return nil
	}
}

// LoadFactor is the instance's relative capacity (Register.load_factor); 0 reads as 100, the
// default.
func LoadFactor(n uint32) Option {
	return func(c *config) error {
		c.loadFactor = n
		return nil
	}
}

// Tags are free labels the instance registers (Register.tags); unkeyed requests prefer
// instances whose tags match more of the sender's.
func Tags(tags map[string]string) Option {
	return func(c *config) error {
		c.tags = maps.Clone(tags)
		return nil
	}
}

// Codec is the payload codec of every handler and send; the default is [JSON]. Every library
// of the suite reads and writes JSON payloads
// (https://snodra.damoreira.com/docs/library-authors/messages/): change it only for a codec that
// writes the same JSON.
func Codec(c PayloadCodec) Option {
	return func(cfg *config) error {
		if c == nil {
			return errors.New("snodra: Codec needs a codec")
		}
		cfg.codec = c
		return nil
	}
}

// RequestTimeout is the timeout of every call ([Send], [ScatterGather], [Stream], [Subscribe])
// that sets none with [Timeout] (sent as Request.timeout_ms; for a [Stream], the longest wait for
// its next part). The default is none (0): the hub applies its per-type override or its default
// request timeout, which is what the protocol asks for.
func RequestTimeout(d time.Duration) Option {
	return func(c *config) error {
		if d < 0 {
			return fmt.Errorf("snodra: RequestTimeout must not be negative, got %s", DurationText(d))
		}
		c.defaultTimeout = d
		return nil
	}
}

// Retry is the retry policy of every call ([Send], [ScatterGather], [Stream],
// [Subscribe]) that sets none with [SendRetry] or [NoRetry]. The default is no retry; [RetryNeverRan]
// is the usual policy.
func Retry(p RetryPolicy) Option {
	return func(c *config) error {
		if err := p.validate(); err != nil {
			return err
		}
		c.retry = &p
		return nil
	}
}

// Priorities are the Request.priority of the sends of each type that set none with [Priority]
// (higher is served first while the target's queue at the hub is not empty); other types send 0.
func Priorities(p map[string]int32) Option {
	return func(c *config) error {
		c.priorities = maps.Clone(p)
		return nil
	}
}

// AlwaysRouteThroughHub, when on, sends every [Send] through a hub, also those of a
// type this instance handles itself (SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB with [FromEnv]). Off,
// the default, a command, or a query that is not [Shared], of a type registered here is answered
// in-process: its handler runs on the caller's goroutine, without a hub, a permit or a handler
// slot (see [Send]). Turn it on where every request must be seen by the hubs (routing-key
// affinity across instances, a conformance or an interoperability test). [ScatterGather], [Stream] and
// [Subscribe] always go through a hub. [New] refuses it on together with HubEnabled(false).
func AlwaysRouteThroughHub(on bool) Option {
	return func(c *config) error {
		c.alwaysRouteThroughHub = on
		return nil
	}
}

// HubEnabled says whether the service connects to hubs (SNODRA_SERVER_ENABLED with [FromEnv]); on
// by default. Off, it runs the service without a hub: it
// needs no hub address, opens no stream and registers nowhere. A [Send] of a type it
// handles itself, a [Shared] query type too, is answered in-process; a command or point query of
// any other type fails at once with NO_HANDLER ([*Error], "no handler for type <type>", never
// retried: no hub will bring an owner), and [ScatterGather], [Stream] and [Subscribe] fail at once as
// never sent ([ErrNeverSent], "the app connects to no hub"), never retried: no hub can take them.
// Its event side
// (relay, processors, sagas, external sources) runs on its stores as with a hub; a saga command
// that none of its handlers takes is given up at once with the reason NO_HANDLER, which no retry
// cures. [App.Ready] never reports ready, as there is no hub to acknowledge the registration.
// Hub settings (addresses, credentials, TLS) are not used, and [New] refuses it together with
// [AlwaysRouteThroughHub] on.
func HubEnabled(on bool) Option {
	return func(c *config) error {
		c.withoutHubs = !on
		return nil
	}
}

// WithStore sets the message store: the service's own database, where the outbox, the
// processed-event markers, the dead letters, the processors' control state, the idempotent calls
// and the sagas live. A store is the add-on of one database ([MessageStore]); the in-memory one is
// [NewMemoryMessageStore]. Events need it; commands, queries and subscription queries do not, and
// a service with only those starts without it. See
// https://snodra.damoreira.com/docs/library-authors/message-store-add-ons/.
func WithStore(store MessageStore) Option {
	return func(c *config) error {
		if store == nil {
			return errors.New("snodra: WithStore needs a message store")
		}
		c.store = store
		return nil
	}
}

// WithEventStore sets the event store: where the relay publishes the service's events and where
// its processors read them ([EventStore]). The in-memory one is [NewMemoryEventStore]. Events need
// it; commands, queries and subscription queries do not, and a service with only those starts
// without it. See https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/.
func WithEventStore(store EventStore) Option {
	return func(c *config) error {
		if store == nil {
			return errors.New("snodra: WithEventStore needs an event store")
		}
		c.eventStore = store
		return nil
	}
}

// EventsSource is the event store's source the service publishes its events to and its processors
// read (SNODRA_EVENTS_SOURCE). The default is [DefaultEventsSource], "snodra.events".
func EventsSource(source string) Option {
	return func(c *config) error {
		source = strings.TrimSpace(source)
		if source == "" {
			return errors.New("snodra: EventsSource needs a non-empty source")
		}
		c.events.source = source
		return nil
	}
}

// OutboxEnabled says whether every instance runs the outbox relay (SNODRA_OUTBOX_ENABLED). On by
// default. Turning it off on every instance stops the service's events being published; turning it
// off on all but one is how a service keeps the order per key of what one instance publishes (see
// https://snodra.damoreira.com/docs/library-authors/message-store-add-ons/#the-rule).
func OutboxEnabled(on bool) Option {
	return func(c *config) error {
		c.events.outboxEnabled = on
		return nil
	}
}

// DeadLetterMode says where a record its processor cannot handle goes (SNODRA_EVENTS_DEAD_LETTER_MODE):
// [DeadLetterModeCollection] (the default: park it in the message store's dead letters),
// [DeadLetterModeEventStore] (publish it to the event store's dead-letter source, which needs an
// event store with [CapabilityNativeDeadLetter]) or [DeadLetterModeLog] (log it and skip it).
func DeadLetterMode(mode string) Option {
	return func(c *config) error {
		mode = strings.ToLower(strings.TrimSpace(mode))
		switch mode {
		case DeadLetterModeCollection, DeadLetterModeEventStore, DeadLetterModeLog:
			c.events.deadLetterMode = mode
			return nil
		default:
			return fmt.Errorf("snodra: DeadLetterMode needs %q, %q or %q, got %q",
				DeadLetterModeCollection, DeadLetterModeEventStore, DeadLetterModeLog, mode)
		}
	}
}

// DeadLetterRetention is how long a letter parked in the message store's dead letters (mode
// [DeadLetterModeCollection]) is kept: its ExpireAt is the park time plus this, and the store's
// retention removes it then, which also unblocks its key (SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS).
// The default is 30 days; it must be at least 1 s.
func DeadLetterRetention(d time.Duration) Option {
	return func(c *config) error {
		if d < time.Second {
			return fmt.Errorf("snodra: DeadLetterRetention must be at least 1s, got %s", DurationText(d))
		}
		c.events.deadLetterRetention = d
		return nil
	}
}

// SubscriptionPrefix is the first part of every event processor's subscription name,
// "<prefix>.<processor>", the default processor included (SNODRA_EVENTS_SUBSCRIPTION_PREFIX); on
// Kafka it is the consumer group. The default is the service name. Changing it on a running
// deployment makes new subscriptions, which start from the earliest position. It must not be
// blank.
func SubscriptionPrefix(prefix string) Option {
	return func(c *config) error {
		prefix = strings.TrimSpace(prefix)
		if prefix == "" {
			return errors.New("snodra: SubscriptionPrefix needs a non-empty prefix")
		}
		c.events.subscriptionPrefix = prefix
		return nil
	}
}

// SagasEnabled turns the sagas on (the default) or off (SNODRA_SAGAS_ENABLED). Off, a saga
// registered with [HandleSaga] is not recorded: no saga stage, dispatch relay or deadline
// scheduler runs, and it needs no store.
func SagasEnabled(on bool) Option {
	return func(c *config) error {
		c.events.sagasDisabled = !on
		return nil
	}
}

// SagasMaxAttempts is the attempts of one saga event, the first included, on a version conflict, a
// start-key duplicate or a handler error, before the event is parked as a saga failure
// (SNODRA_SAGAS_MAX_ATTEMPTS). A handler error is tried at most twice, a quick pause apart, within
// this count. The default is 5; it must be at least 1.
func SagasMaxAttempts(n int) Option {
	return func(c *config) error {
		if n < 1 {
			return fmt.Errorf("snodra: SagasMaxAttempts must be at least 1, got %d", n)
		}
		c.events.sagaAttempts = n
		return nil
	}
}

// SagasRelayConfig is the saga dispatch relay's settings ([SagasRelay]); a zero field keeps its
// default.
type SagasRelayConfig struct {
	// PollInterval is how often the relay looks for sagas with a due entry
	// (SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS, default 500 ms).
	PollInterval time.Duration
	// Lease is how long one relay holds a saga's dispatch order before another instance may take
	// it over (SNODRA_SAGAS_RELAY_LEASE_MS, default 30 s). It is renewed before each entry and,
	// while a command's send runs, every third of it, so it never lapses under a running send;
	// once the relay stops (Shutdown), for 15 s more at most, after which a send still running is
	// abandoned and its lease expires.
	Lease time.Duration
	// InitialBackoff is the wait before a command's second attempt, doubling per attempt
	// (SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS, default 1 s).
	InitialBackoff time.Duration
	// MaxBackoff caps one wait between attempts (SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS, default
	// 5 min).
	MaxBackoff time.Duration
	// SendTimeout is the longest one command send is waited for; one with no answer by then is
	// retried as a transient failure (SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS, default 1 min).
	SendTimeout time.Duration
	// MaxAttempts is the sends of one command, the first included, before it fails as EXHAUSTED,
	// and the deliveries of one failure notice (SNODRA_SAGAS_RELAY_MAX_ATTEMPTS, default 10).
	MaxAttempts int
}

// SagasRelay sets the saga dispatch relay: its poll, lease, backoff, send bound and attempts. A
// zero field keeps its default; a negative one is refused.
func SagasRelay(r SagasRelayConfig) Option {
	return func(c *config) error {
		for _, d := range []struct {
			name  string
			value time.Duration
		}{
			{"PollInterval", r.PollInterval}, {"Lease", r.Lease}, {"InitialBackoff", r.InitialBackoff},
			{"MaxBackoff", r.MaxBackoff}, {"SendTimeout", r.SendTimeout},
		} {
			if d.value < 0 {
				return fmt.Errorf("snodra: SagasRelay: %s must not be negative, got %s", d.name, DurationText(d.value))
			}
		}
		if r.MaxAttempts < 0 {
			return fmt.Errorf("snodra: SagasRelay: MaxAttempts must not be negative, got %d", r.MaxAttempts)
		}
		set := func(target *time.Duration, value time.Duration) {
			if value > 0 {
				*target = value
			}
		}
		set(&c.events.sagaPoll, r.PollInterval)
		set(&c.events.sagaLease, r.Lease)
		set(&c.events.sagaDispatchWait, r.InitialBackoff)
		set(&c.events.sagaDispatchMax, r.MaxBackoff)
		set(&c.events.sagaSendTimeout, r.SendTimeout)
		if r.MaxAttempts > 0 {
			c.events.sagaDispatchTries = r.MaxAttempts
		}
		return nil
	}
}

// Deadlines sets the saga deadline scheduler: how often it looks for due deadlines
// (SNODRA_DEADLINES_POLL_INTERVAL_MS, default 1 s) and how long a claimed deadline stays the
// claiming instance's before it may fire again (SNODRA_DEADLINES_LEASE_MS, default 30 s). A zero
// keeps its default; a negative value is refused.
func Deadlines(pollInterval, lease time.Duration) Option {
	return func(c *config) error {
		if pollInterval < 0 || lease < 0 {
			return fmt.Errorf("snodra: Deadlines: the poll interval and the lease must not be negative, got %s and %s",
				DurationText(pollInterval), DurationText(lease))
		}
		if pollInterval > 0 {
			c.events.deadlinePoll = pollInterval
		}
		if lease > 0 {
			c.events.deadlineLease = lease
		}
		return nil
	}
}

// ExternalCallsLease is how long an idempotent handler's call may stay IN_PROGRESS before its
// outcome counts as unknown (a crash in the middle of the call); it also bounds the record's own
// writes (SNODRA_EXTERNAL_CALLS_LEASE_MS). The default is 5 minutes; it must be positive.
func ExternalCallsLease(d time.Duration) Option {
	return func(c *config) error {
		if d <= 0 {
			return fmt.Errorf("snodra: ExternalCallsLease must be positive, got %s", DurationText(d))
		}
		c.events.externalLease = d
		return nil
	}
}

// ConsumerEnabled says whether the instances read their event processors' subscriptions
// (SNODRA_EVENTS_CONSUMER_ENABLED). On by default; a tool that only publishes turns it off.
func ConsumerEnabled(on bool) Option {
	return func(c *config) error {
		c.events.consumerEnabled = on
		return nil
	}
}

// subscriptionPrefix is the first part of every processor's subscription name: the configured
// prefix, else the service name.
func (c *config) subscriptionPrefix() string {
	if c.events.subscriptionPrefix != "" {
		return c.events.subscriptionPrefix
	}
	return c.service
}

// withEventSettings replaces the event side's settings (tests).
func withEventSettings(settings eventSettings) Option {
	return func(c *config) error {
		c.events = settings
		return nil
	}
}

// withWriteHook sets the writer's hook (tests).
func withWriteHook(h func(ctx context.Context, m *hubpb.ClientMessage)) Option {
	return func(c *config) error {
		c.writeHook = h
		return nil
	}
}

// Logger is where the library logs; the default is [slog.Default].
func Logger(l *slog.Logger) Option {
	return func(c *config) error {
		c.logger = l
		return nil
	}
}

// checkBackoff refuses what cannot work: a minimum of 0 or less, a maximum below the minimum.
func checkBackoff(min, max time.Duration, setting string) error {
	if min <= 0 {
		return fmt.Errorf("snodra: the reconnect backoff minimum (%s) must be positive, got %s", setting, DurationText(min))
	}
	if max < min {
		return fmt.Errorf("snodra: the reconnect backoff maximum (%s, %s) must not be below its minimum (%s)", setting, DurationText(max), DurationText(min))
	}
	return nil
}

// validate checks the settings once every option applied, and fills the defaults that depend
// on nothing else.
func (c *config) validate() error {
	if c.service == "" {
		return errors.New("snodra: no service name: set it with Service or SNODRA_SERVICE_NAME")
	}
	if len(c.hubs) == 0 && !c.withoutHubs {
		return errors.New("snodra: no hub: set it with HubAddress or SNODRA_SERVER_ADDRESS")
	}
	if c.withoutHubs && c.alwaysRouteThroughHub {
		return errors.New("snodra: a service without a hub (HubDisabled, SNODRA_SERVER_ENABLED=false) cannot route " +
			"every request through a hub (AlwaysRouteThroughHub, SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB=true): turn one off")
	}
	if c.maxConcurrent > math.MaxUint32 {
		return fmt.Errorf("snodra: MaxConcurrentHandlers %d is too large", c.maxConcurrent)
	}
	if err := checkBackoff(c.timings.backoffMin, c.timings.backoffMax,
		"ReconnectBackoff, SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS / SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS"); err != nil {
		return err
	}
	if c.jwksURL != "" && c.issuer == "" {
		return errors.New("snodra: the issuer is required with the JWKS URL: set it with JWKS or SNODRA_ISSUER")
	}
	if c.instance == "" {
		c.instance = uuid.New()
	}
	if c.logger == nil {
		c.logger = slog.Default()
	}
	if err := c.validateEvents(); err != nil {
		return err
	}
	if len(c.sources) > 0 && c.store == nil {
		return fmt.Errorf("snodra: the external source '%s' needs a message store, which keeps its markers: set one with WithStore", c.sources[0].name)
	}
	return c.validateCredentials()
}

// validateEvents checks the event side's settings: a source, a poll interval, a batch, the
// attempts, and a lease longer than one send (a batch stops a send timeout before its lease ends,
// so an entry is never claimable by another instance while this one still sends it).
func (c *config) validateEvents() error {
	if strings.TrimSpace(c.events.source) == "" {
		return errors.New("snodra: no events source: set it with EventsSource or SNODRA_EVENTS_SOURCE")
	}
	if c.events.poll < time.Millisecond {
		return fmt.Errorf("snodra: the outbox poll interval must be at least 1ms, got %s", DurationText(c.events.poll))
	}
	if c.events.batch < 1 {
		return fmt.Errorf("snodra: the outbox batch size must be at least 1, got %d", c.events.batch)
	}
	if c.events.outboxAttempts < 1 {
		return fmt.Errorf("snodra: the outbox must try an entry at least once, got %d", c.events.outboxAttempts)
	}
	if c.events.sendTimeout < time.Millisecond {
		return fmt.Errorf("snodra: the outbox send timeout must be at least 1ms, got %s", DurationText(c.events.sendTimeout))
	}
	if c.events.lease <= c.events.sendTimeout {
		return fmt.Errorf("snodra: the outbox lease (%s, SNODRA_OUTBOX_LEASE_MS) must be longer than a send (%s)",
			DurationText(c.events.lease), DurationText(c.events.sendTimeout))
	}
	if c.events.consumerTries < 1 {
		return fmt.Errorf("snodra: the consumer must try a record at least once, got %d", c.events.consumerTries)
	}
	if c.events.consumerBackoff < 0 {
		return fmt.Errorf("snodra: the consumer's backoff must not be negative, got %s", DurationText(c.events.consumerBackoff))
	}
	if c.events.resubscribeMin < time.Millisecond || c.events.resubscribeMax < c.events.resubscribeMin {
		return fmt.Errorf("snodra: the re-subscribe backoff must be at least 1ms and not above its maximum (got %s and %s)",
			DurationText(c.events.resubscribeMin), DurationText(c.events.resubscribeMax))
	}
	switch c.events.deadLetterMode {
	case DeadLetterModeCollection, DeadLetterModeLog:
	case DeadLetterModeEventStore:
		// The mode sends a record to the event store's dead-letter source: without a store that
		// declares it, no configuration can silently lose the record.
		if c.eventStore == nil {
			return fmt.Errorf("snodra: the event-store dead-letter mode needs an event store with the capability %s", CapabilityNativeDeadLetter)
		}
		if !Supports(c.eventStore, CapabilityNativeDeadLetter) {
			return fmt.Errorf("snodra: the event-store dead-letter mode needs an event store with the capability %s: %s lacks it",
				CapabilityNativeDeadLetter, c.eventStore.Name())
		}
	default:
		return fmt.Errorf("snodra: an unknown dead-letter mode %q (collection, event-store or log)",
			c.events.deadLetterMode)
	}
	if c.events.deadLetterRetention < time.Second {
		return fmt.Errorf("snodra: the dead-letter retention must be at least 1s, got %s",
			DurationText(c.events.deadLetterRetention))
	}
	if err := c.validateSagaSettings(); err != nil {
		return err
	}
	if c.events.sleep == nil {
		c.events.sleep = sleepCtx
	}
	return nil
}

// validateSagaSettings checks the settings of the sagas, the relay, the deadlines and the
// idempotent calls: every interval, lease and bound positive, every count at least 1, a backoff not
// negative.
func (c *config) validateSagaSettings() error {
	e := c.events
	if e.sagaAttempts < 1 || e.sagaDispatchTries < 1 {
		return fmt.Errorf("snodra: the saga attempts and the relay's attempts must be at least 1, got %d and %d",
			e.sagaAttempts, e.sagaDispatchTries)
	}
	for _, d := range []struct {
		name  string
		value time.Duration
	}{
		{"the saga relay's poll interval", e.sagaPoll}, {"the saga relay's lease", e.sagaLease},
		{"the saga relay's send timeout", e.sagaSendTimeout}, {"the deadline poll interval", e.deadlinePoll},
		{"the deadline lease", e.deadlineLease}, {"the external-call lease", e.externalLease},
	} {
		if d.value <= 0 {
			return fmt.Errorf("snodra: %s must be positive, got %s", d.name, DurationText(d.value))
		}
	}
	if e.sagaLease <= minLeaseRenewal {
		return fmt.Errorf("snodra: the saga relay's lease (SagasRelay, SNODRA_SAGAS_RELAY_LEASE_MS) must be longer than the heartbeat floor (%s), was %s: "+
			"the heartbeat renews it every max(lease / 3, %s), so a shorter lease would lapse before its first renewal",
			DurationText(minLeaseRenewal), DurationText(e.sagaLease), DurationText(minLeaseRenewal))
	}
	if reporter, ok := c.store.(RetentionReporter); ok {
		retentions := reporter.Retentions()
		for _, pair := range []struct {
			retention, lease         time.Duration
			retentionName, leaseName string
		}{
			{retentions.ExternalCalls, e.externalLease, "SNODRA_EXTERNAL_CALLS_RETENTION_MS", "SNODRA_EXTERNAL_CALLS_LEASE_MS"},
			{retentions.SagasDispatch, e.sagaLease, "SNODRA_SAGAS_DISPATCH_RETENTION_MS", "SNODRA_SAGAS_RELAY_LEASE_MS"},
		} {
			if pair.retention > 0 && pair.retention <= pair.lease {
				return fmt.Errorf("snodra: %s must be longer than %s: %s is not longer than %s", pair.retentionName,
					pair.leaseName, DurationText(pair.retention), DurationText(pair.lease))
			}
		}
	}
	if e.sagaDispatchWait < 0 || e.sagaDispatchMax < 0 {
		return fmt.Errorf("snodra: the saga relay's backoffs must not be negative, got %s and %s",
			DurationText(e.sagaDispatchWait), DurationText(e.sagaDispatchMax))
	}
	return nil
}

// validateCredentials checks the instance's credential towards the hubs: one kind, a token file
// that holds a token, a token source's settings, a CA file that holds a certificate, and a
// client certificate pair the hub would accept now.
func (c *config) validateCredentials() error {
	var kinds []string
	switch {
	case c.tokenFile != "":
		kinds = append(kinds, "a static token (TokenFile, SNODRA_SERVER_TOKEN_FILE)")
	case c.token != nil:
		kinds = append(kinds, "a static token (Token, SNODRA_SERVER_TOKEN)")
	}
	if c.tokenSource != nil {
		kinds = append(kinds, "a JWT (JWT, SNODRA_SERVER_OAUTH2_TOKEN_URI)")
	}
	if c.clientCert != "" || c.clientKey != "" {
		kinds = append(kinds, "a client certificate (ClientCertificate, SNODRA_SERVER_TLS_CLIENT_CERT_FILE)")
	}
	if len(kinds) > 1 {
		return fmt.Errorf("snodra: %s and %s are both set: use one credential", kinds[0], kinds[1])
	}
	if c.tokenFile != "" {
		tok, err := readTokenFile(c.tokenFile)
		if err != nil {
			return fmt.Errorf("snodra: the token file (TokenFile, SNODRA_SERVER_TOKEN_FILE) '%s' cannot be read: %w", c.tokenFile, err)
		}
		if tok == "" {
			return fmt.Errorf("snodra: the token file (TokenFile, SNODRA_SERVER_TOKEN_FILE) '%s' is empty", c.tokenFile)
		}
	}
	if cc, ok := c.tokenSource.(*clientCredentials); ok {
		checked, err := cc.prepared(c.service)
		if err != nil {
			return err
		}
		if checked.plainHTTPOverANetwork() {
			c.logger.Warn("the OAuth2 token endpoint is plain http over a routed network: the client secret and the tokens travel unencrypted; use https")
		}
		c.tokenSource = checked
	}
	if c.clientCert != "" || c.clientKey != "" {
		if c.clientCert == "" || c.clientKey == "" {
			return errors.New("snodra: a client certificate needs both files (ClientCertificate, SNODRA_SERVER_TLS_CLIENT_CERT_FILE and SNODRA_SERVER_TLS_CLIENT_KEY_FILE)")
		}
		if c.tls == nil {
			c.tls = &TLSConfig{} // a client certificate implies TLS
		}
		id, err := loadClientIdentity(c.clientCert, c.clientKey, c.service)
		if err == nil {
			err = id.validAt(time.Now())
		}
		if err != nil {
			return fmt.Errorf("snodra: %w", err)
		}
		c.certAtNew = id
	}
	if c.tls != nil && c.tls.CAFile != "" {
		if _, err := readCAFile(c.tls.CAFile); err != nil {
			return fmt.Errorf("snodra: the hub CA file (TLSConfig.CAFile, SNODRA_SERVER_TLS_CA_FILE) '%s' %w", c.tls.CAFile, err)
		}
	}
	return nil
}
