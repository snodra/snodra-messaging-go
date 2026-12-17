package snodra

import (
	"errors"
	"fmt"
	"math"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/snodra/snodra-messaging-go/env"
)

// defaultHubAddress is the hub of SNODRA_SERVER_ADDRESS when the variable is not set.
const defaultHubAddress = "static://snodra-server:7000"

// decimalPattern is the shared number format: a decimal number with an optional sign, fraction
// and exponent; no hexadecimal, binary, underscores, NaN or infinity.
var decimalPattern = regexp.MustCompile(`^[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?$`)

// parseDecimal reads a decimal number, refusing what strconv.ParseFloat alone would accept
// (hexadecimal floats, underscores, NaN and infinity) and overflow to infinity.
func parseDecimal(text string) (float64, bool) {
	if !decimalPattern.MatchString(text) {
		return 0, false
	}
	f, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	return f, true
}

// oldVariables are the old and removed names every Snodra library refuses at startup, each with
// its replacement (https://snodra.damoreira.com/docs/library-authors/configuration/#old-names).
// None is read, not even as a fallback, whatever the new name holds: one still set fails
// [FromEnv] naming it and its replacement. The Kafka and SQL ones belong to the add-ons; the core
// refuses them too, so a service on any add-on finds out.
var oldVariables = []env.Rename{
	{Old: "SNODRA_RECONNECT_BACKOFF_MIN_MS", New: "SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS"},
	{Old: "SNODRA_RECONNECT_BACKOFF_MAX_MS", New: "SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS"},
	{Old: "SNODRA_MAX_CONCURRENT_HANDLERS", New: "SNODRA_SERVER_MAX_CONCURRENT_HANDLERS"},
	{Old: "SNODRA_SERVER_TLS", New: "SNODRA_SERVER_TLS_ENABLED"},
	{Old: "SNODRA_SERVER_TLS_CA", New: "SNODRA_SERVER_TLS_CA_FILE"},
	{Old: "SNODRA_SERVER_TLS_CLIENT_CERT", New: "SNODRA_SERVER_TLS_CLIENT_CERT_FILE"},
	{Old: "SNODRA_SERVER_TLS_CLIENT_KEY", New: "SNODRA_SERVER_TLS_CLIENT_KEY_FILE"},
	{Old: "SNODRA_SERVER_OAUTH2_CA", New: "SNODRA_SERVER_OAUTH2_CA_FILE"},
	{Old: "SNODRA_CONSUMER_ENABLED", New: "SNODRA_EVENTS_CONSUMER_ENABLED"},
	{Old: "SNODRA_CONSUMER_MAX_ATTEMPTS", New: "SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS"},
	{Old: "SNODRA_FORWARD_JWT", New: "SNODRA_SECURITY_FORWARD_JWT"},
	{Old: "SNODRA_KAFKA_BOOTSTRAP", New: "SNODRA_KAFKA_BOOTSTRAP_SERVERS"},
	{Old: "SNODRA_STORE_SQL_DRIVER", New: "SNODRA_STORE_SQL_DIALECT"},
	{Old: "SNODRA_KAFKA_TOPIC", New: "SNODRA_EVENTS_SOURCE"},
	{Old: "SNODRA_KAFKA_DEAD_LETTER_MODE", New: "SNODRA_EVENTS_DEAD_LETTER_MODE"},
	{Old: "SNODRA_KAFKA_DEAD_LETTER_RETENTION_MS", New: "SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS"},
}

// FromEnv reads the settings from the environment, by the names, formats and defaults every
// Snodra library shares (https://snodra.damoreira.com/docs/library-authors/configuration/). A
// variable that is not set, or blank, changes nothing; a later option overrides what FromEnv set.
//
// A boolean is true/false, on/off, yes/no or 1/0, in any case. A duration is <NAME>_MS (whole
// milliseconds) or its unit form <NAME> (an integer and ms, s, m, h or d: SNODRA_OUTBOX_LEASE=2m),
// never both, even when they agree. A map is "key=value,key=value".
//
//   - SNODRA_SERVICE_NAME: [ServiceName]
//   - SNODRA_INSTANCE_ID: [InstanceID] (default: a fresh random UUID)
//   - SNODRA_SERVER_ADDRESS: [HubAddress], a comma-separated list of host:port ("static://" optional;
//     an IPv6 literal in brackets), or one dns:///name:port (default "static://snodra-server:7000"
//     when no hub is configured yet)
//   - SNODRA_SERVER_ENABLED: [HubEnabled] (default true)
//   - SNODRA_SERVER_STATUS_INTERVAL_MS: [StatusInterval], at least 1 ms (default 5 s)
//   - SNODRA_SERVER_MAX_CONCURRENT_HANDLERS: [MaxConcurrentHandlers] (default 256)
//   - SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS, SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS:
//     [ReconnectBackoff] (default 500 ms and 5 s)
//   - SNODRA_SERVER_LOAD_FACTOR: [LoadFactor] (default 100)
//   - SNODRA_SERVER_TAGS: [Tags]
//   - SNODRA_SERVER_REQUEST_TIMEOUT_MS: [RequestTimeout] (0, the default: none)
//   - SNODRA_SERVER_PRIORITIES: [Priorities] as "type=n,type=n"
//   - SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS: [StreamCreditTimeout], at least 1 ms (default
//     10 minutes)
//   - SNODRA_SERVER_MAX_SUBSCRIPTIONS: [MaxSubscriptions], at least 1 (default 1024)
//   - SNODRA_SERVER_RETRY_ENABLED: true sets [Retry] to the policy of
//     SNODRA_SERVER_RETRY_MAX_ATTEMPTS (default 3, at least 1),
//     SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS (100 ms), SNODRA_SERVER_RETRY_MULTIPLIER (2, a finite
//     decimal number of at least 1) and SNODRA_SERVER_RETRY_MAX_BACKOFF_MS (2 s); default false. The
//     policy variables are checked even when retry is off.
//   - SNODRA_JWKS_URL, SNODRA_ISSUER: [JWKS] (the issuer is required with the URL; without a URL
//     no token is an identity, and a guarded handler cannot be registered)
//   - SNODRA_SECURITY_ROLES_CLAIM: [RolesClaim] (default "roles")
//   - SNODRA_SECURITY_FORWARD_JWT: [ForwardJWT] (default true)
//   - SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB: [AlwaysRouteThroughHub] (default false); true with
//     SNODRA_SERVER_ENABLED=false is refused
//   - SNODRA_SERVER_TOKEN, SNODRA_SERVER_TOKEN_FILE: [Token], [TokenFile]
//   - SNODRA_SERVER_OAUTH2_TOKEN_URI: [JWT] with [NewClientCredentials], from
//     SNODRA_SERVER_OAUTH2_CLIENT_ID (default the service name), SNODRA_SERVER_OAUTH2_CLIENT_SECRET
//     or SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE, SNODRA_SERVER_OAUTH2_SCOPE and
//     SNODRA_SERVER_OAUTH2_CA_FILE; the other SNODRA_SERVER_OAUTH2_* variables need the token URI
//   - SNODRA_SERVER_TLS_ENABLED: true sets [TLS] with SNODRA_SERVER_TLS_CA_FILE and
//     SNODRA_SERVER_TLS_SERVER_NAME (which need it); default false
//   - SNODRA_SERVER_TLS_CLIENT_CERT_FILE, SNODRA_SERVER_TLS_CLIENT_KEY_FILE: [ClientCertificate],
//     which implies TLS (an error with SNODRA_SERVER_TLS_ENABLED=false)
//   - SNODRA_EVENTS_SOURCE: [EventsSource] (default "snodra.events")
//   - SNODRA_OUTBOX_ENABLED: [OutboxEnabled] (default true)
//   - SNODRA_OUTBOX_POLL_INTERVAL_MS, SNODRA_OUTBOX_BATCH_SIZE, SNODRA_OUTBOX_MAX_ATTEMPTS,
//     SNODRA_OUTBOX_LEASE_MS: the relay's poll interval (200 ms), batch size (100), sends of one
//     entry (10) and claim lease (2 min); the lease must be longer than a send (45 s)
//   - SNODRA_EVENTS_CONSUMER_ENABLED: [ConsumerEnabled] (default true)
//   - SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS: the handler invocations per record, the first included
//     (default 5)
//   - SNODRA_EVENTS_DEAD_LETTER_MODE: [DeadLetterMode], collection (the default), event-store or
//     log; the old value topic is refused, naming event-store
//   - SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS: [DeadLetterRetention], at least 1 s (default 30
//     days)
//   - SNODRA_EVENTS_SUBSCRIPTION_PREFIX: [SubscriptionPrefix] (default the service name)
//   - SNODRA_STORE_INIT_SCHEMA: whether Start prepares the message store's schema, true (the
//     default) or false when the service applies it itself
//   - SNODRA_SAGAS_ENABLED: [SagasEnabled] (default true)
//   - SNODRA_SAGAS_MAX_ATTEMPTS: [SagasMaxAttempts], at least 1 (default 5)
//   - SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS, SNODRA_SAGAS_RELAY_LEASE_MS,
//     SNODRA_SAGAS_RELAY_MAX_ATTEMPTS, SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS,
//     SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS, SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS: [SagasRelay] (500 ms,
//     30 s, 10, 1 s, 5 min and 1 min); the backoffs may be 0, the lease must be longer than
//     10 ms (the heartbeat floor), the rest must be at least 1
//   - SNODRA_DEADLINES_POLL_INTERVAL_MS, SNODRA_DEADLINES_LEASE_MS: [Deadlines], at least
//     1 ms (default 1 s and 30 s)
//   - SNODRA_EXTERNAL_CALLS_LEASE_MS: [ExternalCallsLease], at least 1 ms (default 5 minutes)
//
// The retentions of the outbox, the markers, the sagas, the deadlines and the external calls are
// the message store's: its add-on's FromEnv reads them.
//
// Refused, failing [New] naming the variables: an old name
// (https://snodra.damoreira.com/docs/library-authors/configuration/#old-names) set, alone or with
// its new name; a duration set in both forms; a value that does not parse. The credential kinds
// (token, JWT, client certificate) exclude each other.
func FromEnv() Option {
	return func(c *config) error { return c.applyEnv(os.Getenv) }
}

// fromEnvError is a refusal of FromEnv, prefixed as every error of the library.
func fromEnvError(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("snodra: %w", err)
}

// reader reads the shared variables through one lookup, naming the variable in every error.
type reader struct{ get env.Lookup }

func (r reader) value(name string) (string, bool) { return env.Value(r.get, name) }

// flag sets *target from the boolean name when it is set.
func (r reader) flag(name string, target *bool) error {
	v, ok, err := env.Flag(r.get, name)
	if ok {
		*target = v
	}
	return fromEnvError(err)
}

// duration sets *target from the duration name (an _MS name, or its unit form) when it is set:
// at least min.
func (r reader) duration(name string, min time.Duration, target *time.Duration) error {
	d, ok, err := env.Duration(r.get, name)
	if err != nil || !ok {
		return fromEnvError(err)
	}
	if d < min {
		return fmt.Errorf("snodra: %s must be at least %s, got %s", name, DurationText(min), DurationText(d))
	}
	*target = d
	return nil
}

// count sets *target from the integer name when it is set: at least min, at most limit.
func (r reader) count(name string, min, limit int64, target *int) error {
	n, ok, err := env.Integer(r.get, name, limit)
	if err != nil || !ok {
		return fromEnvError(err)
	}
	if n < min {
		return fmt.Errorf("snodra: %s must be at least %d, got %d", name, min, n)
	}
	*target = int(n)
	return nil
}

func (c *config) applyEnv(getenv func(string) string) error {
	if err := env.RefuseOldNames(getenv, oldVariables); err != nil {
		return fromEnvError(err)
	}
	r := reader{get: getenv}
	if v, ok := r.value("SNODRA_SERVICE_NAME"); ok {
		c.service = v
	}
	if v, ok := r.value("SNODRA_INSTANCE_ID"); ok {
		c.instance = v
	}
	address, ok := r.value("SNODRA_SERVER_ADDRESS")
	if !ok && len(c.hubs) == 0 {
		address, ok = defaultHubAddress, true
	}
	if ok {
		var entries []string
		for _, e := range strings.Split(address, ",") {
			if e = strings.TrimSpace(e); e != "" {
				entries = append(entries, e)
			}
		}
		targets, err := parseTargets(entries)
		if err != nil {
			return err
		}
		c.hubs = targetStrings(targets)
	}
	if err := r.count("SNODRA_SERVER_MAX_CONCURRENT_HANDLERS", 1, math.MaxUint32, &c.maxConcurrent); err != nil {
		return err
	}
	if err := r.duration("SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS", 0, &c.timings.backoffMin); err != nil {
		return err
	}
	if err := r.duration("SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS", 0, &c.timings.backoffMax); err != nil {
		return err
	}
	if n, ok, err := env.Integer(getenv, "SNODRA_SERVER_LOAD_FACTOR", math.MaxUint32); err != nil {
		return fromEnvError(err)
	} else if ok {
		c.loadFactor = uint32(n)
	}
	if v, ok := r.value("SNODRA_SERVER_TAGS"); ok {
		tags, err := env.Map("SNODRA_SERVER_TAGS", v)
		if err != nil {
			return fromEnvError(err)
		}
		c.tags = tags
	}
	for _, apply := range []func(reader) error{
		c.applySecurityEnv, c.applyCredentialsEnv, c.applyEventsEnv, c.applySagasEnv, c.applySendEnv,
	} {
		if err := apply(r); err != nil {
			return err
		}
	}
	return nil
}

// applySagasEnv reads the settings of the sagas, their relay, the deadlines and the idempotent
// calls.
func (c *config) applySagasEnv(r reader) error {
	enabled := !c.events.sagasDisabled
	if err := r.flag("SNODRA_SAGAS_ENABLED", &enabled); err != nil {
		return err
	}
	c.events.sagasDisabled = !enabled
	for _, count := range []struct {
		name   string
		target *int
	}{
		{"SNODRA_SAGAS_MAX_ATTEMPTS", &c.events.sagaAttempts},
		{"SNODRA_SAGAS_RELAY_MAX_ATTEMPTS", &c.events.sagaDispatchTries},
	} {
		if err := r.count(count.name, 1, math.MaxInt32, count.target); err != nil {
			return err
		}
	}
	for _, d := range []struct {
		name   string
		target *time.Duration
		min    time.Duration
	}{
		{"SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS", &c.events.sagaPoll, time.Millisecond},
		{"SNODRA_SAGAS_RELAY_LEASE_MS", &c.events.sagaLease, time.Millisecond},
		{"SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS", &c.events.sagaDispatchWait, 0},
		{"SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS", &c.events.sagaDispatchMax, 0},
		{"SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS", &c.events.sagaSendTimeout, time.Millisecond},
		{"SNODRA_DEADLINES_POLL_INTERVAL_MS", &c.events.deadlinePoll, time.Millisecond},
		{"SNODRA_DEADLINES_LEASE_MS", &c.events.deadlineLease, time.Millisecond},
		{"SNODRA_EXTERNAL_CALLS_LEASE_MS", &c.events.externalLease, time.Millisecond},
	} {
		if err := r.duration(d.name, d.min, d.target); err != nil {
			return err
		}
	}
	return nil
}

// applyEventsEnv reads the event side's settings: the source, the relay and the consumer.
func (c *config) applyEventsEnv(r reader) error {
	if v, ok := r.value("SNODRA_EVENTS_SOURCE"); ok {
		c.events.source = v
	}
	for _, f := range []struct {
		name   string
		target *bool
	}{
		{"SNODRA_OUTBOX_ENABLED", &c.events.outboxEnabled},
		{"SNODRA_EVENTS_CONSUMER_ENABLED", &c.events.consumerEnabled},
		{"SNODRA_STORE_INIT_SCHEMA", &c.events.storeInitSchema},
	} {
		if err := r.flag(f.name, f.target); err != nil {
			return err
		}
	}
	if v, ok := r.value("SNODRA_EVENTS_DEAD_LETTER_MODE"); ok {
		mode := strings.ToLower(v)
		switch mode {
		case DeadLetterModeCollection, DeadLetterModeEventStore, DeadLetterModeLog:
			c.events.deadLetterMode = mode
		case "topic":
			return fmt.Errorf("snodra: SNODRA_EVENTS_DEAD_LETTER_MODE=topic was removed, use %s", DeadLetterModeEventStore)
		default:
			return fmt.Errorf("snodra: SNODRA_EVENTS_DEAD_LETTER_MODE is %q: one of %s, %s, %s",
				v, DeadLetterModeCollection, DeadLetterModeEventStore, DeadLetterModeLog)
		}
	}
	if err := r.duration("SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS", time.Second, &c.events.deadLetterRetention); err != nil {
		return err
	}
	if v, ok := r.value("SNODRA_EVENTS_SUBSCRIPTION_PREFIX"); ok {
		c.events.subscriptionPrefix = v
	}
	if err := r.duration("SNODRA_OUTBOX_POLL_INTERVAL_MS", time.Millisecond, &c.events.poll); err != nil {
		return err
	}
	if err := r.count("SNODRA_OUTBOX_BATCH_SIZE", 1, math.MaxInt32, &c.events.batch); err != nil {
		return err
	}
	if err := r.count("SNODRA_OUTBOX_MAX_ATTEMPTS", 1, math.MaxInt32, &c.events.outboxAttempts); err != nil {
		return err
	}
	if err := r.duration("SNODRA_OUTBOX_LEASE_MS", 0, &c.events.lease); err != nil {
		return err
	}
	return r.count("SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS", 1, math.MaxInt32, &c.events.consumerTries)
}

// applyCredentialsEnv reads the instance's credential towards the hubs.
func (c *config) applyCredentialsEnv(r reader) error {
	if v, ok := r.value("SNODRA_SERVER_TOKEN"); ok {
		c.token = newSecret(v)
	}
	if v, ok := r.value("SNODRA_SERVER_TOKEN_FILE"); ok {
		c.tokenFile = v
	}
	tlsFlag, tlsSet, err := env.Flag(r.get, "SNODRA_SERVER_TLS_ENABLED")
	if err != nil {
		return fromEnvError(err)
	}
	ca, hasCA := r.value("SNODRA_SERVER_TLS_CA_FILE")
	name, hasName := r.value("SNODRA_SERVER_TLS_SERVER_NAME")
	cert, hasCert := r.value("SNODRA_SERVER_TLS_CLIENT_CERT_FILE")
	key, hasKey := r.value("SNODRA_SERVER_TLS_CLIENT_KEY_FILE")
	clientCert := hasCert || hasKey
	switch {
	case clientCert && tlsSet && !tlsFlag:
		return errors.New("snodra: SNODRA_SERVER_TLS_CLIENT_CERT_FILE and SNODRA_SERVER_TLS_CLIENT_KEY_FILE need TLS, but SNODRA_SERVER_TLS_ENABLED=false")
	case tlsFlag || clientCert:
		c.tls = &TLSConfig{CAFile: ca, ServerName: name}
		if clientCert {
			c.clientCert, c.clientKey = cert, key
		}
	case hasCA || hasName:
		return errors.New("snodra: SNODRA_SERVER_TLS_CA_FILE and SNODRA_SERVER_TLS_SERVER_NAME need SNODRA_SERVER_TLS_ENABLED=true")
	}
	id, hasID := r.value("SNODRA_SERVER_OAUTH2_CLIENT_ID")
	sec, hasSecret := r.value("SNODRA_SERVER_OAUTH2_CLIENT_SECRET")
	secFile, hasSecretFile := r.value("SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE")
	scope, hasScope := r.value("SNODRA_SERVER_OAUTH2_SCOPE")
	oauthCA, hasOAuthCA := r.value("SNODRA_SERVER_OAUTH2_CA_FILE")
	uri, hasURI := r.value("SNODRA_SERVER_OAUTH2_TOKEN_URI")
	switch {
	case hasURI:
		if !hasID {
			id = c.service // "" here: New fills it with the service name
		}
		c.tokenSource = NewClientCredentials(ClientCredentials{
			TokenURL: uri, ClientID: id, ClientSecret: sec, ClientSecretFile: secFile, Scope: scope, CAFile: oauthCA,
		})
	case hasID || hasSecret || hasSecretFile || hasScope || hasOAuthCA:
		return errors.New("snodra: the SNODRA_SERVER_OAUTH2_* variables need SNODRA_SERVER_OAUTH2_TOKEN_URI")
	}
	return nil
}

// applySecurityEnv reads the settings of the callers' tokens and the hub mode.
func (c *config) applySecurityEnv(r reader) error {
	if v, ok := r.value("SNODRA_JWKS_URL"); ok {
		c.jwksURL = v
	}
	if v, ok := r.value("SNODRA_ISSUER"); ok {
		c.issuer = v
	}
	if v, ok := r.value("SNODRA_SECURITY_ROLES_CLAIM"); ok {
		c.rolesClaim = v
	}
	if err := r.flag("SNODRA_SECURITY_FORWARD_JWT", &c.forwardJWT); err != nil {
		return err
	}
	enabled := !c.withoutHubs
	if err := r.flag("SNODRA_SERVER_ENABLED", &enabled); err != nil {
		return err
	}
	c.withoutHubs = !enabled
	return r.flag("SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB", &c.alwaysRouteThroughHub)
}

// applySendEnv reads the sends' settings.
func (c *config) applySendEnv(r reader) error {
	if err := r.duration("SNODRA_SERVER_REQUEST_TIMEOUT_MS", 0, &c.defaultTimeout); err != nil {
		return err
	}
	if v, ok := r.value("SNODRA_SERVER_PRIORITIES"); ok {
		pairs, err := env.Map("SNODRA_SERVER_PRIORITIES", v)
		if err != nil {
			return fromEnvError(err)
		}
		c.priorities = map[string]int32{}
		for k, val := range pairs {
			n, err := strconv.ParseInt(val, 10, 32)
			if err != nil {
				return fmt.Errorf("snodra: SNODRA_SERVER_PRIORITIES: the priority of %q must be an integer, got %q", k, val)
			}
			c.priorities[k] = int32(n)
		}
	}
	if err := r.count("SNODRA_SERVER_MAX_SUBSCRIPTIONS", 1, math.MaxInt32, &c.maxSubscriptions); err != nil {
		return err
	}
	if err := r.duration("SNODRA_SERVER_STATUS_INTERVAL_MS", time.Millisecond, &c.timings.statusInterval); err != nil {
		return err
	}
	if err := r.duration("SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS", time.Millisecond, &c.timings.creditWait); err != nil {
		return err
	}
	enabled := false
	if err := r.flag("SNODRA_SERVER_RETRY_ENABLED", &enabled); err != nil {
		return err
	}
	p := RetryNeverRan
	if n, ok, err := env.Integer(r.get, "SNODRA_SERVER_RETRY_MAX_ATTEMPTS", math.MaxInt32); err != nil {
		return fromEnvError(err)
	} else if ok {
		if n < 1 {
			return fmt.Errorf("snodra: SNODRA_SERVER_RETRY_MAX_ATTEMPTS must be at least 1 (1 = no retry), got %d", n)
		}
		p.MaxAttempts = int(n)
	}
	if err := r.duration("SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS", 0, &p.InitialBackoff); err != nil {
		return err
	}
	if v, ok := r.value("SNODRA_SERVER_RETRY_MULTIPLIER"); ok {
		f, valid := parseDecimal(v)
		if !valid || f < 1 {
			return fmt.Errorf("snodra: SNODRA_SERVER_RETRY_MULTIPLIER must be a finite decimal number of at least 1, got %q", v)
		}
		p.Multiplier = f
	}
	if err := r.duration("SNODRA_SERVER_RETRY_MAX_BACKOFF_MS", 0, &p.MaxBackoff); err != nil {
		return err
	}
	if enabled {
		c.retry = &p
	}
	return nil
}
