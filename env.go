package snodra

import (
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
)

// defaultHubAddress is the hub of SNODRA_SERVER_ADDRESS when the variable is not set.
const defaultHubAddress = "static://snodra-server:7000"

// FromEnv reads the settings from the environment. A variable that is not set, or blank,
// changes nothing; a later option overrides what FromEnv set.
//
//   - SNODRA_SERVICE_NAME: [Service]
//   - SNODRA_INSTANCE_ID: [Instance] (default: a fresh random UUID)
//   - SNODRA_SERVER_ADDRESS: [Hubs], a comma-separated list of host:port ("static://" optional),
//     or one dns:///name:port (default "static://snodra-server:7000" when no hub is configured
//     yet)
//   - SNODRA_SERVER_ENABLED: false is [HubDisabled], a service without a hub; true or false
//     (default true)
//   - SNODRA_SERVER_STATUS_INTERVAL_MS: [StatusInterval] in milliseconds, at least 1 (default
//     5000)
//   - SNODRA_MAX_CONCURRENT_HANDLERS: [MaxConcurrent] (default 256)
//   - SNODRA_RECONNECT_BACKOFF_MIN_MS, SNODRA_RECONNECT_BACKOFF_MAX_MS: [ReconnectBackoff] in
//     milliseconds (default 500 and 5000)
//   - SNODRA_SERVER_LOAD_FACTOR: [LoadFactor] (default 100)
//   - SNODRA_SERVER_TAGS: [Tags] as "key=value,key=value"
//   - SNODRA_SERVER_REQUEST_TIMEOUT_MS: [DefaultTimeout] in milliseconds (0, the default: none)
//   - SNODRA_SERVER_PRIORITIES: [Priorities] as "type=n,type=n"
//   - SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS: [StreamCreditTimeout] in milliseconds, at least 1
//     (default 600000, 10 minutes)
//   - SNODRA_SERVER_MAX_SUBSCRIPTIONS: [MaxSubscriptions], at least 1 (default 1024)
//   - SNODRA_SERVER_RETRY_ENABLED: true sets [DefaultRetry] to the policy of
//     SNODRA_SERVER_RETRY_MAX_ATTEMPTS (default 3, at least 1),
//     SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS (100), SNODRA_SERVER_RETRY_MULTIPLIER (2, a finite
//     number of at least 1) and SNODRA_SERVER_RETRY_MAX_BACKOFF_MS (2000); default false. The
//     policy variables are checked even when retry is off.
//   - SNODRA_JWKS_URL, SNODRA_ISSUER: [JWKS] (the issuer is required with the URL; without a URL
//     no token is an identity, and a guarded handler cannot be registered)
//   - SNODRA_SECURITY_ROLES_CLAIM: [RolesClaim] (default "roles")
//   - SNODRA_FORWARD_JWT: [ForwardJWT], true or false (default true)
//   - SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB: [AlwaysRouteThroughHub], true or false (default
//     false); true with SNODRA_SERVER_ENABLED=false is refused
//   - SNODRA_SERVER_TOKEN, SNODRA_SERVER_TOKEN_FILE: [Token], [TokenFile]
//   - SNODRA_SERVER_OAUTH2_TOKEN_URI: [JWT] with [NewClientCredentials], from
//     SNODRA_SERVER_OAUTH2_CLIENT_ID (default the service name), SNODRA_SERVER_OAUTH2_CLIENT_SECRET
//     or SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE, SNODRA_SERVER_OAUTH2_SCOPE and
//     SNODRA_SERVER_OAUTH2_CA; the other SNODRA_SERVER_OAUTH2_* variables need the token URI
//   - SNODRA_SERVER_TLS: true sets [TLS] with SNODRA_SERVER_TLS_CA and
//     SNODRA_SERVER_TLS_SERVER_NAME (which need it); default false
//   - SNODRA_SERVER_TLS_CLIENT_CERT, SNODRA_SERVER_TLS_CLIENT_KEY: [ClientCertificate], which
//     implies TLS (an error with SNODRA_SERVER_TLS=false)
//   - SNODRA_EVENTS_SOURCE: [EventsSource] (default "snodra.events")
//   - SNODRA_OUTBOX_ENABLED: [OutboxEnabled], true or false (default true)
//   - SNODRA_OUTBOX_POLL_INTERVAL_MS, SNODRA_OUTBOX_BATCH_SIZE, SNODRA_OUTBOX_MAX_ATTEMPTS,
//     SNODRA_OUTBOX_LEASE_MS: the relay's poll interval (200), batch size (100), sends of one
//     entry (10) and claim lease (120000); the lease must be longer than a send (45 s)
//   - SNODRA_CONSUMER_ENABLED: [ConsumerEnabled], true or false (default true)
//   - SNODRA_CONSUMER_MAX_ATTEMPTS: the handler invocations per record, the first included
//     (default 5)
//   - SNODRA_EVENTS_DEAD_LETTER_MODE: [DeadLetterMode], collection (the default), event-store or
//     log
//   - SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS: [DeadLetterRetention] in milliseconds, at least
//     1000 (default 2592000000, 30 days)
//   - SNODRA_EVENTS_SUBSCRIPTION_PREFIX: [SubscriptionPrefix] (default the service name)
//   - SNODRA_STORE_INIT_SCHEMA: whether Start prepares the message store's schema, true (the
//     default) or false when the service applies it itself
//   - SNODRA_SAGAS_ENABLED: [SagasEnabled], true or false (default true)
//   - SNODRA_SAGAS_MAX_ATTEMPTS: [SagaMaxAttempts], at least 1 (default 5)
//   - SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS, SNODRA_SAGAS_RELAY_LEASE_MS,
//     SNODRA_SAGAS_RELAY_MAX_ATTEMPTS, SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS,
//     SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS, SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS: [SagaRelay] (500,
//     30000, 10, 1000, 300000 and 60000); the backoffs may be 0, the rest must be at least 1
//   - SNODRA_DEADLINES_POLL_INTERVAL_MS, SNODRA_DEADLINES_LEASE_MS: [Deadlines] in milliseconds,
//     at least 1 (default 1000 and 30000)
//   - SNODRA_EXTERNAL_CALLS_LEASE_MS: [ExternalCallLease] in milliseconds, at least 1 (default
//     300000, 5 minutes)
//
// The retentions of the outbox, the markers, the sagas, the deadlines and the external calls are
// the message store's: its add-on's FromEnv reads them.
//
// The credential kinds (token, JWT, client certificate) exclude each other.
func FromEnv() Option {
	return func(c *config) error { return c.applyEnv(os.Getenv) }
}

func (c *config) applyEnv(getenv func(string) string) error {
	get := func(name string) (string, bool) {
		v := strings.TrimSpace(getenv(name))
		return v, v != ""
	}
	if v, ok := get("SNODRA_SERVICE_NAME"); ok {
		c.service = v
	}
	if v, ok := get("SNODRA_INSTANCE_ID"); ok {
		c.instance = v
	}
	address, ok := get("SNODRA_SERVER_ADDRESS")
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
	if v, ok := get("SNODRA_MAX_CONCURRENT_HANDLERS"); ok {
		n, err := envNumber("SNODRA_MAX_CONCURRENT_HANDLERS", v, math.MaxUint32)
		if err != nil {
			return err
		}
		if n < 1 {
			return fmt.Errorf("snodra: SNODRA_MAX_CONCURRENT_HANDLERS must be at least 1, got %q", v)
		}
		c.maxConcurrent = int(n)
	}
	if v, ok := get("SNODRA_RECONNECT_BACKOFF_MIN_MS"); ok {
		n, err := envNumber("SNODRA_RECONNECT_BACKOFF_MIN_MS", v, math.MaxInt64/int64(time.Millisecond))
		if err != nil {
			return err
		}
		c.timings.backoffMin = time.Duration(n) * time.Millisecond
	}
	if v, ok := get("SNODRA_RECONNECT_BACKOFF_MAX_MS"); ok {
		n, err := envNumber("SNODRA_RECONNECT_BACKOFF_MAX_MS", v, math.MaxInt64/int64(time.Millisecond))
		if err != nil {
			return err
		}
		c.timings.backoffMax = time.Duration(n) * time.Millisecond
	}
	if v, ok := get("SNODRA_SERVER_LOAD_FACTOR"); ok {
		n, err := envNumber("SNODRA_SERVER_LOAD_FACTOR", v, math.MaxUint32)
		if err != nil {
			return err
		}
		c.loadFactor = uint32(n)
	}
	if v, ok := get("SNODRA_SERVER_TAGS"); ok {
		tags, err := envPairs("SNODRA_SERVER_TAGS", v)
		if err != nil {
			return err
		}
		c.tags = tags
	}
	if err := c.applySecurityEnv(get); err != nil {
		return err
	}
	if err := c.applyCredentialsEnv(get); err != nil {
		return err
	}
	if err := c.applyEventsEnv(get); err != nil {
		return err
	}
	if err := c.applySagasEnv(get); err != nil {
		return err
	}
	return c.applySendEnv(get)
}

// applySagasEnv reads the settings of the sagas, their relay, the deadlines and the idempotent
// calls.
func (c *config) applySagasEnv(get func(string) (string, bool)) error {
	if v, ok := get("SNODRA_SAGAS_ENABLED"); ok {
		on, err := envFlag("SNODRA_SAGAS_ENABLED", v)
		if err != nil {
			return err
		}
		c.events.sagasDisabled = !on
	}
	for _, count := range []struct {
		name   string
		target *int
	}{
		{"SNODRA_SAGAS_MAX_ATTEMPTS", &c.events.sagaAttempts},
		{"SNODRA_SAGAS_RELAY_MAX_ATTEMPTS", &c.events.sagaDispatchTries},
	} {
		if err := envCount(get, count.name, count.target); err != nil {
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
		if err := envMillis(get, d.name, d.min, d.target); err != nil {
			return err
		}
	}
	return nil
}

// applyEventsEnv reads the event side's settings: the source, the relay and the consumer.
func (c *config) applyEventsEnv(get func(string) (string, bool)) error {
	if v, ok := get("SNODRA_EVENTS_SOURCE"); ok {
		c.events.source = v
	}
	flag := func(name string, target *bool) error {
		v, ok := get(name)
		if !ok {
			return nil
		}
		on, err := envFlag(name, v)
		if err != nil {
			return err
		}
		*target = on
		return nil
	}
	if err := flag("SNODRA_OUTBOX_ENABLED", &c.events.outboxEnabled); err != nil {
		return err
	}
	if err := flag("SNODRA_CONSUMER_ENABLED", &c.events.consumerEnabled); err != nil {
		return err
	}
	if v, ok := get("SNODRA_EVENTS_DEAD_LETTER_MODE"); ok {
		mode := strings.ToLower(v)
		switch mode {
		case DeadLetterModeCollection, DeadLetterModeEventStore, DeadLetterModeLog:
			c.events.deadLetterMode = mode
		default:
			return fmt.Errorf("snodra: SNODRA_EVENTS_DEAD_LETTER_MODE must be %s, %s or %s, got %q",
				DeadLetterModeCollection, DeadLetterModeEventStore, DeadLetterModeLog, v)
		}
	}
	if err := envMillis(get, "SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS", time.Second, &c.events.deadLetterRetention); err != nil {
		return err
	}
	if v, ok := get("SNODRA_EVENTS_SUBSCRIPTION_PREFIX"); ok {
		c.events.subscriptionPrefix = v
	}
	if err := flag("SNODRA_STORE_INIT_SCHEMA", &c.events.storeInitSchema); err != nil {
		return err
	}
	millis := func(name, v string) (time.Duration, error) {
		n, err := envNumber(name, v, math.MaxInt64/int64(time.Millisecond))
		return time.Duration(n) * time.Millisecond, err
	}
	if v, ok := get("SNODRA_OUTBOX_POLL_INTERVAL_MS"); ok {
		d, err := millis("SNODRA_OUTBOX_POLL_INTERVAL_MS", v)
		if err != nil {
			return err
		}
		if d < time.Millisecond {
			return fmt.Errorf("snodra: SNODRA_OUTBOX_POLL_INTERVAL_MS must be at least 1, got %q", v)
		}
		c.events.poll = d
	}
	if v, ok := get("SNODRA_OUTBOX_BATCH_SIZE"); ok {
		n, err := envNumber("SNODRA_OUTBOX_BATCH_SIZE", v, math.MaxInt32)
		if err != nil {
			return err
		}
		if n < 1 {
			return fmt.Errorf("snodra: SNODRA_OUTBOX_BATCH_SIZE must be at least 1, got %q", v)
		}
		c.events.batch = int(n)
	}
	if v, ok := get("SNODRA_OUTBOX_MAX_ATTEMPTS"); ok {
		n, err := envNumber("SNODRA_OUTBOX_MAX_ATTEMPTS", v, math.MaxInt32)
		if err != nil {
			return err
		}
		if n < 1 {
			return fmt.Errorf("snodra: SNODRA_OUTBOX_MAX_ATTEMPTS must be at least 1, got %q", v)
		}
		c.events.outboxAttempts = int(n)
	}
	if v, ok := get("SNODRA_OUTBOX_LEASE_MS"); ok {
		d, err := millis("SNODRA_OUTBOX_LEASE_MS", v)
		if err != nil {
			return err
		}
		c.events.lease = d
	}
	if v, ok := get("SNODRA_CONSUMER_MAX_ATTEMPTS"); ok {
		n, err := envNumber("SNODRA_CONSUMER_MAX_ATTEMPTS", v, math.MaxInt32)
		if err != nil {
			return err
		}
		if n < 1 {
			return fmt.Errorf("snodra: SNODRA_CONSUMER_MAX_ATTEMPTS must be at least 1, got %q", v)
		}
		c.events.consumerTries = int(n)
	}
	return nil
}

// applyCredentialsEnv reads the instance's credential towards the hubs.
func (c *config) applyCredentialsEnv(get func(string) (string, bool)) error {
	if v, ok := get("SNODRA_SERVER_TOKEN"); ok {
		c.token = newSecret(v)
	}
	if v, ok := get("SNODRA_SERVER_TOKEN_FILE"); ok {
		c.tokenFile = v
	}
	tlsFlag, tlsSet := false, false
	if v, ok := get("SNODRA_SERVER_TLS"); ok {
		on, err := envFlag("SNODRA_SERVER_TLS", v)
		if err != nil {
			return err
		}
		tlsFlag, tlsSet = on, true
	}
	ca, hasCA := get("SNODRA_SERVER_TLS_CA")
	name, hasName := get("SNODRA_SERVER_TLS_SERVER_NAME")
	cert, hasCert := get("SNODRA_SERVER_TLS_CLIENT_CERT")
	key, hasKey := get("SNODRA_SERVER_TLS_CLIENT_KEY")
	clientCert := hasCert || hasKey
	switch {
	case clientCert && tlsSet && !tlsFlag:
		return fmt.Errorf("snodra: SNODRA_SERVER_TLS_CLIENT_CERT and SNODRA_SERVER_TLS_CLIENT_KEY need TLS, but SNODRA_SERVER_TLS=false")
	case tlsFlag || clientCert:
		c.tls = &TLSConfig{CAFile: ca, ServerName: name}
		if clientCert {
			c.clientCert, c.clientKey = cert, key
		}
	case hasCA || hasName:
		return fmt.Errorf("snodra: SNODRA_SERVER_TLS_CA and SNODRA_SERVER_TLS_SERVER_NAME need SNODRA_SERVER_TLS=true")
	}
	id, hasID := get("SNODRA_SERVER_OAUTH2_CLIENT_ID")
	sec, hasSecret := get("SNODRA_SERVER_OAUTH2_CLIENT_SECRET")
	secFile, hasSecretFile := get("SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE")
	scope, hasScope := get("SNODRA_SERVER_OAUTH2_SCOPE")
	oauthCA, hasOAuthCA := get("SNODRA_SERVER_OAUTH2_CA")
	uri, hasURI := get("SNODRA_SERVER_OAUTH2_TOKEN_URI")
	switch {
	case hasURI:
		if !hasID {
			id = c.service // "" here: New fills it with the service name
		}
		c.tokenSource = NewClientCredentials(ClientCredentials{
			TokenURL: uri, ClientID: id, ClientSecret: sec, ClientSecretFile: secFile, Scope: scope, CAFile: oauthCA,
		})
	case hasID || hasSecret || hasSecretFile || hasScope || hasOAuthCA:
		return fmt.Errorf("snodra: the SNODRA_SERVER_OAUTH2_* variables need SNODRA_SERVER_OAUTH2_TOKEN_URI")
	}
	return nil
}

// applySecurityEnv reads the settings of the callers' tokens.
func (c *config) applySecurityEnv(get func(string) (string, bool)) error {
	if v, ok := get("SNODRA_JWKS_URL"); ok {
		c.jwksURL = v
	}
	if v, ok := get("SNODRA_ISSUER"); ok {
		c.issuer = v
	}
	if v, ok := get("SNODRA_SECURITY_ROLES_CLAIM"); ok {
		c.rolesClaim = v
	}
	if v, ok := get("SNODRA_FORWARD_JWT"); ok {
		on, err := envFlag("SNODRA_FORWARD_JWT", v)
		if err != nil {
			return err
		}
		c.forwardJWT = on
	}
	if v, ok := get("SNODRA_SERVER_ENABLED"); ok {
		on, err := envFlag("SNODRA_SERVER_ENABLED", v)
		if err != nil {
			return err
		}
		c.withoutHubs = !on
	}
	if v, ok := get("SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB"); ok {
		on, err := envFlag("SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB", v)
		if err != nil {
			return err
		}
		c.alwaysRouteThroughHub = on
	}
	return nil
}

// applySendEnv reads the sends' settings.
func (c *config) applySendEnv(get func(string) (string, bool)) error {
	millis := func(name, v string) (time.Duration, error) {
		n, err := envNumber(name, v, math.MaxInt64/int64(time.Millisecond))
		return time.Duration(n) * time.Millisecond, err
	}
	if v, ok := get("SNODRA_SERVER_REQUEST_TIMEOUT_MS"); ok {
		d, err := millis("SNODRA_SERVER_REQUEST_TIMEOUT_MS", v)
		if err != nil {
			return err
		}
		c.defaultTimeout = d
	}
	if v, ok := get("SNODRA_SERVER_PRIORITIES"); ok {
		pairs, err := envPairs("SNODRA_SERVER_PRIORITIES", v)
		if err != nil {
			return err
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
	if v, ok := get("SNODRA_SERVER_MAX_SUBSCRIPTIONS"); ok {
		n, err := envNumber("SNODRA_SERVER_MAX_SUBSCRIPTIONS", v, math.MaxInt32)
		if err != nil {
			return err
		}
		if n < 1 {
			return fmt.Errorf("snodra: SNODRA_SERVER_MAX_SUBSCRIPTIONS must be at least 1, got %q", v)
		}
		c.maxSubscriptions = int(n)
	}
	if v, ok := get("SNODRA_SERVER_STATUS_INTERVAL_MS"); ok {
		d, err := millis("SNODRA_SERVER_STATUS_INTERVAL_MS", v)
		if err != nil {
			return err
		}
		if d < time.Millisecond {
			return fmt.Errorf("snodra: SNODRA_SERVER_STATUS_INTERVAL_MS must be at least 1, got %q", v)
		}
		c.timings.statusInterval = d
	}
	if v, ok := get("SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS"); ok {
		d, err := millis("SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS", v)
		if err != nil {
			return err
		}
		if d < time.Millisecond {
			return fmt.Errorf("snodra: SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS must be at least 1, got %q", v)
		}
		c.timings.creditWait = d
	}
	enabled := false
	if v, ok := get("SNODRA_SERVER_RETRY_ENABLED"); ok {
		on, err := envFlag("SNODRA_SERVER_RETRY_ENABLED", v)
		if err != nil {
			return err
		}
		enabled = on
	}
	p := RetryNeverRan
	if v, ok := get("SNODRA_SERVER_RETRY_MAX_ATTEMPTS"); ok {
		n, err := envNumber("SNODRA_SERVER_RETRY_MAX_ATTEMPTS", v, math.MaxInt32)
		if err != nil {
			return err
		}
		if n < 1 {
			return fmt.Errorf("snodra: SNODRA_SERVER_RETRY_MAX_ATTEMPTS must be at least 1 (1 = no retry), got %q", v)
		}
		p.MaxAttempts = int(n)
	}
	if v, ok := get("SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS"); ok {
		d, err := millis("SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS", v)
		if err != nil {
			return err
		}
		p.InitialBackoff = d
	}
	if v, ok := get("SNODRA_SERVER_RETRY_MULTIPLIER"); ok {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || f < 1 {
			return fmt.Errorf("snodra: SNODRA_SERVER_RETRY_MULTIPLIER must be a finite number of at least 1, got %q", v)
		}
		p.Multiplier = f
	}
	if v, ok := get("SNODRA_SERVER_RETRY_MAX_BACKOFF_MS"); ok {
		d, err := millis("SNODRA_SERVER_RETRY_MAX_BACKOFF_MS", v)
		if err != nil {
			return err
		}
		p.MaxBackoff = d
	}
	if enabled {
		c.retry = &p
	}
	return nil
}

// envFlag reads true (true, 1, yes) or false (false, 0, no), in any letter case.
func envFlag(name, v string) (bool, error) {
	switch strings.ToLower(v) {
	case "true", "1", "yes":
		return true, nil
	case "false", "0", "no":
		return false, nil
	}
	return false, fmt.Errorf("snodra: %s must be true or false, got %q", name, v)
}

// envNumber reads a non-negative integer of at most limit.
func envNumber(name, v string, limit int64) (int64, error) {
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 0 || n > limit {
		return 0, fmt.Errorf("snodra: %s must be a non-negative integer of at most %d, got %q", name, limit, v)
	}
	return n, nil
}

// envCount reads the variable name, when set, into target: an integer of at least 1.
func envCount(get func(string) (string, bool), name string, target *int) error {
	v, ok := get(name)
	if !ok {
		return nil
	}
	n, err := envNumber(name, v, math.MaxInt32)
	if err != nil {
		return err
	}
	if n < 1 {
		return fmt.Errorf("snodra: %s must be at least 1, got %q", name, v)
	}
	*target = int(n)
	return nil
}

// envMillis reads the variable name, when set, into target: a number of milliseconds of at
// least min.
func envMillis(get func(string) (string, bool), name string, min time.Duration, target *time.Duration) error {
	v, ok := get(name)
	if !ok {
		return nil
	}
	n, err := envNumber(name, v, math.MaxInt64/int64(time.Millisecond))
	if err != nil {
		return err
	}
	if d := time.Duration(n) * time.Millisecond; d >= min {
		*target = d
		return nil
	}
	return fmt.Errorf("snodra: %s must be at least %d, got %q", name, min.Milliseconds(), v)
}

// envPairs reads "key=value,key=value"; blanks around entries and a trailing comma are
// ignored.
func envPairs(name, v string) (map[string]string, error) {
	out := map[string]string{}
	for _, entry := range strings.Split(v, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		k, val, ok := strings.Cut(entry, "=")
		k = strings.TrimSpace(k)
		if !ok || k == "" {
			return nil, fmt.Errorf("snodra: %s: entry %q is not key=value", name, entry)
		}
		out[k] = strings.TrimSpace(val)
	}
	return out, nil
}
