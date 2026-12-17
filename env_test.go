package snodra

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"
)

// clearEnv unsets (sets empty, which reads as unset) every variable FromEnv reads.
func clearEnv(t *testing.T) {
	for _, name := range []string{
		"SNODRA_SERVICE_NAME", "SNODRA_INSTANCE_ID", "SNODRA_SERVER_ADDRESS",
		"SNODRA_SERVER_MAX_CONCURRENT_HANDLERS", "SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS", "SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS",
		"SNODRA_SERVER_LOAD_FACTOR", "SNODRA_SERVER_TAGS",
		"SNODRA_SERVER_REQUEST_TIMEOUT_MS", "SNODRA_SERVER_PRIORITIES", "SNODRA_SERVER_RETRY_ENABLED",
		"SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS", "SNODRA_SERVER_MAX_SUBSCRIPTIONS",
		"SNODRA_SERVER_RETRY_MAX_ATTEMPTS", "SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS",
		"SNODRA_SERVER_RETRY_MULTIPLIER", "SNODRA_SERVER_RETRY_MAX_BACKOFF_MS",
		"SNODRA_JWKS_URL", "SNODRA_ISSUER", "SNODRA_SECURITY_ROLES_CLAIM", "SNODRA_SECURITY_FORWARD_JWT",
		"SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB", "SNODRA_SERVER_ENABLED",
		"SNODRA_SERVER_TOKEN", "SNODRA_SERVER_TOKEN_FILE", "SNODRA_SERVER_TLS_ENABLED", "SNODRA_SERVER_TLS_CA_FILE",
		"SNODRA_SERVER_TLS_SERVER_NAME", "SNODRA_SERVER_TLS_CLIENT_CERT_FILE", "SNODRA_SERVER_TLS_CLIENT_KEY_FILE",
		"SNODRA_SERVER_OAUTH2_TOKEN_URI", "SNODRA_SERVER_OAUTH2_CLIENT_ID", "SNODRA_SERVER_OAUTH2_CLIENT_SECRET",
		"SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE", "SNODRA_SERVER_OAUTH2_SCOPE", "SNODRA_SERVER_OAUTH2_CA_FILE",
		"SNODRA_EVENTS_SOURCE", "SNODRA_OUTBOX_ENABLED", "SNODRA_OUTBOX_POLL_INTERVAL_MS",
		"SNODRA_OUTBOX_BATCH_SIZE", "SNODRA_OUTBOX_MAX_ATTEMPTS", "SNODRA_OUTBOX_LEASE_MS",
		"SNODRA_EVENTS_CONSUMER_ENABLED", "SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS", "SNODRA_EVENTS_DEAD_LETTER_MODE", "SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS", "SNODRA_EVENTS_SUBSCRIPTION_PREFIX",
		"SNODRA_STORE_INIT_SCHEMA",
		"SNODRA_SAGAS_ENABLED", "SNODRA_SAGAS_MAX_ATTEMPTS",
		"SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS", "SNODRA_SAGAS_RELAY_LEASE_MS", "SNODRA_SAGAS_RELAY_MAX_ATTEMPTS",
		"SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS", "SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS", "SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS",
		"SNODRA_DEADLINES_POLL_INTERVAL_MS", "SNODRA_DEADLINES_LEASE_MS", "SNODRA_EXTERNAL_CALLS_LEASE_MS",
	} {
		t.Setenv(name, "")
		if strings.HasSuffix(name, "_MS") {
			t.Setenv(strings.TrimSuffix(name, "_MS"), "")
		}
	}
	for _, o := range oldVariables {
		t.Setenv(o.Old, "")
	}
}

func TestFromEnv(t *testing.T) {
	clearEnv(t)
	t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
	app, err := New(FromEnv())
	is(t, err, nil)
	is(t, app.cfg.service, "orders-service")
	is(t, len(app.cfg.instance), 36) // a fresh UUID
	is(t, strings.Join(app.cfg.hubs, ","), "snodra-server:7000")
	is(t, app.cfg.maxConcurrent, 256)
	is(t, app.cfg.timings.backoffMin, 500*ms)
	is(t, app.cfg.timings.backoffMax, 5*s)
	is(t, app.cfg.loadFactor, uint32(100))
	is(t, len(app.cfg.tags), 0)

	t.Setenv("SNODRA_INSTANCE_ID", "orders-1")
	t.Setenv("SNODRA_SERVER_ADDRESS", "static://hub-1:7000, hub-2:7100,")
	t.Setenv("SNODRA_SERVER_MAX_CONCURRENT_HANDLERS", "32")
	t.Setenv("SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS", "100")
	t.Setenv("SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS", "2000")
	t.Setenv("SNODRA_SERVER_LOAD_FACTOR", "250")
	t.Setenv("SNODRA_SERVER_TAGS", " zone=eu-1 , tier = gold,")
	app, err = New(FromEnv())
	is(t, err, nil)
	is(t, app.cfg.instance, "orders-1")
	is(t, strings.Join(app.cfg.hubs, ","), "hub-1:7000,hub-2:7100")
	is(t, app.cfg.maxConcurrent, 32)
	is(t, app.cfg.timings.backoffMin, 100*ms)
	is(t, app.cfg.timings.backoffMax, 2*s)
	is(t, app.cfg.loadFactor, uint32(250))
	is(t, len(app.cfg.tags), 2)
	is(t, app.cfg.tags["zone"], "eu-1")
	is(t, app.cfg.tags["tier"], "gold")

	// A later option overrides FromEnv.
	app, err = New(FromEnv(), ServiceName("billing-service"), MaxConcurrentHandlers(4), HubAddress("hub-3:7000"))
	is(t, err, nil)
	is(t, app.cfg.service, "billing-service")
	is(t, app.cfg.maxConcurrent, 4)
	is(t, strings.Join(app.cfg.hubs, ","), "hub-3:7000")
}

func TestFromEnvRefusesBadValues(t *testing.T) {
	for name, value := range map[string]string{
		"SNODRA_SERVER_MAX_CONCURRENT_HANDLERS":  "many",
		"SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS": "-1",
		"SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS": "1.5",
		"SNODRA_SERVER_LOAD_FACTOR":              "x",
		"SNODRA_SERVER_TAGS":                     "zone",
		"SNODRA_SERVER_REQUEST_TIMEOUT_MS":       "soon",
		"SNODRA_SERVER_PRIORITIES":               "orders.PlaceOrder=high",
		"SNODRA_SERVER_RETRY_ENABLED":            "maybe",
		"SNODRA_SERVER_RETRY_MAX_ATTEMPTS":       "0",
		"SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS": "-5",
		"SNODRA_SERVER_RETRY_MULTIPLIER":         "0.5",
		"SNODRA_SERVER_RETRY_MAX_BACKOFF_MS":     "x",
		"SNODRA_OUTBOX_ENABLED":                  "maybe",
		"SNODRA_OUTBOX_POLL_INTERVAL_MS":         "0",
		"SNODRA_OUTBOX_BATCH_SIZE":               "0",
		"SNODRA_OUTBOX_MAX_ATTEMPTS":             "-1",
		"SNODRA_EVENTS_CONSUMER_ENABLED":         "perhaps",
		"SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS":    "0",
		"SNODRA_STORE_INIT_SCHEMA":               "sometimes",
	} {
		t.Run(name, func(t *testing.T) {
			clearEnv(t)
			t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
			t.Setenv(name, value)
			_, err := New(FromEnv())
			if err == nil || !strings.Contains(err.Error(), name) {
				t.Fatalf("got %v, want an error naming %s", err, name)
			}
		})
	}
	clearEnv(t)
	t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
	t.Setenv("SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS", "6000")
	_, err := New(FromEnv())
	if err == nil || !strings.Contains(err.Error(), "SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS") {
		t.Fatalf("got %v, want an error naming SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS", err)
	}
}

func TestDecimalNumberParsing(t *testing.T) {
	for text, want := range map[string]float64{
		"2.0": 2, "1e2": 100, "+2": 2, ".5": 0.5, "2.": 2, "-1.5e-2": -0.015, "0": 0,
	} {
		got, ok := parseDecimal(text)
		if !ok || got != want {
			t.Errorf("parseDecimal(%q) = %v, %v; want %v, true", text, got, ok, want)
		}
	}
	for _, bad := range []string{"1_0", "0x1p3", "0x10", "0b10", "nan", "NaN", "inf", "Infinity", "1e999", "two", "1,5", ""} {
		if got, ok := parseDecimal(bad); ok {
			t.Errorf("parseDecimal(%q) = %v, accepted", bad, got)
		}
	}
}

func TestFromEnvRetryMultiplierIsADecimalNumber(t *testing.T) {
	clearEnv(t)
	t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
	t.Setenv("SNODRA_SERVER_RETRY_ENABLED", "true")
	for text, want := range map[string]float64{"2.0": 2, "1e2": 100, "+2": 2, "2.": 2} {
		t.Setenv("SNODRA_SERVER_RETRY_MULTIPLIER", text)
		app, err := New(FromEnv())
		if err != nil {
			t.Fatalf("SNODRA_SERVER_RETRY_MULTIPLIER=%q: %v", text, err)
		}
		if app.cfg.retry == nil || app.cfg.retry.Multiplier != want {
			t.Errorf("SNODRA_SERVER_RETRY_MULTIPLIER=%q: retry %+v, want multiplier %v", text, app.cfg.retry, want)
		}
	}
	for _, bad := range []string{"1_0", "0x1p3", "0x10", "nan", "Infinity", "1e999"} {
		t.Setenv("SNODRA_SERVER_RETRY_MULTIPLIER", bad)
		_, err := New(FromEnv())
		if err == nil || !strings.Contains(err.Error(), "SNODRA_SERVER_RETRY_MULTIPLIER") {
			t.Errorf("SNODRA_SERVER_RETRY_MULTIPLIER=%q: got %v, want an error naming the variable", bad, err)
		}
	}
}

func TestFromEnvSendSettings(t *testing.T) {
	clearEnv(t)
	t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
	app, err := New(FromEnv())
	is(t, err, nil)
	is(t, app.cfg.defaultTimeout, time.Duration(0))
	is(t, app.cfg.retry == nil, true) // no retry unless enabled
	is(t, len(app.cfg.priorities), 0)
	is(t, app.cfg.timings.creditWait, 10*time.Minute)

	t.Setenv("SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS", "2500")
	app, err = New(FromEnv())
	is(t, err, nil)
	is(t, app.cfg.timings.creditWait, 2500*ms)
	t.Setenv("SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS", "0")
	_, err = New(FromEnv())
	if err == nil || !strings.Contains(err.Error(), "SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS") {
		t.Fatalf("got %v, want an error naming SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS", err)
	}
	t.Setenv("SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS", "")

	is(t, app.cfg.maxSubscriptions, 1024)
	t.Setenv("SNODRA_SERVER_MAX_SUBSCRIPTIONS", "3")
	app, err = New(FromEnv())
	is(t, err, nil)
	is(t, app.cfg.maxSubscriptions, 3)
	for _, v := range []string{"0", "-1", "many"} {
		t.Setenv("SNODRA_SERVER_MAX_SUBSCRIPTIONS", v)
		_, err = New(FromEnv())
		if err == nil || !strings.Contains(err.Error(), "SNODRA_SERVER_MAX_SUBSCRIPTIONS") {
			t.Fatalf("SNODRA_SERVER_MAX_SUBSCRIPTIONS=%s: got %v, want an error naming it", v, err)
		}
	}
	t.Setenv("SNODRA_SERVER_MAX_SUBSCRIPTIONS", "")

	t.Setenv("SNODRA_SERVER_REQUEST_TIMEOUT_MS", "0") // 0: not chosen
	t.Setenv("SNODRA_SERVER_RETRY_MAX_ATTEMPTS", "5") // read, but retry is off
	app, err = New(FromEnv())
	is(t, err, nil)
	is(t, app.cfg.defaultTimeout, time.Duration(0))
	is(t, app.cfg.retry == nil, true)

	t.Setenv("SNODRA_SERVER_REQUEST_TIMEOUT_MS", "1500")
	t.Setenv("SNODRA_SERVER_PRIORITIES", "orders.PlaceOrder=5, orders.GetOrder=-1,")
	t.Setenv("SNODRA_SERVER_RETRY_ENABLED", "true")
	app, err = New(FromEnv())
	is(t, err, nil)
	is(t, app.cfg.defaultTimeout, 1500*ms)
	is(t, app.cfg.priorities["orders.PlaceOrder"], int32(5))
	is(t, app.cfg.priorities["orders.GetOrder"], int32(-1))
	is(t, *app.cfg.retry, RetryPolicy{MaxAttempts: 5, InitialBackoff: 100 * ms, Multiplier: 2, MaxBackoff: 2 * s})

	t.Setenv("SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS", "50")
	t.Setenv("SNODRA_SERVER_RETRY_MULTIPLIER", "1.5")
	t.Setenv("SNODRA_SERVER_RETRY_MAX_BACKOFF_MS", "800")
	app, err = New(FromEnv())
	is(t, err, nil)
	is(t, *app.cfg.retry, RetryPolicy{MaxAttempts: 5, InitialBackoff: 50 * ms, Multiplier: 1.5, MaxBackoff: 800 * ms})
}

func TestFromEnvIdentitySettings(t *testing.T) {
	clearEnv(t)
	t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
	app, err := New(FromEnv())
	is(t, err, nil)
	is(t, app.identity.verifier == nil, true) // no JWKS: tokens read unverified
	is(t, len(app.identity.roles.path), 1)
	is(t, app.identity.roles.path[0], "roles")
	is(t, app.cfg.forwardJWT, true)

	t.Setenv("SNODRA_JWKS_URL", "https://issuer.test/jwks")
	t.Setenv("SNODRA_ISSUER", "https://issuer.test")
	t.Setenv("SNODRA_SECURITY_ROLES_CLAIM", "realm_access.roles")
	t.Setenv("SNODRA_SECURITY_FORWARD_JWT", "no")
	app, err = New(FromEnv())
	is(t, err, nil)
	is(t, app.cfg.jwksURL, "https://issuer.test/jwks")
	is(t, app.cfg.issuer, "https://issuer.test")
	is(t, app.identity.verifier != nil, true)
	is(t, strings.Join(app.identity.roles.path, "."), "realm_access.roles")
	is(t, app.cfg.forwardJWT, false)

	is(t, app.cfg.alwaysRouteThroughHub, false)
	t.Setenv("SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB", "true")
	app, err = New(FromEnv())
	is(t, err, nil)
	is(t, app.cfg.alwaysRouteThroughHub, true)
	t.Setenv("SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB", "sometimes")
	_, err = New(FromEnv())
	if err == nil || !strings.Contains(err.Error(), "SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB") {
		t.Fatalf("got %v, want an error naming SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB", err)
	}
	t.Setenv("SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB", "")

	t.Setenv("SNODRA_SECURITY_FORWARD_JWT", "maybe")
	_, err = New(FromEnv())
	if err == nil || !strings.Contains(err.Error(), "SNODRA_SECURITY_FORWARD_JWT") {
		t.Fatalf("got %v, want an error naming SNODRA_SECURITY_FORWARD_JWT", err)
	}
	t.Setenv("SNODRA_SECURITY_FORWARD_JWT", "")
	t.Setenv("SNODRA_ISSUER", "")
	_, err = New(FromEnv())
	if err == nil || !strings.Contains(err.Error(), "SNODRA_ISSUER") {
		t.Fatalf("got %v, want an error naming SNODRA_ISSUER", err)
	}
}

func TestSendOptionsOfTheApp(t *testing.T) {
	_, err := New(ServiceName("orders-service"), HubAddress("hub:7000"), RequestTimeout(-ms))
	is(t, err != nil, true)
	_, err = New(ServiceName("orders-service"), HubAddress("hub:7000"), Retry(RetryPolicy{MaxAttempts: 0}))
	is(t, err != nil, true)
	_, err = New(ServiceName("orders-service"), HubAddress("hub:7000"), Retry(RetryPolicy{MaxAttempts: 3, Multiplier: math.Inf(1)}))
	is(t, err != nil, true)
	app, err := New(ServiceName("orders-service"), HubAddress("hub:7000"), Retry(RetryNeverRan), RequestTimeout(2*s),
		Priorities(map[string]int32{"orders.PlaceOrder": 3}))
	is(t, err, nil)
	is(t, *app.cfg.retry, RetryNeverRan)
	is(t, app.cfg.defaultTimeout, 2*s)
	is(t, app.cfg.priorities["orders.PlaceOrder"], int32(3))
}

func TestCredentialsFromEnv(t *testing.T) {
	clearEnv(t)
	t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
	t.Setenv("SNODRA_SERVER_TOKEN", " s3cr3t-token \n")
	app, err := New(FromEnv())
	is(t, err, nil)
	is(t, app.cfg.token.reveal(), "s3cr3t-token")
	is(t, app.cfg.tls == nil, true)

	clearEnv(t)
	t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
	t.Setenv("SNODRA_SERVER_OAUTH2_TOKEN_URI", "http://idp:8080/token")
	t.Setenv("SNODRA_SERVER_OAUTH2_CLIENT_SECRET", "secret")
	t.Setenv("SNODRA_SERVER_OAUTH2_SCOPE", "hub")
	app, err = New(FromEnv())
	is(t, err, nil)
	cc := app.cfg.tokenSource.(*clientCredentials).cfg
	is(t, cc.TokenURL, "http://idp:8080/token")
	is(t, cc.ClientID, "orders-service") // the service name by default
	is(t, cc.Scope, "hub")

	ca := newTestCA(t, "operator CA")
	clearEnv(t)
	t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
	t.Setenv("SNODRA_SERVER_TLS_ENABLED", "true")
	t.Setenv("SNODRA_SERVER_TLS_CA_FILE", ca.caFile(t))
	t.Setenv("SNODRA_SERVER_TLS_SERVER_NAME", "hub.test")
	app, err = New(FromEnv())
	is(t, err, nil)
	is(t, app.cfg.tls.ServerName, "hub.test")

	// A client certificate implies TLS.
	certFile, keyFile := pairFiles(t, t.TempDir(), ca.client(t, "orders-service", time.Time{}))
	clearEnv(t)
	t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
	t.Setenv("SNODRA_SERVER_TLS_CLIENT_CERT_FILE", certFile)
	t.Setenv("SNODRA_SERVER_TLS_CLIENT_KEY_FILE", keyFile)
	app, err = New(FromEnv())
	is(t, err, nil)
	is(t, app.cfg.tls != nil, true)
	is(t, app.cfg.clientCert, certFile)

	for _, c := range []struct {
		what string
		vars map[string]string
		want string
	}{
		{"a client certificate without TLS", map[string]string{"SNODRA_SERVER_TLS_ENABLED": "false", "SNODRA_SERVER_TLS_CLIENT_CERT_FILE": certFile, "SNODRA_SERVER_TLS_CLIENT_KEY_FILE": keyFile}, "need TLS"},
		{"a CA without TLS", map[string]string{"SNODRA_SERVER_TLS_CA_FILE": "/ca.pem"}, "need SNODRA_SERVER_TLS_ENABLED=true"},
		{"a bad TLS flag", map[string]string{"SNODRA_SERVER_TLS_ENABLED": "maybe"}, "not a boolean"},
		{"OAuth2 settings without the URI", map[string]string{"SNODRA_SERVER_OAUTH2_CLIENT_SECRET": "x"}, "need SNODRA_SERVER_OAUTH2_TOKEN_URI"},
		{"a token and a JWT", map[string]string{"SNODRA_SERVER_TOKEN": "x", "SNODRA_SERVER_OAUTH2_TOKEN_URI": "http://idp/token", "SNODRA_SERVER_OAUTH2_CLIENT_SECRET": "x"}, "use one credential"},
		{"only the key", map[string]string{"SNODRA_SERVER_TLS_CLIENT_KEY_FILE": keyFile}, "both files"},
	} {
		clearEnv(t)
		t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
		for k, v := range c.vars {
			t.Setenv(k, v)
		}
		_, err := New(FromEnv())
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Fatalf("%s: %v", c.what, err)
		}
	}
}

func TestFromEnvEventSettings(t *testing.T) {
	clearEnv(t)
	t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
	app, err := New(FromEnv())
	is(t, err, nil)
	is(t, app.cfg.events.source, DefaultEventsSource)
	is(t, app.cfg.events.outboxEnabled, true)
	is(t, app.cfg.events.poll, 200*time.Millisecond)
	is(t, app.cfg.events.batch, 100)
	is(t, app.cfg.events.outboxAttempts, 10)
	is(t, app.cfg.events.lease, 120*time.Second)
	is(t, app.cfg.events.sendTimeout, 45*time.Second)
	is(t, app.cfg.events.consumerEnabled, true)
	is(t, app.cfg.events.consumerTries, 5)
	is(t, app.cfg.events.deadLetterMode, DeadLetterModeCollection)
	is(t, app.cfg.events.storeInitSchema, true)

	t.Setenv("SNODRA_EVENTS_SOURCE", "orders.events")
	t.Setenv("SNODRA_OUTBOX_ENABLED", "false")
	t.Setenv("SNODRA_OUTBOX_POLL_INTERVAL_MS", "250")
	t.Setenv("SNODRA_OUTBOX_BATCH_SIZE", "7")
	t.Setenv("SNODRA_OUTBOX_MAX_ATTEMPTS", "3")
	t.Setenv("SNODRA_OUTBOX_LEASE_MS", "60000")
	t.Setenv("SNODRA_EVENTS_CONSUMER_ENABLED", "false")
	t.Setenv("SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS", "2")
	t.Setenv("SNODRA_EVENTS_DEAD_LETTER_MODE", "log")
	t.Setenv("SNODRA_STORE_INIT_SCHEMA", "false")
	app, err = New(FromEnv())
	is(t, err, nil)
	is(t, app.cfg.events.source, "orders.events")
	is(t, app.cfg.events.outboxEnabled, false)
	is(t, app.cfg.events.poll, 250*time.Millisecond)
	is(t, app.cfg.events.batch, 7)
	is(t, app.cfg.events.outboxAttempts, 3)
	is(t, app.cfg.events.lease, time.Minute)
	is(t, app.cfg.events.consumerEnabled, false)
	is(t, app.cfg.events.consumerTries, 2)
	is(t, app.cfg.events.deadLetterMode, DeadLetterModeLog)
	is(t, app.cfg.events.storeInitSchema, false)

	// The lease must outlast one send (45 s).
	t.Setenv("SNODRA_OUTBOX_LEASE_MS", "1000")
	_, err = New(FromEnv())
	if err == nil || !strings.Contains(err.Error(), "SNODRA_OUTBOX_LEASE_MS") {
		t.Fatalf("got %v, want an error naming SNODRA_OUTBOX_LEASE_MS", err)
	}
}

// wantEnvError asserts that New(FromEnv()) fails naming the variable.
func wantEnvError(t *testing.T, name string) {
	t.Helper()
	_, err := New(FromEnv())
	if err == nil || !strings.Contains(err.Error(), name) {
		t.Fatalf("got %v, want an error naming %s", err, name)
	}
}

func TestTheDeadLetterModeIsReadFromItsEventsName(t *testing.T) {
	clearEnv(t)
	t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
	t.Setenv("SNODRA_EVENTS_DEAD_LETTER_MODE", " LOG ")
	app, err := New(FromEnv())
	is(t, err, nil)
	is(t, app.cfg.events.deadLetterMode, DeadLetterModeLog)

	t.Setenv("SNODRA_EVENTS_DEAD_LETTER_MODE", "topic")
	wantEnvError(t, "SNODRA_EVENTS_DEAD_LETTER_MODE")
}

// Every old name is refused at startup naming its replacement, alone or together with its new
// name, whatever the new one holds; the removed dead-letter value topic too.
func TestAnOldNameIsRefusedNamingItsReplacement(t *testing.T) {
	is(t, len(oldVariables), 16)
	for _, o := range oldVariables {
		t.Run(o.Old, func(t *testing.T) {
			clearEnv(t)
			t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
			t.Setenv(o.Old, "1")
			_, err := New(FromEnv())
			if err == nil || !strings.Contains(err.Error(), o.Old) || !strings.Contains(err.Error(), o.New) {
				t.Fatalf("%s alone: got %v, want a refusal naming it and %s", o.Old, err, o.New)
			}
			t.Setenv(o.New, "1")
			_, err = New(FromEnv())
			if err == nil || !strings.Contains(err.Error(), o.Old) || !strings.Contains(err.Error(), o.New) {
				t.Fatalf("%s with %s: got %v, want a refusal naming both", o.Old, o.New, err)
			}
		})
	}
	clearEnv(t)
	t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
	t.Setenv("SNODRA_EVENTS_DEAD_LETTER_MODE", "topic")
	_, err := New(FromEnv())
	if err == nil || !strings.Contains(err.Error(), "SNODRA_EVENTS_DEAD_LETTER_MODE") || !strings.Contains(err.Error(), "event-store") {
		t.Fatalf("got %v, want topic refused naming event-store", err)
	}
}

// A duration takes its unit form too; both forms set fail naming both, even when they agree.
func TestADurationIsReadInEitherFormNeverBoth(t *testing.T) {
	clearEnv(t)
	t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
	t.Setenv("SNODRA_OUTBOX_LEASE", "3m")
	t.Setenv("SNODRA_OUTBOX_POLL_INTERVAL", "250ms")
	t.Setenv("SNODRA_EVENTS_DEAD_LETTER_RETENTION", "7d")
	t.Setenv("SNODRA_SERVER_REQUEST_TIMEOUT", "2s")
	app, err := New(FromEnv())
	is(t, err, nil)
	is(t, app.cfg.events.lease, 3*time.Minute)
	is(t, app.cfg.events.poll, 250*ms)
	is(t, app.cfg.events.deadLetterRetention, 7*24*time.Hour)
	is(t, app.cfg.defaultTimeout, 2*s)

	t.Setenv("SNODRA_OUTBOX_LEASE_MS", "180000") // the same value, in the other form
	_, err = New(FromEnv())
	if err == nil || !strings.Contains(err.Error(), "SNODRA_OUTBOX_LEASE_MS") || !strings.Contains(err.Error(), "SNODRA_OUTBOX_LEASE ") {
		t.Fatalf("got %v, want a refusal naming both forms", err)
	}
	t.Setenv("SNODRA_OUTBOX_LEASE_MS", "")
	for _, bad := range []string{"PT5S", "1.5s", "5 s"} {
		t.Setenv("SNODRA_OUTBOX_LEASE", bad)
		wantEnvError(t, "SNODRA_OUTBOX_LEASE")
	}
	t.Setenv("SNODRA_OUTBOX_LEASE", "")
	t.Setenv("SNODRA_OUTBOX_POLL_INTERVAL_MS", "200ms") // a unit in the _MS form
	wantEnvError(t, "SNODRA_OUTBOX_POLL_INTERVAL_MS")
}

// A blank variable is unset: the default applies, and a blank boolean is not false.
func TestABlankVariableIsUnset(t *testing.T) {
	clearEnv(t)
	t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
	for _, name := range []string{"SNODRA_SERVER_TLS_ENABLED", "SNODRA_OUTBOX_ENABLED", "SNODRA_SERVER_ENABLED",
		"SNODRA_SECURITY_FORWARD_JWT", "SNODRA_OUTBOX_LEASE_MS", "SNODRA_SERVER_MAX_CONCURRENT_HANDLERS"} {
		t.Setenv(name, " ")
	}
	app, err := New(FromEnv())
	is(t, err, nil)
	is(t, app.cfg.tls == nil, true)
	is(t, app.cfg.events.outboxEnabled, true)
	is(t, app.cfg.withoutHubs, false)
	is(t, app.cfg.forwardJWT, true)
	is(t, app.cfg.events.lease, 2*time.Minute)
	is(t, app.cfg.maxConcurrent, 256)
}

// A boolean is true/false, on/off, yes/no or 1/0 in any case.
func TestABooleanTakesOnAndOff(t *testing.T) {
	clearEnv(t)
	t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
	t.Setenv("SNODRA_OUTBOX_ENABLED", "OFF")
	t.Setenv("SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB", "On")
	app, err := New(FromEnv())
	is(t, err, nil)
	is(t, app.cfg.events.outboxEnabled, false)
	is(t, app.cfg.alwaysRouteThroughHub, true)
}

func TestDeadLetterRetentionIsReadAndBounded(t *testing.T) {
	clearEnv(t)
	t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
	app, err := New(FromEnv())
	is(t, err, nil)
	is(t, app.cfg.events.deadLetterRetention, 30*24*time.Hour)

	t.Setenv("SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS", "1000")
	app, err = New(FromEnv())
	is(t, err, nil)
	is(t, app.cfg.events.deadLetterRetention, time.Second)

	for _, v := range []string{"999", "0", "-1", "a week"} {
		t.Setenv("SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS", v)
		wantEnvError(t, "SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS")
	}
	t.Setenv("SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS", "")

	app, err = New(ServiceName("orders-service"), HubAddress("hub:7000"), DeadLetterRetention(48*time.Hour))
	is(t, err, nil)
	is(t, app.cfg.events.deadLetterRetention, 48*time.Hour)
	// At least 1 s, whatever the mode.
	for _, mode := range []string{DeadLetterModeCollection, DeadLetterModeLog} {
		_, err = New(ServiceName("orders-service"), HubAddress("hub:7000"), DeadLetterMode(mode), DeadLetterRetention(999*ms))
		if err == nil || !strings.Contains(err.Error(), "DeadLetterRetention") {
			t.Fatalf("mode %s: got %v, want an error naming DeadLetterRetention", mode, err)
		}
	}
}

func TestEverySagaRelayDeadlineAndExternalCallVariableIsRead(t *testing.T) {
	for _, c := range []struct {
		name    string
		value   string
		got     func(*App) any
		want    any
		invalid []string
	}{
		{"SNODRA_SAGAS_ENABLED", "false", func(a *App) any { return !a.cfg.events.sagasDisabled }, false, []string{"maybe"}},
		{"SNODRA_SAGAS_MAX_ATTEMPTS", "3", func(a *App) any { return a.cfg.events.sagaAttempts }, 3, []string{"0", "-1", "x"}},
		{"SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS", "250", func(a *App) any { return a.cfg.events.sagaPoll }, 250 * ms, []string{"0", "-1", "x"}},
		{"SNODRA_SAGAS_RELAY_LEASE_MS", "60000", func(a *App) any { return a.cfg.events.sagaLease }, time.Minute, []string{"0", "-1", "x"}},
		{"SNODRA_SAGAS_RELAY_MAX_ATTEMPTS", "4", func(a *App) any { return a.cfg.events.sagaDispatchTries }, 4, []string{"0", "-1", "x"}},
		{"SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS", "2000", func(a *App) any { return a.cfg.events.sagaDispatchWait }, 2 * s, []string{"-1", "x"}},
		{"SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS", "60000", func(a *App) any { return a.cfg.events.sagaDispatchMax }, time.Minute, []string{"-1", "x"}},
		{"SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS", "30000", func(a *App) any { return a.cfg.events.sagaSendTimeout }, 30 * s, []string{"0", "-1", "x"}},
		{"SNODRA_DEADLINES_POLL_INTERVAL_MS", "2000", func(a *App) any { return a.cfg.events.deadlinePoll }, 2 * s, []string{"0", "-1", "x"}},
		{"SNODRA_DEADLINES_LEASE_MS", "45000", func(a *App) any { return a.cfg.events.deadlineLease }, 45 * s, []string{"0", "-1", "x"}},
		{"SNODRA_EXTERNAL_CALLS_LEASE_MS", "60000", func(a *App) any { return a.externalLease }, time.Minute, []string{"0", "-1", "x"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			clearEnv(t)
			t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
			t.Setenv(c.name, c.value)
			app, err := New(FromEnv())
			is(t, err, nil)
			is(t, c.got(app), c.want)
			for _, v := range c.invalid {
				t.Setenv(c.name, v)
				wantEnvError(t, c.name)
			}
		})
	}
	// A backoff of 0 is allowed: the attempts follow each other without a wait.
	clearEnv(t)
	t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
	t.Setenv("SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS", "0")
	app, err := New(FromEnv())
	is(t, err, nil)
	is(t, app.cfg.events.sagaDispatchWait, time.Duration(0))
}

func TestTheSagaRelayDeadlineAndExternalCallOptions(t *testing.T) {
	base := []Option{ServiceName("orders-service"), HubAddress("hub:7000")}
	app, err := New(append(base, SagasEnabled(false), SagasMaxAttempts(2),
		SagasRelay(SagasRelayConfig{PollInterval: 100 * ms, MaxAttempts: 3, SendTimeout: 20 * s}),
		Deadlines(0, 10*s), ExternalCallsLease(time.Minute))...)
	is(t, err, nil)
	e := app.cfg.events
	is(t, e.sagasDisabled, true)
	is(t, e.sagaAttempts, 2)
	// A zero field keeps its default.
	is(t, e.sagaPoll, 100*ms)
	is(t, e.sagaLease, 30*s)
	is(t, e.sagaDispatchTries, 3)
	is(t, e.sagaDispatchWait, s)
	is(t, e.sagaDispatchMax, 5*time.Minute)
	is(t, e.sagaSendTimeout, 20*s)
	is(t, e.deadlinePoll, s)
	is(t, e.deadlineLease, 10*s)
	is(t, app.externalLease, time.Minute)

	for what, option := range map[string]Option{
		"SagasMaxAttempts":   SagasMaxAttempts(0),
		"SagasRelay":         SagasRelay(SagasRelayConfig{Lease: -s}),
		"Deadlines":          Deadlines(-s, 0),
		"ExternalCallsLease": ExternalCallsLease(0),
	} {
		_, err := New(append(base, option)...)
		if err == nil || !strings.Contains(err.Error(), what) {
			t.Fatalf("%s: got %v, want an error naming it", what, err)
		}
	}
	for field, relay := range map[string]SagasRelayConfig{
		"MaxAttempts":    {MaxAttempts: -1},
		"PollInterval":   {PollInterval: -ms},
		"InitialBackoff": {InitialBackoff: -ms},
		"MaxBackoff":     {MaxBackoff: -ms},
		"SendTimeout":    {SendTimeout: -ms},
	} {
		_, err = New(append(base, SagasRelay(relay))...)
		if err == nil || !strings.Contains(err.Error(), "SagasRelay") || !strings.Contains(err.Error(), field) {
			t.Fatalf("a negative %s: got %v, want an error naming SagasRelay and it", field, err)
		}
	}
}

func TestDefaultsAreTheDocumentedOnes(t *testing.T) {
	clearEnv(t)
	t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
	app, err := New(FromEnv())
	is(t, err, nil)
	e := app.cfg.events
	is(t, e.deadLetterMode, DeadLetterModeCollection)
	is(t, e.deadLetterRetention, 30*24*time.Hour)
	is(t, app.cfg.subscriptionPrefix(), "orders-service")
	is(t, e.sendTimeout, 45*s)
	is(t, e.lease, 2*time.Minute)
	is(t, e.sagasDisabled, false)
	is(t, e.sagaAttempts, 5)
	is(t, e.sagaPoll, 500*ms)
	is(t, e.sagaLease, 30*s)
	is(t, e.sagaDispatchTries, 10)
	is(t, e.sagaDispatchWait, s)
	is(t, e.sagaDispatchMax, 5*time.Minute)
	is(t, e.sagaSendTimeout, time.Minute)
	is(t, e.deadlinePoll, s)
	is(t, e.deadlineLease, 30*s)
	is(t, app.externalLease, 5*time.Minute)
}

func TestAnOutboxLeaseAtOrBelow45SecondsIsRefused(t *testing.T) {
	clearEnv(t)
	t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
	for _, v := range []string{"40000", "45000"} {
		t.Setenv("SNODRA_OUTBOX_LEASE_MS", v)
		_, err := New(FromEnv())
		if err == nil || !strings.Contains(err.Error(), "SNODRA_OUTBOX_LEASE_MS") || !strings.Contains(err.Error(), "45s") {
			t.Fatalf("SNODRA_OUTBOX_LEASE_MS=%s: got %v, want an error naming it and the 45s send", v, err)
		}
	}
	t.Setenv("SNODRA_OUTBOX_LEASE_MS", "45001")
	app, err := New(FromEnv())
	is(t, err, nil)
	is(t, app.cfg.events.lease, 45001*ms)
}

func TestTheSubscriptionPrefixNamesTheSubscriptions(t *testing.T) {
	names := func(app *App) []string {
		is(t, EventHandler(app, func(context.Context, OrderPlaced) error { return nil }), nil)
		is(t, EventHandler(app, func(context.Context, OrderPlaced) error { return nil }, ProcessingGroup("billing")), nil)
		app.freezeProcessors()
		var out []string
		for _, p := range app.processors {
			out = append(out, p.subscription.Name)
		}
		return out
	}

	clearEnv(t)
	t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
	app, err := New(FromEnv())
	is(t, err, nil)
	is(t, strings.Join(names(app), ","), "orders-service.default,orders-service.billing")

	t.Setenv("SNODRA_EVENTS_SUBSCRIPTION_PREFIX", " orders-v2 ")
	app, err = New(FromEnv())
	is(t, err, nil)
	is(t, strings.Join(names(app), ","), "orders-v2.default,orders-v2.billing")

	// An option after FromEnv wins; a blank prefix is refused.
	app, err = New(FromEnv(), SubscriptionPrefix("orders-v3"))
	is(t, err, nil)
	is(t, strings.Join(names(app), ","), "orders-v3.default,orders-v3.billing")
	_, err = New(ServiceName("orders-service"), HubAddress("hub:7000"), SubscriptionPrefix(" "))
	if err == nil || !strings.Contains(err.Error(), "SubscriptionPrefix") {
		t.Fatalf("got %v, want an error naming SubscriptionPrefix", err)
	}
}

func TestSagasTurnedOffAreNotRun(t *testing.T) {
	clearEnv(t)
	t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
	t.Setenv("SNODRA_SAGAS_ENABLED", "false")
	app, err := New(FromEnv())
	is(t, err, nil)
	is(t, HandleSaga[sagaState](app, "orders", func(d *SagaDefinition[sagaState]) {
		d.StartOn(StartedOn(Associate("orderId", func(e OrderPlaced) string { return e.OrderID }),
			func(context.Context, *SagaContext, *sagaState, OrderPlaced) error { return nil }))
	}), nil)
	// No saga is recorded: nothing needs a store, and no processor, relay or scheduler runs.
	is(t, len(app.sagaTypes), 0)
	is(t, app.checkEventStartup(), nil)
	app.freezeProcessors()
	is(t, len(app.processors), 0)
}

// SNODRA_SERVER_ENABLED=false with SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB=true is refused as the
// options are, and so is a mix of the environment and the options.
func TestHubDisabledWithAlwaysRouteThroughHubIsRefusedFromEnv(t *testing.T) {
	clearEnv(t)
	t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
	t.Setenv("SNODRA_SERVER_ENABLED", "false")
	t.Setenv("SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB", "true")
	_, err := New(FromEnv())
	refusedTogether(t, err)
	t.Setenv("SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB", "")
	_, err = New(FromEnv(), AlwaysRouteThroughHub(true))
	refusedTogether(t, err)
	t.Setenv("SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB", "false")
	app, err := New(FromEnv())
	is(t, err, nil)
	is(t, app.cfg.withoutHubs, true)
}
