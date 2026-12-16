package rabbitmq

import (
	"testing"
	"time"
)

// rabbitVariables are the add-on's variables, the unit forms included.
var rabbitVariables = []string{
	"SNODRA_RABBITMQ_HOSTS", "SNODRA_RABBITMQ_PORT", "SNODRA_RABBITMQ_VIRTUAL_HOST", "SNODRA_RABBITMQ_USERNAME",
	"SNODRA_RABBITMQ_PASSWORD", "SNODRA_RABBITMQ_PASSWORD_FILE", "SNODRA_RABBITMQ_TLS", "SNODRA_RABBITMQ_TLS_CA_FILE",
	"SNODRA_RABBITMQ_LOAD_BALANCER", "SNODRA_RABBITMQ_OFFSET_STORE_MESSAGES",
	"SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL_MS", "SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL",
	"SNODRA_RABBITMQ_CONFIRM_TIMEOUT_MS", "SNODRA_RABBITMQ_CONFIRM_TIMEOUT",
	"SNODRA_RABBITMQ_REQUEST_TIMEOUT_MS", "SNODRA_RABBITMQ_REQUEST_TIMEOUT",
	"SNODRA_RABBITMQ_STATUS_REFRESH_MS", "SNODRA_RABBITMQ_STATUS_REFRESH",
	"SNODRA_RABBITMQ_MANAGEMENT_URL", "SNODRA_RABBITMQ_MANAGEMENT_USERNAME", "SNODRA_RABBITMQ_MANAGEMENT_PASSWORD",
	"SNODRA_RABBITMQ_MANAGEMENT_PASSWORD_FILE", "SNODRA_RABBITMQ_MANAGEMENT_CA_FILE",
	"SNODRA_RABBITMQ_MANAGEMENT_TIMEOUT_MS", "SNODRA_RABBITMQ_MANAGEMENT_TIMEOUT",
}

func clearRabbitEnv(t *testing.T) {
	for _, name := range rabbitVariables {
		t.Setenv(name, "")
	}
}

// The timings every library shares: the request, status refresh and management bounds, each in
// either form, never both; the status refresh is 5 s by default.
func TestTheSharedTimingsAreRead(t *testing.T) {
	clearRabbitEnv(t)
	store, err := New(FromEnv())
	if err != nil {
		t.Fatal(err)
	}
	c := store.config
	if c.RequestTimeout != 10*time.Second || c.StatusRefresh != 5*time.Second || c.ManagementTimeout != 5*time.Second ||
		DefaultStatusRefresh != 5*time.Second {
		t.Fatalf("defaults %v %v %v", c.RequestTimeout, c.StatusRefresh, c.ManagementTimeout)
	}
	t.Setenv("SNODRA_RABBITMQ_REQUEST_TIMEOUT", "3s")
	t.Setenv("SNODRA_RABBITMQ_STATUS_REFRESH_MS", "750")
	t.Setenv("SNODRA_RABBITMQ_MANAGEMENT_TIMEOUT", "2s")
	t.Setenv("SNODRA_RABBITMQ_CONFIRM_TIMEOUT", "1m")
	t.Setenv("SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL", "250ms")
	store, err = New(FromEnv())
	if err != nil {
		t.Fatal(err)
	}
	c = store.config
	if c.RequestTimeout != 3*time.Second || c.StatusRefresh != 750*time.Millisecond || c.ManagementTimeout != 2*time.Second ||
		c.ConfirmTimeout != time.Minute || c.OffsetStoreInterval != 250*time.Millisecond {
		t.Fatalf("read %+v", c)
	}
	t.Setenv("SNODRA_RABBITMQ_STATUS_REFRESH", "1s")
	wantInvalid(t, FromEnv(), "SNODRA_RABBITMQ_STATUS_REFRESH_MS", "SNODRA_RABBITMQ_STATUS_REFRESH ")
	t.Setenv("SNODRA_RABBITMQ_STATUS_REFRESH", "")
	for name, value := range map[string]string{
		"SNODRA_RABBITMQ_REQUEST_TIMEOUT_MS":    "0",
		"SNODRA_RABBITMQ_MANAGEMENT_TIMEOUT_MS": "soon",
		"SNODRA_RABBITMQ_STATUS_REFRESH_MS":     "1s",
	} {
		t.Setenv(name, value)
		wantInvalid(t, FromEnv(), name)
		t.Setenv(name, "")
	}
	if _, err := New(Config{StatusRefresh: -1}); err == nil {
		t.Fatal("a negative status refresh was accepted")
	}
}

// A boolean takes on/off in any case, and a blank one is unset: the default applies.
func TestRabbitBooleansFollowTheSharedRule(t *testing.T) {
	clearRabbitEnv(t)
	t.Setenv("SNODRA_RABBITMQ_LOAD_BALANCER", "ON")
	if !FromEnv().LoadBalancer {
		t.Fatal("ON is not true")
	}
	t.Setenv("SNODRA_RABBITMQ_LOAD_BALANCER", "off")
	if FromEnv().LoadBalancer {
		t.Fatal("off is not false")
	}
	for _, name := range rabbitVariables {
		t.Setenv(name, "  ")
	}
	config := FromEnv()
	if config.TLS != nil || config.LoadBalancer || len(config.Hosts) != 1 || config.Hosts[0] != "rabbitmq" {
		t.Fatalf("blank variables: %+v", config)
	}
	if _, err := New(config); err != nil {
		t.Fatal(err)
	}
}
