package snodra

import (
	"strings"
	"testing"
	"time"
)

// B3: the saga relay lease must be longer than the 10 ms heartbeat floor.
func TestASagaRelayLeaseAtOrBelowTheHeartbeatFloorIsRefused(t *testing.T) {
	for _, lease := range []time.Duration{time.Millisecond, 4 * time.Millisecond, 10 * time.Millisecond} {
		_, err := New(ServiceName("orders-service"), HubAddress("h:7000"), SagasRelay(SagasRelayConfig{Lease: lease}))
		if err == nil || !strings.Contains(err.Error(), "SNODRA_SAGAS_RELAY_LEASE_MS") ||
			!strings.Contains(err.Error(), "longer than the heartbeat floor (10ms), was "+DurationText(lease)) {
			t.Errorf("%v: %v", lease, err)
		}
	}
	t.Setenv("SNODRA_SAGAS_RELAY_LEASE_MS", "10")
	if _, err := New(ServiceName("orders-service"), HubAddress("h:7000"), FromEnv()); err == nil {
		t.Error("SNODRA_SAGAS_RELAY_LEASE_MS=10 accepted")
	}
	t.Setenv("SNODRA_SAGAS_RELAY_LEASE_MS", "11")
	if _, err := New(ServiceName("orders-service"), HubAddress("h:7000"), FromEnv()); err != nil {
		t.Error(err)
	}
}

// retainingStore is a message store reporting its retentions.
type retainingStore struct {
	*MemoryMessageStore
	retentions StoreRetentions
}

func (s retainingStore) Retentions() StoreRetentions { return s.retentions }

// B3: a retention that guards a lease must be longer than it, naming both settings.
func TestARetentionNotLongerThanTheLeaseItGuardsIsRefused(t *testing.T) {
	long := 24 * time.Hour
	for _, c := range []struct {
		retentions StoreRetentions
		opts       []Option
		want       string
	}{
		{StoreRetentions{ExternalCalls: 5 * time.Minute, SagasDispatch: long}, nil,
			"SNODRA_EXTERNAL_CALLS_RETENTION_MS must be longer than SNODRA_EXTERNAL_CALLS_LEASE_MS: 5m is not longer than 5m"},
		{StoreRetentions{ExternalCalls: long, SagasDispatch: 20 * time.Second}, nil,
			"SNODRA_SAGAS_DISPATCH_RETENTION_MS must be longer than SNODRA_SAGAS_RELAY_LEASE_MS: 20s is not longer than 30s"},
		{StoreRetentions{ExternalCalls: 2 * time.Minute, SagasDispatch: long}, []Option{ExternalCallsLease(3 * time.Minute)},
			"SNODRA_EXTERNAL_CALLS_RETENTION_MS must be longer than SNODRA_EXTERNAL_CALLS_LEASE_MS: 2m is not longer than 3m"},
	} {
		store := retainingStore{MemoryMessageStore: NewMemoryMessageStore(), retentions: c.retentions}
		opts := append([]Option{ServiceName("orders-service"), HubAddress("h:7000"), WithStore(store)}, c.opts...)
		_, err := New(opts...)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%+v: %v", c.retentions, err)
		}
	}
	store := retainingStore{MemoryMessageStore: NewMemoryMessageStore(), retentions: StoreRetentions{ExternalCalls: long, SagasDispatch: long}}
	if _, err := New(ServiceName("orders-service"), HubAddress("h:7000"), WithStore(store)); err != nil {
		t.Fatal(err)
	}
}
