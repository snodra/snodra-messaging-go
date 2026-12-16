package snodra

import (
	"strings"
	"testing"
	"time"
)

// B14: an integer and the largest exact unit among ms, s, m, h and d, no space; below 1 ms is 0ms.
func TestDurationTextIsTheLargestExactUnit(t *testing.T) {
	for d, want := range map[time.Duration]string{
		0:                       "0ms",
		400 * time.Microsecond:  "0ms",
		1500 * time.Microsecond: "1ms",
		300 * time.Millisecond:  "300ms",
		1500 * time.Millisecond: "1500ms",
		5 * time.Second:         "5s",
		90 * time.Second:        "90s",
		2 * time.Minute:         "2m",
		3 * time.Hour:           "3h",
		24 * time.Hour:          "1d",
		36 * time.Hour:          "36h",
		7 * 24 * time.Hour:      "7d",
		-2 * time.Second:        "-2s",
	} {
		is(t, DurationText(d), want)
	}
}

func TestAStreamStarvedOfCreditSaysTheWaitInTheSharedForm(t *testing.T) {
	is(t, creditTimeoutText(10*time.Minute), "no credit within 10m")
}

func TestStartupRefusalsWriteDurationsInTheSharedForm(t *testing.T) {
	_, err := New(ServiceName("orders-service"), HubAddress("h:7000"), StatusInterval(500*time.Microsecond))
	if err == nil || !strings.Contains(err.Error(), "got 0ms") {
		t.Fatalf("%v", err)
	}
	t.Setenv("SNODRA_OUTBOX_LEASE", "30s")
	_, err = New(ServiceName("orders-service"), HubAddress("h:7000"), FromEnv())
	if err == nil || !strings.Contains(err.Error(), "(30s, SNODRA_OUTBOX_LEASE_MS) must be longer than a send (45s)") {
		t.Fatalf("%v", err)
	}
}
