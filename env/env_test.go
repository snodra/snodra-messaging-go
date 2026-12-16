package env

import (
	"strings"
	"testing"
	"time"
)

func lookup(vars map[string]string) Lookup {
	return func(name string) string { return vars[name] }
}

func TestABlankVariableIsUnset(t *testing.T) {
	l := lookup(map[string]string{"A": "  ", "B": " x "})
	if _, ok := Value(l, "A"); ok {
		t.Fatal("a blank value read as set")
	}
	if v, ok := Value(l, "B"); !ok || v != "x" {
		t.Fatalf("got %q %v, want x", v, ok)
	}
	if _, ok, err := Flag(l, "A"); ok || err != nil {
		t.Fatalf("a blank boolean: %v %v", ok, err)
	}
}

func TestBooleansTakeEveryFormInAnyCase(t *testing.T) {
	for value, want := range map[string]bool{
		"true": true, "ON": true, "Yes": true, "1": true,
		"false": false, "off": false, "NO": false, "0": false,
	} {
		got, ok, err := Flag(lookup(map[string]string{"X": value}), "X")
		if err != nil || !ok || got != want {
			t.Fatalf("%s: got %v %v %v", value, got, ok, err)
		}
	}
	_, _, err := Flag(lookup(map[string]string{"X": "maybe"}), "X")
	if err == nil || !strings.Contains(err.Error(), "X") || !strings.Contains(err.Error(), "maybe") {
		t.Fatalf("got %v, want a refusal naming X and its value", err)
	}
}

func TestADurationTakesEitherFormNeverBoth(t *testing.T) {
	for _, c := range []struct {
		vars map[string]string
		want time.Duration
	}{
		{map[string]string{"X_LEASE_MS": "120000"}, 2 * time.Minute},
		{map[string]string{"X_LEASE": "2m"}, 2 * time.Minute},
		{map[string]string{"X_LEASE": "200ms"}, 200 * time.Millisecond},
		{map[string]string{"X_LEASE": "5s"}, 5 * time.Second},
		{map[string]string{"X_LEASE": "1h"}, time.Hour},
		{map[string]string{"X_LEASE": "7d"}, 7 * 24 * time.Hour},
		{map[string]string{"X_LEASE": "250"}, 250 * time.Millisecond},
	} {
		got, ok, err := Duration(lookup(c.vars), "X_LEASE_MS")
		if err != nil || !ok || got != c.want {
			t.Fatalf("%v: got %v %v %v, want %v", c.vars, got, ok, err, c.want)
		}
	}
	// Both forms, even agreeing: refused naming both.
	_, _, err := Duration(lookup(map[string]string{"X_LEASE_MS": "120000", "X_LEASE": "2m"}), "X_LEASE_MS")
	if err == nil || !strings.Contains(err.Error(), "X_LEASE_MS") || !strings.Contains(err.Error(), "X_LEASE ") {
		t.Fatalf("got %v, want a refusal naming both forms", err)
	}
	for _, bad := range []map[string]string{
		{"X_LEASE_MS": "200ms"}, {"X_LEASE_MS": "-1"}, {"X_LEASE_MS": "1.5"},
		{"X_LEASE": "PT5S"}, {"X_LEASE": "1.5s"}, {"X_LEASE": "5 s"}, {"X_LEASE": "-5s"}, {"X_LEASE": "5w"},
		{"X_LEASE": "999999999999999d"},
	} {
		if _, _, err := Duration(lookup(bad), "X_LEASE_MS"); err == nil {
			t.Fatalf("%v: accepted", bad)
		}
	}
	if _, ok, err := Duration(lookup(nil), "X_LEASE_MS"); ok || err != nil {
		t.Fatalf("unset: %v %v", ok, err)
	}
}

func TestAnIntegerIsBase10AndNotNegative(t *testing.T) {
	n, ok, err := Integer(lookup(map[string]string{"N": "42"}), "N", 100)
	if err != nil || !ok || n != 42 {
		t.Fatalf("got %d %v %v", n, ok, err)
	}
	for _, bad := range []string{"-1", "x", "1.5", "101", "+3"} {
		if _, _, err := Integer(lookup(map[string]string{"N": bad}), "N", 100); err == nil || !strings.Contains(err.Error(), "N") {
			t.Fatalf("%s: got %v", bad, err)
		}
	}
}

func TestAMapIsKeyValueEntries(t *testing.T) {
	m, err := Map("T", " zone=a , Tier = gold=1,, ")
	if err != nil || len(m) != 2 || m["zone"] != "a" || m["Tier"] != "gold=1" {
		t.Fatalf("got %v %v", m, err)
	}
	for _, bad := range []string{"zone", "=a"} {
		if _, err := Map("T", bad); err == nil || !strings.Contains(err.Error(), "T") || !strings.Contains(err.Error(), bad) {
			t.Fatalf("%s: got %v", bad, err)
		}
	}
}

func TestAnOldNameIsRefusedNamingItsReplacement(t *testing.T) {
	old := []Rename{{Old: "OLD_A", New: "NEW_A"}, {Old: "OLD_B", New: "NEW_B"}}
	if err := RefuseOldNames(lookup(map[string]string{"NEW_A": "1"}), old); err != nil {
		t.Fatal(err)
	}
	err := RefuseOldNames(lookup(map[string]string{"OLD_A": "1", "NEW_A": "1", "OLD_B": "x"}), old)
	for _, want := range []string{"OLD_A", "NEW_A", "OLD_B", "NEW_B"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("got %v, want it to name %s", err, want)
		}
	}
	// A blank old name is unset.
	if err := RefuseOldNames(lookup(map[string]string{"OLD_A": " "}), old); err != nil {
		t.Fatal(err)
	}
}
