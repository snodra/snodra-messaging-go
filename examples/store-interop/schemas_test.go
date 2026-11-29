package main

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/snodra/snodra-messaging-go/internal/fakehub"
)

// The probe declares the shared schema files (schemas/), byte for byte, as the schema overrides
// of its commands, so a Go and a Python probe serve one type under one service name on a hub with
// its schema catalogue on.
func TestTheDeclaredContractsAreTheSharedSchemaFiles(t *testing.T) {
	hub := fakehub.Start(t)
	values := baseEnv()
	values["INTEROP_FAMILIES"] = "kafka"
	values["INTEROP_HUB"] = hub.Addr()
	s, err := settingsFromEnv(env(values))
	if err != nil {
		t.Fatal(err)
	}
	p, err := newProbe(s, familyKafka, slog.New(slog.NewTextHandler(testWriter{t}, &slog.HandlerOptions{Level: slog.LevelError})))
	if err != nil {
		t.Fatal(err)
	}
	defer p.close(slog.Default())
	go func() { _ = p.app.Start(context.Background()) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		_ = p.app.Shutdown(ctx)
	})
	r := hub.Next(t).RecvRegister(t)

	files, err := filepath.Glob("schemas/*.schema.json")
	if err != nil || len(files) == 0 {
		t.Fatalf("no schema files: %v", err)
	}
	used := map[string]bool{}
	file := func(name string) []byte {
		t.Helper()
		used[name] = true
		b, err := os.ReadFile(filepath.Join("schemas", name))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	if len(r.GetContracts()) == 0 {
		t.Fatal("the Register carries no contract")
	}
	for _, c := range r.GetContracts() {
		typ := c.GetType()
		if !c.GetSchemaOverride() {
			t.Errorf("%s: schema_override is false", typ)
		}
		if got := [2]uint32{c.GetPayloadVersion(), c.GetResponseVersion()}; got != [2]uint32{1, 1} {
			t.Errorf("%s: versions %v, want [1 1]", typ, got)
		}
		payload := typ + ".v" + strconv.FormatUint(uint64(c.GetPayloadVersion()), 10) + ".schema.json"
		if got, want := c.GetPayloadSchema(), file(payload); !bytes.Equal(got, want) {
			t.Errorf("%s: payload schema is not %s:\n%s", typ, payload, got)
		}
		response := typ + ".Response.v1.schema.json"
		if got, want := c.GetResponseSchema(), file(response); !bytes.Equal(got, want) {
			t.Errorf("%s: response schema is not %s:\n%s", typ, response, got)
		}
	}
	// Every file belongs to a command the probe serves.
	for _, f := range files {
		if name := filepath.Base(f); !used[name] && !strings.HasPrefix(name, "orders.OrderPlaced") {
			t.Errorf("%s is declared by no contract", name)
		}
	}
}
