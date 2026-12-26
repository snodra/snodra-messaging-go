package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	snodra "github.com/snodra/snodra-messaging-go"
	"github.com/snodra/snodra-messaging-go/internal/fakehub"
)

// The service declares the shared schema files of the conformance contract (schemas/), byte for
// byte, as the schema overrides of its contracts: one payload file per type, plus the response
// file of a type whose reply has no message type name, plus the reply type's own file.
func TestTheDeclaredContractsAreTheSharedSchemaFiles(t *testing.T) {
	hub := fakehub.Start(t)
	e := env{service: "conformance-go", instance: "i-1", capacity: 4, hubs: []string{hub.Addr()}, jwksURL: "http://127.0.0.1:9/jwks", issuer: "conformance-issuer"}
	app, err := snodra.New(append(e.options(), snodra.ReconnectBackoff(50*time.Millisecond, 200*time.Millisecond))...)
	if err != nil {
		t.Fatal(err)
	}
	if err := registerHandlers(app, e, newNotices()); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		_ = app.Shutdown(ctx)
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
		if got, want := c.GetPayloadSchema(), file(typ+".v"+strconv.FormatUint(uint64(c.GetPayloadVersion()), 10)+".schema.json"); !bytes.Equal(got, want) {
			t.Errorf("%s: payload schema is not its file:\n%s", typ, got)
		}
		wantVersions := [2]uint32{1, 1}
		response := typ + ".Response.v1.schema.json"
		if typ == "conformance.Versioned" {
			wantVersions = [2]uint32{2, 3}
			response = "conformance.VersionedAnswer.v3.schema.json"
		}
		if got := [2]uint32{c.GetPayloadVersion(), c.GetResponseVersion()}; got != wantVersions {
			t.Errorf("%s: versions %v, want %v", typ, got, wantVersions)
		}
		if got, want := c.GetResponseSchema(), file(response); !bytes.Equal(got, want) {
			t.Errorf("%s: response schema is not %s:\n%s", typ, response, got)
		}
	}
	// Every file belongs to a type the service serves, except the runner's own and the
	// Guarded files when the issuer's keys were not given.
	for _, f := range files {
		name := filepath.Base(f)
		if !used[name] && !strings.HasPrefix(name, "conformance.runner.") {
			t.Errorf("%s is declared by no contract", name)
		}
	}
}
