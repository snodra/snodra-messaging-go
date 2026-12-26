//go:build e2e

package snodra_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	snodra "github.com/snodra/snodra-messaging-go"
	"github.com/snodra/snodra-messaging-go/internal/hubpb"
)

// The catalogue end to end, against the real hub image (SNODRA_SERVER_IMAGE, default
// snodra/snodra-server:0.11.1, with the schema catalogue on): `go test -tags e2e -run Catalogue .`.

// PlaceV1 and PlaceV2 are two versions of one wire type with different shapes, each with its own
// reply version.
type PlaceV1 struct {
	OrderID string `json:"orderId"`
}

func (PlaceV1) MessageType() string { return "e2e.Place" }

type ReceiptV1 struct {
	Service string `json:"service"`
}

func (ReceiptV1) MessageType() string { return "e2e.Receipt" }

type PlaceV2 struct {
	OrderID  string `json:"orderId"`
	Quantity int    `json:"quantity"`
}

func (PlaceV2) MessageType() string    { return "e2e.Place" }
func (PlaceV2) MessageVersion() uint32 { return 2 }

type ReceiptV2 struct {
	Service string `json:"service"`
	Total   int    `json:"total"`
}

func (ReceiptV2) MessageType() string    { return "e2e.Receipt" }
func (ReceiptV2) MessageVersion() uint32 { return 2 }

// PlaceV1Wider is e2e.Place at version 1 with another schema: a conflict with PlaceV1.
type PlaceV1Wider struct {
	OrderID string `json:"orderId"`
	Note    string `json:"note"`
}

func (PlaceV1Wider) MessageType() string { return "e2e.Place" }

// Shipped is an event consumed at version 3.
type Shipped struct {
	OrderID string `json:"orderId"`
}

func (Shipped) MessageType() string    { return "e2e.Shipped" }
func (Shipped) MessageVersion() uint32 { return 3 }

func serverImage() string {
	if image := os.Getenv("SNODRA_SERVER_IMAGE"); image != "" {
		return image
	}
	return "snodra/snodra-server:0.11.1"
}

// startHub runs the hub image with the catalogue on and returns its gRPC address and the base URL
// of its dashboard API.
func startHub(t *testing.T) (grpcAddr, httpBase string) {
	t.Helper()
	docker := func(args ...string) string {
		t.Helper()
		out, err := exec.Command("docker", args...).CombinedOutput()
		if err != nil {
			t.Fatalf("docker %s: %v\n%s", strings.Join(args, " "), err, out)
		}
		return strings.TrimSpace(string(out))
	}
	id := docker("run", "-d", "--rm", "-e", "SNODRA_SERVER_CATALOG=on",
		"-p", "127.0.0.1::7000", "-p", "127.0.0.1::7001", serverImage())
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", id).Run() })
	port := func(container string) string {
		out := docker("port", id, container+"/tcp")
		line := strings.Split(out, "\n")[0]
		return line[strings.LastIndex(line, ":")+1:]
	}
	grpcAddr, httpBase = "127.0.0.1:"+port("7000"), "http://127.0.0.1:"+port("7001")
	deadline := time.Now().Add(60 * time.Second)
	for {
		resp, err := http.Get(httpBase + "/api/v1/catalog")
		if err == nil {
			_ = resp.Body.Close()
			return grpcAddr, httpBase
		}
		if time.Now().After(deadline) {
			t.Fatalf("the hub %s did not answer within 60 s: %v", serverImage(), err)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// service starts an instance of the service name on hub and registers handlers on it. A command or
// query type is owned by one service, so the versions of one type are served by instances of the
// same service, as in a rolling deploy.
func service(t *testing.T, hub, name, instance string, register func(*snodra.App), opts ...snodra.Option) *snodra.App {
	t.Helper()
	app, err := snodra.New(append([]snodra.Option{snodra.ServiceName(name), snodra.InstanceID(instance), snodra.HubAddress(hub)}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	register(app)
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start %s: %v", name, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = app.Shutdown(ctx)
	})
	return app
}

func ready(t *testing.T, app *snodra.App) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := app.Ready(ctx); err != nil {
		t.Fatalf("not registered within 30 s: %v", err)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestCatalogueEndToEnd(t *testing.T) {
	hub, httpBase := startHub(t)

	// Two instances of one service serve (1,1) and (2,2) of one type; another service consumes an event
	// at version 3.
	v1 := service(t, hub, "orders", "orders-v1", func(app *snodra.App) {
		must(t, snodra.CommandHandler(app, func(context.Context, PlaceV1) (ReceiptV1, error) {
			return ReceiptV1{Service: "orders-v1"}, nil
		}))
	})
	v2 := service(t, hub, "orders", "orders-v2", func(app *snodra.App) {
		must(t, snodra.CommandHandler(app, func(_ context.Context, p PlaceV2) (ReceiptV2, error) {
			return ReceiptV2{Service: "orders-v2", Total: p.Quantity * 2}, nil
		}))
	})
	consumer := service(t, hub, "shipping", "shipping-1", func(app *snodra.App) {
		must(t, snodra.EventHandler(app, func(context.Context, Shipped) error { return nil }))
	}, snodra.WithStore(snodra.NewMemoryMessageStore()), snodra.WithEventStore(snodra.NewMemoryEventStore()))
	for _, app := range []*snodra.App{v1, v2, consumer} {
		ready(t, app)
	}
	client := service(t, hub, "client", "client-1", func(*snodra.App) {})
	ready(t, client)

	t.Run("a request routes only to the instance serving exactly its contract", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		for range 3 {
			one, err := snodra.Send[ReceiptV1](ctx, client.Commands(), PlaceV1{OrderID: "o-1"})
			must(t, err)
			if one.Service != "orders-v1" {
				t.Fatalf("version 1 reached %q", one.Service)
			}
			two, err := snodra.Send[ReceiptV2](ctx, client.Commands(), PlaceV2{OrderID: "o-2", Quantity: 4})
			must(t, err)
			if two.Service != "orders-v2" || two.Total != 8 {
				t.Fatalf("version 2 reached %+v", two)
			}
		}
		// Payload 1 with the response of version 2 is a contract nobody serves: the hub answers
		// NO_HANDLER naming the live contracts, which the error keeps as Detail.
		_, err := snodra.Send[ReceiptV2](ctx, client.Commands(), PlaceV1{OrderID: "o-3"})
		var protocol *snodra.Error
		if !errors.As(err, &protocol) || protocol.Code != snodra.CodeNoHandler ||
			!strings.Contains(protocol.Detail, "live: (payload 1, response 1), (payload 2, response 2)") ||
			!strings.Contains(err.Error(), "live: (payload 1, response 1), (payload 2, response 2)") {
			t.Fatalf("a contract nobody serves: %v", err)
		}
	})

	t.Run("Catalog.List lists both contracts with the generated schemas", func(t *testing.T) {
		conn, err := grpc.NewClient(hub, grpc.WithTransportCredentials(insecure.NewCredentials()))
		must(t, err)
		defer conn.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		list, err := hubpb.NewCatalogClient(conn).List(ctx, &hubpb.ListCatalogRequest{})
		must(t, err)
		var places []*hubpb.CatalogEntry
		for _, entry := range list.GetEntries() {
			if entry.GetType() == "e2e.Place" {
				places = append(places, entry)
			}
		}
		if len(places) != 2 {
			t.Fatalf("the catalogue lists %d contracts of e2e.Place: %v", len(places), list.GetEntries())
		}
		for i, want := range []struct {
			payload, response uint32
			instance          string
			properties        []string
			responseTitle     string
		}{
			{1, 1, "orders-v1", []string{"orderId"}, "e2e.Receipt"},
			{2, 2, "orders-v2", []string{"orderId", "quantity"}, "e2e.Receipt"},
		} {
			entry := places[i]
			if entry.GetPayloadVersion() != want.payload || entry.GetResponseVersion() != want.response ||
				len(entry.GetServices()) != 1 || entry.GetServices()[0] != "orders" ||
				len(entry.GetInstances()) != 1 || entry.GetInstances()[0] != want.instance ||
				entry.GetKind() != hubpb.ContractKind_CONTRACT_KIND_COMMAND {
				t.Fatalf("entry %d: %v", i, entry)
			}
			var schema struct {
				Title      string                     `json:"title"`
				Properties map[string]json.RawMessage `json:"properties"`
			}
			must(t, json.Unmarshal(entry.GetPayloadSchema(), &schema))
			if schema.Title != "e2e.Place" || len(schema.Properties) != len(want.properties) {
				t.Fatalf("the payload schema of version %d: %s", want.payload, entry.GetPayloadSchema())
			}
			for _, name := range want.properties {
				if _, ok := schema.Properties[name]; !ok {
					t.Fatalf("the payload schema of version %d has no %q: %s", want.payload, name, entry.GetPayloadSchema())
				}
			}
			var response struct {
				Title string `json:"title"`
			}
			must(t, json.Unmarshal(entry.GetResponseSchema(), &response))
			if response.Title != want.responseTitle {
				t.Fatalf("the response schema of version %d: %s", want.payload, entry.GetResponseSchema())
			}
		}
	})

	t.Run("an event consumer's contract is listed", func(t *testing.T) {
		resp, err := http.Get(httpBase + "/api/v1/catalog")
		must(t, err)
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		must(t, err)
		var catalog struct {
			Events []struct {
				Type     string   `json:"type"`
				Version  uint32   `json:"version"`
				Services []string `json:"services"`
			} `json:"events"`
		}
		must(t, json.Unmarshal(body, &catalog))
		for _, event := range catalog.Events {
			if event.Type == "e2e.Shipped" {
				if event.Version != 3 || len(event.Services) != 1 || event.Services[0] != "shipping" {
					t.Fatalf("the event contract: %+v", event)
				}
				return
			}
		}
		t.Fatalf("e2e.Shipped is not in the catalogue's events: %s", body)
	})

	t.Run("a changed schema at the same version is refused with the hub's text", func(t *testing.T) {
		conflicting := service(t, hub, "orders", "orders-conflict", func(app *snodra.App) {
			must(t, snodra.CommandHandler(app, func(context.Context, PlaceV1Wider) (ReceiptV1, error) { return ReceiptV1{}, nil }))
		})
		deadline := time.Now().Add(30 * time.Second)
		for {
			if rejection, ok := conflicting.Rejection(); ok {
				if rejection.Code != "FAILED_PRECONDITION" ||
					!strings.Contains(rejection.Message, "e2e.Place (payload 1, response 1)") ||
					!strings.Contains(rejection.Message, "a changed schema needs a new version") {
					t.Fatalf("the refusal: %+v", rejection)
				}
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("the hub never refused the changed schema")
			}
			time.Sleep(100 * time.Millisecond)
		}
		// The refused instance never became a target of the contract, and the live one is unharmed.
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		got, err := snodra.Send[ReceiptV1](ctx, client.Commands(), PlaceV1{OrderID: "o-4"})
		must(t, err)
		if got.Service != "orders-v1" {
			t.Fatalf("after the refusal the request reached %q", got.Service)
		}
	})
}
