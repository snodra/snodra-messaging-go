package snodratest_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	snodra "github.com/snodra/snodra-messaging-go"
	"github.com/snodra/snodra-messaging-go/snodratest"
)

type placeOrder struct {
	OrderID string `json:"orderId"`
}

func (placeOrder) MessageType() string { return "orders.PlaceOrder" }

type orderAccepted struct {
	OrderID string `json:"orderId"`
	By      string `json:"by"`
}

type countStock struct {
	SKU string `json:"sku"`
}

func (countStock) MessageType() string { return "inventory.CountStock" }

type stockCount struct {
	Instance string `json:"instance"`
	Count    int    `json:"count"`
}

type watchOrder struct {
	OrderID string `json:"orderId"`
}

func (watchOrder) MessageType() string { return "orders.WatchOrder" }

type orderView struct {
	Status string `json:"status"`
}

type listLines struct {
	OrderID string `json:"orderId"`
}

func (listLines) MessageType() string { return "orders.ListLines" }

type unknownCommand struct{}

func (unknownCommand) MessageType() string { return "billing.Unknown" }

// hubApp starts an app of service on hub as instance, after register adds its handlers, waits
// until the hub acknowledged it, and shuts it down when the test ends.
func hubApp(t *testing.T, hub *snodratest.Hub, service, instance string, register func(*snodra.App) error, opts ...snodra.Option) *snodra.App {
	t.Helper()
	all := append([]snodra.Option{snodra.ServiceName(service), snodra.InstanceID(instance), snodra.HubAddress(hub.Address())}, opts...)
	app, err := snodra.New(all...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if register != nil {
		if err := register(app); err != nil {
			t.Fatalf("register: %v", err)
		}
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := app.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := app.Ready(ctx); err != nil {
		t.Fatalf("Ready: %v", err)
	}
	return app
}

func within(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func TestTwoServicesExchangeACommandThroughTheHub(t *testing.T) {
	hub := snodratest.NewHub(t)
	hubApp(t, hub, "orders-service", "orders-1", func(app *snodra.App) error {
		return snodra.CommandHandler(app, func(_ context.Context, c placeOrder) (orderAccepted, error) {
			return orderAccepted{OrderID: c.OrderID, By: "orders-1"}, nil
		})
	})
	web := hubApp(t, hub, "web", "web-1", nil)
	if got := hub.Registered(); !slices.Equal(got, []string{"orders-1", "web-1"}) {
		t.Fatalf("Registered: %v", got)
	}
	got, err := snodra.Send[orderAccepted](within(t, 10*time.Second), web.Commands(), placeOrder{OrderID: "o-1"})
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	if got != (orderAccepted{OrderID: "o-1", By: "orders-1"}) {
		t.Fatalf("the reply: %+v", got)
	}
}

func TestATypeNobodyServesIsNoHandler(t *testing.T) {
	hub := snodratest.NewHub(t)
	web := hubApp(t, hub, "web", "web-1", nil)
	_, err := snodra.Send[struct{}](within(t, 10*time.Second), web.Commands(), unknownCommand{})
	var e *snodra.Error
	if !errors.As(err, &e) || e.Code != snodra.CodeNoHandler {
		t.Fatalf("got %v, want NO_HANDLER", err)
	}
	if !strings.Contains(e.Message, "billing.Unknown") {
		t.Fatalf("the message names no type: %q", e.Message)
	}
}

func TestAScatterGatherCollectsEveryInstance(t *testing.T) {
	hub := snodratest.NewHub(t)
	for _, instance := range []string{"inventory-1", "inventory-2"} {
		hubApp(t, hub, "inventory-service", instance, func(app *snodra.App) error {
			return snodra.QueryHandler(app, func(_ context.Context, q countStock) (stockCount, error) {
				return stockCount{Instance: instance, Count: len(q.SKU)}, nil
			})
		})
	}
	web := hubApp(t, hub, "web", "web-1", nil)
	got, err := snodra.ScatterGather[stockCount](within(t, 10*time.Second), web.Queries(), countStock{SKU: "abc"})
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	var instances []string
	for _, p := range got.Parts {
		if p.Err != nil || p.Service != "inventory-service" || p.Value.Instance != p.Instance || p.Value.Count != 3 {
			t.Fatalf("a part: %+v", p)
		}
		instances = append(instances, p.Instance)
	}
	slices.Sort(instances)
	if !slices.Equal(instances, []string{"inventory-1", "inventory-2"}) || got.Targets != 2 || got.Failed != 0 || got.TimedOut != 0 {
		t.Fatalf("the gather: %+v", got)
	}
}

func TestAStreamingQueryYieldsEveryItem(t *testing.T) {
	hub := snodratest.NewHub(t)
	hubApp(t, hub, "orders-service", "orders-1", func(app *snodra.App) error {
		return snodra.StreamingQueryHandler(app, func(ctx context.Context, q listLines, w *snodra.StreamWriter[string]) error {
			for i := range 5 {
				if err := w.Send(ctx, q.OrderID+"/"+string(rune('a'+i))); err != nil {
					return err
				}
			}
			return nil
		})
	})
	web := hubApp(t, hub, "web", "web-1", nil)
	var lines []string
	for line, err := range snodra.Stream[string](within(t, 10*time.Second), web.Queries(), listLines{OrderID: "o-1"}, snodra.InitialCredit(2)) {
		if err != nil {
			t.Fatalf("Stream: %v", err)
		}
		lines = append(lines, line)
	}
	if !slices.Equal(lines, []string{"o-1/a", "o-1/b", "o-1/c", "o-1/d", "o-1/e"}) {
		t.Fatalf("the lines: %v", lines)
	}
}

func TestASubscriptionReceivesItsUpdates(t *testing.T) {
	hub := snodratest.NewHub(t)
	var updates *snodra.Updates[watchOrder, orderView]
	hubApp(t, hub, "orders-service", "orders-1", func(app *snodra.App) error {
		var err error
		updates, err = snodra.SubscriptionQueryHandler[watchOrder, orderView, orderView](app, func(_ context.Context, q watchOrder) (orderView, error) {
			return orderView{Status: "placed"}, nil
		})
		return err
	})
	web := hubApp(t, hub, "web", "web-1", nil)
	ctx := within(t, 10*time.Second)
	sub, err := snodra.Subscribe[orderView, orderView](ctx, web.Queries(), watchOrder{OrderID: "o-1"})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer sub.Close()
	if sub.Initial.Status != "placed" {
		t.Fatalf("the initial result: %+v", sub.Initial)
	}
	go func() {
		for _, s := range []string{"paid", "shipped"} {
			updates.Emit(func(q watchOrder) bool { return q.OrderID == "o-1" }, orderView{Status: s})
		}
		updates.Complete(nil)
	}()
	var seen []string
	for u, err := range sub.Updates() {
		if err != nil {
			t.Fatalf("Updates: %v", err)
		}
		seen = append(seen, u.Status)
	}
	if !slices.Equal(seen, []string{"paid", "shipped"}) {
		t.Fatalf("the updates: %v", seen)
	}
}

func TestAProcessorControlReachesItsInstance(t *testing.T) {
	hub := snodratest.NewHub(t)
	hubApp(t, hub, "shipping-service", "shipping-1", func(app *snodra.App) error {
		return snodra.EventHandler(app, func(context.Context, orderPlaced) error { return nil }, snodra.ProcessingGroup("shipping"))
	}, snodra.WithStore(snodra.NewMemoryMessageStore()), snodra.WithEventStore(snodra.NewMemoryEventStore()))
	ctx := within(t, 15*time.Second)

	paused, err := hub.Control(ctx, "shipping-1", snodratest.ControlRequest{Processor: "shipping", Action: snodratest.ControlPause})
	if err != nil {
		t.Fatalf("Control: %v", err)
	}
	if paused.Result != snodratest.ControlOK || paused.ControlID == "" {
		t.Fatalf("the pause: %+v", paused)
	}

	listed, err := hub.Control(ctx, "shipping-1", snodratest.ControlRequest{
		ControlID: "list-1", Processor: "shipping", Action: snodratest.ControlDeadLetterList, Limit: 10,
	})
	if err != nil {
		t.Fatalf("Control: %v", err)
	}
	if listed.ControlID != "list-1" || listed.Result != snodratest.ControlDeadLetters || listed.DeadLetterTotal != 0 || len(listed.DeadLetters) != 0 {
		t.Fatalf("the list: %+v", listed)
	}

	unknown, err := hub.Control(ctx, "shipping-1", snodratest.ControlRequest{Processor: "billing", Action: snodratest.ControlResume})
	if err != nil {
		t.Fatalf("Control: %v", err)
	}
	if unknown.Result != snodratest.ControlRefused || unknown.Refusal != snodratest.RefusalUnknownProcessor || unknown.Message == "" {
		t.Fatalf("the refusal: %+v", unknown)
	}

	if _, err := hub.Control(ctx, "nobody", snodratest.ControlRequest{Processor: "shipping", Action: snodratest.ControlPause}); err == nil {
		t.Fatal("a control of an instance that is not connected succeeded")
	}
}

func TestANoticeReachesTheInstancesCallback(t *testing.T) {
	hub := snodratest.NewHub(t)
	heard := make(chan snodra.Notice, 1)
	hubApp(t, hub, "orders-service", "orders-1", nil, snodra.OnNotice(func(n snodra.Notice) { heard <- n }))
	retire := time.UnixMilli(1_800_000_000_000)
	err := hub.Notify("orders-1", snodra.Notice{Kind: snodra.NoticeDeprecated, Type: "orders.PlaceOrder",
		PayloadVersion: 1, ResponseVersion: 1, Message: "use v2", RetireAt: retire})
	if err != nil {
		t.Fatalf("Notify: %v", err)
	}
	select {
	case n := <-heard:
		if n.Kind != snodra.NoticeDeprecated || n.Type != "orders.PlaceOrder" || n.Message != "use v2" || !n.RetireAt.Equal(retire) || n.HubID == "" {
			t.Fatalf("notice %+v", n)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the callback heard nothing")
	}
	if err := hub.Notify("nobody", snodra.Notice{Type: "orders.PlaceOrder"}); err == nil {
		t.Fatal("a notice to an instance that is not connected succeeded")
	}
}
