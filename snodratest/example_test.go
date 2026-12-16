package snodratest_test

import (
	"context"
	"testing"
	"time"

	snodra "github.com/snodra/snodra-messaging-go"
	"github.com/snodra/snodra-messaging-go/snodratest"
)

// The regions below are the snippets of the Go testing page (the site's): each one is compiled,
// and run, here.

type OrderPlaced struct {
	OrderID string `json:"orderId"`
	Cents   int64  `json:"cents"`
}

func (OrderPlaced) MessageType() string { return "orders.OrderPlaced" }

type ChargeConfirmed struct {
	PaymentRef string `json:"paymentRef"`
}

func (ChargeConfirmed) MessageType() string { return "payments.ChargeConfirmed" }

type RequestCharge struct {
	PaymentRef string `json:"paymentRef"`
	Cents      int64  `json:"cents"`
}

func (RequestCharge) MessageType() string { return "payments.RequestCharge" }

type ShipOrder struct {
	OrderID string `json:"orderId"`
}

func (ShipOrder) MessageType() string { return "orders.ShipOrder" }

type PaymentTimedOut struct {
	OrderID string `json:"orderId"`
}

func (PaymentTimedOut) MessageType() string { return "payments.PaymentTimedOut" }

type OrderShipped struct {
	OrderID string `json:"orderId"`
}

func (OrderShipped) MessageType() string { return "orders.OrderShipped" }

type PaymentState struct {
	OrderID string `json:"orderId"`
}

// snippet:begin payment-saga
// paymentSaga charges an order, ships it once the charge is confirmed, and gives up after 15
// minutes.
func paymentSaga(d *snodra.SagaDefinition[PaymentState]) {
	d.StartOn(snodra.StartedOn(snodra.Associate("orderId", func(e OrderPlaced) string { return e.OrderID }),
		func(_ context.Context, saga *snodra.SagaContext, state *PaymentState, e OrderPlaced) error {
			state.OrderID = e.OrderID
			saga.AssociateWith("paymentRef", "pay-"+e.OrderID)
			if _, err := saga.Deadlines().Schedule(15*time.Minute, "charge-timeout", nil); err != nil {
				return err
			}
			return saga.Send(RequestCharge{PaymentRef: "pay-" + e.OrderID, Cents: e.Cents}, e.OrderID)
		}))
	d.On(snodra.HandledOn(snodra.Associate("paymentRef", func(e ChargeConfirmed) string { return e.PaymentRef }),
		func(_ context.Context, saga *snodra.SagaContext, state *PaymentState, _ ChargeConfirmed) error {
			return saga.Send(ShipOrder{OrderID: state.OrderID}, state.OrderID)
		}).Ending())
	d.OnDeadline(snodra.Deadline("charge-timeout",
		func(_ context.Context, saga *snodra.SagaContext, state *PaymentState, _ struct{}) error {
			return saga.Publish(PaymentTimedOut{OrderID: state.OrderID}, state.OrderID)
		}).Ending())
}

// snippet:end

// snippet:begin saga-fixture
func TestAnOrderIsChargedThenTimesOut(t *testing.T) {
	at := time.Date(2026, 11, 3, 10, 0, 0, 0, time.UTC)
	snodratest.NewSagaFixture(t, "payments", paymentSaga).
		GivenCurrentTime(at).
		WhenEvent(OrderPlaced{OrderID: "o1", Cents: 42}).
		ExpectActiveSagas(1).
		ExpectAssociation("paymentRef", "pay-o1").
		ExpectDispatchedCommands(RequestCharge{PaymentRef: "pay-o1", Cents: 42}).
		ExpectScheduledDeadline("charge-timeout", at.Add(15*time.Minute)).
		WhenTimeElapses(15 * time.Minute).
		ExpectPublishedEvents(PaymentTimedOut{OrderID: "o1"}).
		ExpectSagaEnded()
}

func TestAConfirmedChargeShipsTheOrder(t *testing.T) {
	snodratest.NewSagaFixture(t, "payments", paymentSaga).
		GivenEvents(OrderPlaced{OrderID: "o1", Cents: 42}).
		WhenEvent(ChargeConfirmed{PaymentRef: "pay-o1"}).
		ExpectDispatchedCommands(ShipOrder{OrderID: "o1"}).
		ExpectSagaEnded().
		ExpectNoScheduledDeadlines()
}

// snippet:end

// snippet:begin in-memory
// registerShipping is the service's own registration: it ships every order it is told of.
func registerShipping(app *snodra.App) error {
	return snodra.EventHandler(app, func(ctx context.Context, e OrderPlaced) error {
		return snodra.Publish(ctx, app.Events(), OrderShipped{OrderID: e.OrderID}, snodra.Key(e.OrderID))
	}, snodra.ProcessingGroup("shipping"))
}

func TestAPlacedOrderIsShipped(t *testing.T) {
	m := snodratest.NewInMemory(t, registerShipping, snodra.ServiceName("shipping-service"))
	id := m.Publish(OrderPlaced{OrderID: "o1", Cents: 42}, "o1", nil)
	m.AwaitProcessed(id, "shipping", 10*time.Second)
	shipped := m.AwaitPublished(1, 10*time.Second)
	if got := shipped[0].Headers[snodra.HeaderType]; got != "orders.OrderShipped" {
		t.Fatalf("the service published %s", got)
	}
	if letters := m.DeadLetters("shipping"); len(letters) != 0 {
		t.Fatalf("dead letters: %+v", letters)
	}
}

// snippet:end

// snippet:begin hub
// startOn starts a service on the in-process hub, waits until the hub registered it and stops it
// when the test ends.
func startOn(t *testing.T, hub *snodratest.Hub, service string, register func(*snodra.App) error) *snodra.App {
	t.Helper()
	app, err := snodra.New(snodra.ServiceName(service), snodra.HubAddress(hub.Address()))
	if err != nil {
		t.Fatal(err)
	}
	if err := register(app); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.Shutdown(context.Background()) })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := app.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	return app
}

func TestAnOrderIsShippedThroughTheHub(t *testing.T) {
	hub := snodratest.NewHub(t)
	startOn(t, hub, "shipping-service", func(app *snodra.App) error {
		return snodra.CommandHandler(app, func(_ context.Context, c ShipOrder) (OrderShipped, error) {
			return OrderShipped(c), nil
		})
	})
	orders := startOn(t, hub, "orders-service", func(*snodra.App) error { return nil })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	shipped, err := snodra.Send[OrderShipped](ctx, orders.Commands(), ShipOrder{OrderID: "o1"})
	if err != nil || shipped.OrderID != "o1" {
		t.Fatalf("shipped %+v, %v", shipped, err)
	}
}

// snippet:end
