package snodra

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/snodra/snodra-messaging-go/internal/seam"
)

// An app without hubs needs no hub address, starts its event side on the stores (the relay
// publishes, the processors consume) and stops at once; a request for a type it does not handle
// fails as never sent, naming why.
func TestAnAppWithoutHubsRunsItsEventsAndStops(t *testing.T) {
	store := NewMemoryMessageStore()
	events := NewMemoryEventStore()
	app, err := New(Service("orders-service"), withoutHubs(), WithStore(store), WithEventStore(events),
		Logger(testLogger()), withEventSettings(consumerSettings()))
	if err != nil {
		t.Fatalf("New without a hub: %v", err)
	}
	handled := make(chan string, 1)
	if err := HandleEvent(app, func(ctx context.Context, e OrderPlaced) error {
		handled <- e.OrderID
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := Publish(context.Background(), app, OrderPlaced{OrderID: "o-1"}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	select {
	case id := <-handled:
		is(t, id, "o-1")
	case <-time.After(10 * time.Second):
		t.Fatal("the published event was not handled")
	}
	if _, err := Send[Empty](context.Background(), app, resolveOrder{OrderID: "o-1"}); !errors.Is(err, ErrNeverSent) {
		t.Fatalf("a remote command without hubs: %v", err)
	}
	is(t, len(app.HubIDs()), 0)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	started := time.Now()
	if err := app.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if took := time.Since(started); took > 5*time.Second {
		t.Fatalf("Shutdown took %v", took)
	}
	select {
	case <-app.handlerCtx.Done():
	default:
		t.Fatal("Shutdown left the handlers' context running")
	}
}

// The seam is set for the test kit, and its hooks reach the unexported parts they name.
func TestTheSeamIsSet(t *testing.T) {
	if seam.SetClock == nil || seam.PrepareSagas == nil || seam.DeliverSagaEvent == nil || seam.FireDeadline == nil ||
		seam.Encode == nil || seam.EventVersion == nil || seam.Describe == nil || seam.WithoutHubs == nil ||
		seam.StoreMark == nil || seam.DispatchSince == nil || seam.ScheduledDeadlines == nil || seam.LiveSagas == nil ||
		seam.ProcessedIDs == nil || seam.SagaCorrelationHeader != sagaCorrelationHeader {
		t.Fatal("a seam hook is not set")
	}
	if _, ok := seam.WithoutHubs().(Option); !ok {
		t.Fatal("WithoutHubs is not an Option")
	}
	app := newApp(t, Hubs("127.0.0.1:1"), WithStore(NewMemoryMessageStore()), WithEventStore(NewMemoryEventStore()),
		EventsSource("orders.events"))
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	seam.SetClock(app, func() time.Time { return at })
	is(t, app.now(), at)
	info := seam.Describe(app)
	is(t, info.Service, "orders-service")
	is(t, info.Source, "orders.events")
	if info.Store != app.cfg.store || info.EventStore != app.cfg.eventStore {
		t.Fatalf("Describe: %+v", info)
	}
	typ, payload, err := seam.Encode(app, resolveOrder{OrderID: "o-1"})
	if err != nil || typ != "orders.ResolveOrder" || string(payload) != `{"orderId":"o-1"}` {
		t.Fatalf("Encode: %s %s %v", typ, payload, err)
	}
	if version, err := seam.EventVersion(OrderPlaced{}); err != nil || version != 1 {
		t.Fatalf("EventVersion: %d %v", version, err)
	}
	if err := seam.PrepareSagas(app); err == nil {
		t.Fatal("PrepareSagas without a saga")
	}
}
