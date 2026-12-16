package snodra

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// sagaFailuresApp is a started app with an "orders" saga that starts on OrderPlaced and fails for
// the order ids in broken, and a "shipping" saga that always fails on it; the saga stage is driven
// by the test.
func sagaFailuresApp(t *testing.T) (*App, *MemoryMessageStore, *recorder, *brokenOrders) {
	t.Helper()
	store := NewMemoryMessageStore()
	app, rec, broken := sagaFailuresAppOn(t, store, &brokenOrders{ids: map[string]bool{}})
	return app, store, rec, broken
}

// sagaFailuresAppOn is sagaFailuresApp on store, failing for broken's ids, with opts.
func sagaFailuresAppOn(t *testing.T, store *MemoryMessageStore, broken *brokenOrders, opts ...Option) (*App, *recorder, *brokenOrders) {
	t.Helper()
	rec := &recorder{}
	settings := consumerSettings()
	settings.sagaInitialBackoff = ms
	settings.sagaHandlerPause = ms
	all := append([]Option{WithStore(store), WithEventStore(NewMemoryEventStore()),
		withEventSettings(settings), withTimings(controlTimings()), OutboxEnabled(false), Telemetry(rec)}, opts...)
	app := eventsApp(t, all...)
	if err := HandleSaga[sagaState](app, "orders", func(d *SagaDefinition[sagaState]) {
		d.StartOn(StartedOn(Associate("orderId", func(e OrderPlaced) string { return e.OrderID }),
			func(_ context.Context, _ *SagaContext, state *sagaState, event OrderPlaced) error {
				if broken.has(event.OrderID) {
					return errors.New("the orders saga cannot handle " + event.OrderID)
				}
				state.Orders++
				return nil
			}))
	}); err != nil {
		t.Fatal(err)
	}
	if err := HandleSaga[sagaState](app, "shipping", func(d *SagaDefinition[sagaState]) {
		d.StartOn(StartedOn(Associate("orderId", func(e OrderPlaced) string { return e.OrderID }),
			func(context.Context, *SagaContext, *sagaState, OrderPlaced) error {
				return errors.New("the shipping saga is broken")
			}))
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	return app, rec, broken
}

// brokenOrders is the order ids the orders saga fails on.
type brokenOrders struct {
	mu  sync.Mutex
	ids map[string]bool
}

func (b *brokenOrders) set(id string, broken bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ids[id] = broken
}

func (b *brokenOrders) has(id string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.ids[id]
}

// sagaOrderEvent runs the saga stage for an OrderPlaced of orderID with the event id eventID.
func sagaOrderEvent(t *testing.T, app *App, eventID, orderID string) {
	t.Helper()
	msg := sagaMessage{id: eventID, typeName: "orders.OrderPlaced", correlationID: "c-" + eventID,
		headers: map[string]string{HeaderCorrelationID: "c-" + eventID, HeaderID: eventID}}
	if _, err := app.sagaRuntime.process(context.Background(), msg, []byte(`{"orderId":"`+orderID+`"}`)); err != nil {
		t.Fatalf("process %s: %v", eventID, err)
	}
}

// liveOrders is how many live orders sagas orderID has.
func liveOrders(t *testing.T, store *MemoryMessageStore, orderID string) int {
	t.Helper()
	live, err := store.Sagas().Sagas.FindLive(context.Background(), "orders", "orderId", orderID)
	if err != nil {
		t.Fatal(err)
	}
	return len(live)
}

func TestAParkedEventIsListedByType(t *testing.T) {
	app, _, _, broken := sagaFailuresApp(t)
	broken.set("o-1", true)
	sagaOrderEvent(t, app, "e-1", "o-1")
	ctx := context.Background()

	orders, err := app.SagaFailures().List(ctx, "orders")
	if err != nil {
		t.Fatal(err)
	}
	if len(orders) != 1 {
		t.Fatalf("the orders failures: %+v", orders)
	}
	failure := orders[0]
	is(t, failure.ID, "orders:e-1")
	is(t, failure.SagaType, "orders")
	is(t, failure.EventID, "e-1")
	is(t, failure.EventType, "orders.OrderPlaced")
	is(t, failure.Payload, `{"orderId":"o-1"}`)
	is(t, failure.Attempts, 2)
	if !strings.Contains(failure.Error, "cannot handle o-1") {
		t.Fatalf("the error: %q", failure.Error)
	}
	all, err := app.SagaFailures().List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	types := map[string]bool{}
	for _, failure := range all {
		types[failure.SagaType] = true
	}
	if len(all) != 2 || !types["orders"] || !types["shipping"] {
		t.Fatalf("every failure: %+v", all)
	}
	none, err := app.SagaFailures().List(ctx, "billing")
	if err != nil || len(none) != 0 {
		t.Fatalf("a type without failures: %+v, %v", none, err)
	}
}

func TestARetryAppliesTheEventAndDeletesTheFailure(t *testing.T) {
	app, store, rec, broken := sagaFailuresApp(t)
	broken.set("o-1", true)
	sagaOrderEvent(t, app, "e-1", "o-1")
	is(t, liveOrders(t, store, "o-1"), 0)
	before := len(rec.sagaLines())

	broken.set("o-1", false)
	applied, err := app.SagaFailures().Retry(context.Background(), "orders:e-1")
	if err != nil || !applied {
		t.Fatalf("Retry: %t, %v", applied, err)
	}
	is(t, liveOrders(t, store, "o-1"), 1)
	if failure, err := store.Sagas().Failures.Find(context.Background(), "orders:e-1"); err != nil || failure != nil {
		t.Fatalf("the failure after its retry: %+v, %v", failure, err)
	}
	// The re-applied event is counted as a delivery's would be: the instance it started and the
	// handled event, nothing more.
	is(t, strings.Join(rec.sagaLines()[before:], "|"), "started orders|event orders handled")
	// The marker parking left stays: a redelivery of the record applies nothing again.
	sagaOrderEvent(t, app, "e-1", "o-1")
	is(t, liveOrders(t, store, "o-1"), 1)

	// Applied once: a second retry finds nothing.
	applied, err = app.SagaFailures().Retry(context.Background(), "orders:e-1")
	if err != nil || applied {
		t.Fatalf("a second Retry: %t, %v", applied, err)
	}
	is(t, liveOrders(t, store, "o-1"), 1)

	// A failure of a saga type this service does not run is refused and left as it was.
	foreign := SagaFailure{ID: "billing:e-9", SagaType: "billing", EventID: "e-9", EventType: "orders.OrderPlaced",
		Payload: `{"orderId":"o-9"}`, Error: "boom", Attempts: 2}
	if err := store.Sagas().Failures.Save(context.Background(), foreign); err != nil {
		t.Fatal(err)
	}
	if _, err := app.SagaFailures().Retry(context.Background(), foreign.ID); !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "billing") {
		t.Fatalf("Retry of a type this service does not run: %v", err)
	}
	if kept, err := store.Sagas().Failures.Find(context.Background(), foreign.ID); err != nil || kept == nil || kept.Attempts != 2 {
		t.Fatalf("the foreign failure changed: %+v, %v", kept, err)
	}
}

func TestARetryThatFailsAgainKeepsOneFailure(t *testing.T) {
	app, store, rec, broken := sagaFailuresApp(t)
	broken.set("o-1", true)
	sagaOrderEvent(t, app, "e-1", "o-1")
	first, err := store.Sagas().Failures.Find(context.Background(), "orders:e-1")
	if err != nil || first == nil {
		t.Fatalf("the failure: %+v, %v", first, err)
	}
	before := len(rec.sagaLines())

	applied, err := app.SagaFailures().Retry(context.Background(), "orders:e-1")
	if err != nil || applied {
		t.Fatalf("Retry: %t, %v", applied, err)
	}
	orders, err := app.SagaFailures().List(context.Background(), "orders")
	if err != nil || len(orders) != 1 {
		t.Fatalf("the failures: %+v, %v", orders, err)
	}
	again := orders[0]
	is(t, again.ID, first.ID)
	is(t, again.Attempts, first.Attempts+2)
	is(t, again.FirstFailedAt.Equal(first.FirstFailedAt), true)
	if again.LastFailedAt.Before(first.LastFailedAt) {
		t.Fatalf("the last failure: %v before %v", again.LastFailedAt, first.LastFailedAt)
	}
	is(t, liveOrders(t, store, "o-1"), 0)
	// Failing again is not a second parking.
	is(t, len(rec.sagaLines()[before:]), 0)
}

func TestRetryAllAnswersHowManyWereApplied(t *testing.T) {
	app, store, _, broken := sagaFailuresApp(t)
	for _, id := range []string{"o-1", "o-2", "o-3"} {
		broken.set(id, true)
		sagaOrderEvent(t, app, "e-"+id, id)
	}
	broken.set("o-1", false)
	broken.set("o-3", false)
	applied, err := app.SagaFailures().RetryAll(context.Background(), "orders")
	if err != nil {
		t.Fatal(err)
	}
	is(t, applied, 2)
	orders, err := app.SagaFailures().List(context.Background(), "orders")
	if err != nil || len(orders) != 1 || orders[0].ID != "orders:e-o-2" {
		t.Fatalf("the failures left: %+v, %v", orders, err)
	}
	is(t, liveOrders(t, store, "o-1"), 1)
	is(t, liveOrders(t, store, "o-3"), 1)
	// The shipping failures were not touched.
	shipping, err := app.SagaFailures().List(context.Background(), "shipping")
	if err != nil || len(shipping) != 3 {
		t.Fatalf("the shipping failures: %+v, %v", shipping, err)
	}

	// A type this service does not run: refused when it has failures, none touched.
	foreign := SagaFailure{ID: "billing:e-9", SagaType: "billing", EventID: "e-9", EventType: "orders.OrderPlaced",
		Payload: `{"orderId":"o-9"}`, Error: "boom", Attempts: 2}
	if err := store.Sagas().Failures.Save(context.Background(), foreign); err != nil {
		t.Fatal(err)
	}
	if _, err := app.SagaFailures().RetryAll(context.Background(), "billing"); !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "billing") {
		t.Fatalf("RetryAll of a type this service does not run: %v", err)
	}
	if n, err := app.SagaFailures().RetryAll(context.Background(), "returns"); err != nil || n != 0 {
		t.Fatalf("RetryAll of a type without failures: %d, %v", n, err)
	}
}

func TestDiscardDeletesTheFailure(t *testing.T) {
	app, store, _, broken := sagaFailuresApp(t)
	broken.set("o-1", true)
	sagaOrderEvent(t, app, "e-1", "o-1")
	deleted, err := app.SagaFailures().Discard(context.Background(), "orders:e-1")
	if err != nil || !deleted {
		t.Fatalf("Discard: %t, %v", deleted, err)
	}
	if failure, err := store.Sagas().Failures.Find(context.Background(), "orders:e-1"); err != nil || failure != nil {
		t.Fatalf("the discarded failure: %+v, %v", failure, err)
	}
	deleted, err = app.SagaFailures().Discard(context.Background(), "orders:e-1")
	if err != nil || deleted {
		t.Fatalf("Discard of a gone failure: %t, %v", deleted, err)
	}
	// The discarded event keeps its marker: redelivered, it is not applied.
	broken.set("o-1", false)
	sagaOrderEvent(t, app, "e-1", "o-1")
	is(t, liveOrders(t, store, "o-1"), 0)
}

// Two retries of one failure at once apply the event once.
func TestTwoRetriesOfOneFailureApplyItOnce(t *testing.T) {
	app, store, _, broken := sagaFailuresApp(t)
	broken.set("o-1", true)
	sagaOrderEvent(t, app, "e-1", "o-1")
	broken.set("o-1", false)
	var wg sync.WaitGroup
	results := make(chan bool, 4)
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			applied, err := app.SagaFailures().Retry(context.Background(), "orders:e-1")
			if err != nil {
				t.Error(err)
			}
			results <- applied
		}()
	}
	wg.Wait()
	close(results)
	applied := 0
	for result := range results {
		if result {
			applied++
		}
	}
	is(t, applied, 1)
	is(t, liveOrders(t, store, "o-1"), 1)
}

// Every call takes the caller's context: one that ended fails and changes nothing.
func TestASagaFailureCallHonoursItsContext(t *testing.T) {
	app, store, _, broken := sagaFailuresApp(t)
	broken.set("o-1", true)
	sagaOrderEvent(t, app, "e-1", "o-1")
	broken.set("o-1", false)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	failures := app.SagaFailures()
	if _, err := failures.Retry(ctx, "orders:e-1"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Retry: %v", err)
	}
	if _, err := failures.RetryAll(ctx, "orders"); !errors.Is(err, context.Canceled) {
		t.Fatalf("RetryAll: %v", err)
	}
	if _, err := failures.Discard(ctx, "orders:e-1"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Discard: %v", err)
	}
	if _, err := failures.List(ctx, ""); !errors.Is(err, context.Canceled) {
		t.Fatalf("List: %v", err)
	}
	if kept, err := store.Sagas().Failures.Find(context.Background(), "orders:e-1"); err != nil || kept == nil {
		t.Fatalf("a cancelled call changed the failure: %+v, %v", kept, err)
	}
	is(t, liveOrders(t, store, "o-1"), 0)
}

// Two instances on one message store retrying one parked event apply it at most once: each
// attempt deletes the failure in the transaction that applies the event (the in-process wait does
// not reach across instances).
func TestTwoInstancesRetryingOneFailureApplyItOnce(t *testing.T) {
	store := NewMemoryMessageStore()
	broken := &brokenOrders{ids: map[string]bool{}}
	first, _, _ := sagaFailuresAppOn(t, store, broken, InstanceID("i-1"))
	second, _, _ := sagaFailuresAppOn(t, store, broken, InstanceID("i-2"))
	broken.set("o-1", true)
	sagaOrderEvent(t, first, "e-1", "o-1")
	broken.set("o-1", false)

	applied := 0
	for round := 0; round < 20; round++ {
		if failure, err := store.Sagas().Failures.Find(context.Background(), "orders:e-1"); err != nil {
			t.Fatal(err)
		} else if failure == nil {
			break
		}
		results := make(chan bool, 2)
		var wg sync.WaitGroup
		for _, app := range []*App{first, second} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ok, err := app.SagaFailures().Retry(context.Background(), "orders:e-1")
				if err != nil {
					t.Error(err)
				}
				results <- ok
			}()
		}
		wg.Wait()
		close(results)
		for ok := range results {
			if ok {
				applied++
			}
		}
		if applied > 1 || liveOrders(t, store, "o-1") > 1 {
			t.Fatalf("round %d: applied more than once (%d answered applied, %d instances)",
				round, applied, liveOrders(t, store, "o-1"))
		}
	}
	is(t, applied, 1)
	is(t, liveOrders(t, store, "o-1"), 1)
	for _, app := range []*App{first, second} {
		if ok, err := app.SagaFailures().Retry(context.Background(), "orders:e-1"); err != nil || ok {
			t.Fatalf("a retry after it was applied: %t, %v", ok, err)
		}
	}
}

// A re-apply chooses the handlers as a delivery does: for a saga type that starts on two event
// types, the parked event's own start handler starts the instance, and the other type's does not
// run.
func TestARetryOfASagaThatStartsOnTwoEventTypesRunsTheEventsOwnStart(t *testing.T) {
	store := NewMemoryMessageStore()
	settings := consumerSettings()
	settings.sagaInitialBackoff = ms
	settings.sagaHandlerPause = ms
	app := eventsApp(t, WithStore(store), WithEventStore(NewMemoryEventStore()),
		withEventSettings(settings), withTimings(controlTimings()), OutboxEnabled(false))
	var mu sync.Mutex
	var ran []string
	var shippedBroken atomic.Bool
	shippedBroken.Store(true)
	if err := HandleSaga[sagaState](app, "orders", func(d *SagaDefinition[sagaState]) {
		d.StartOn(StartedOn(Associate("orderId", func(e OrderPlaced) string { return e.OrderID }),
			func(_ context.Context, _ *SagaContext, state *sagaState, _ OrderPlaced) error {
				mu.Lock()
				ran = append(ran, "placed")
				mu.Unlock()
				state.Step = "placed"
				return nil
			}))
		d.StartOn(StartedOn(Associate("orderId", func(e OrderShipped) string { return e.OrderID }),
			func(_ context.Context, _ *SagaContext, state *sagaState, _ OrderShipped) error {
				mu.Lock()
				ran = append(ran, "shipped")
				mu.Unlock()
				if shippedBroken.Load() {
					return errors.New("cannot start on a shipment yet")
				}
				state.Step = "shipped"
				return nil
			}))
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if _, err := app.sagaRuntime.process(context.Background(), sagaMessage{id: "e-1", typeName: "orders.OrderShipped",
		headers: map[string]string{HeaderCorrelationID: "c-1"}}, []byte(`{"orderId":"o-1"}`)); err != nil {
		t.Fatal(err)
	}
	if failure, err := store.Sagas().Failures.Find(context.Background(), "orders:e-1"); err != nil || failure == nil {
		t.Fatalf("the parked shipment: %+v, %v", failure, err)
	}
	mu.Lock()
	ran = nil
	mu.Unlock()

	shippedBroken.Store(false)
	applied, err := app.SagaFailures().Retry(context.Background(), "orders:e-1")
	if err != nil || !applied {
		t.Fatalf("Retry: %t, %v", applied, err)
	}
	mu.Lock()
	is(t, strings.Join(ran, ","), "shipped")
	mu.Unlock()
	live, err := store.Sagas().Sagas.FindLive(context.Background(), "orders", "orderId", "o-1")
	if err != nil || len(live) != 1 {
		t.Fatalf("live: %+v, %v", live, err)
	}
	if state, _ := sagaStateOf(t, store, live[0].ID); state.Step != "shipped" {
		t.Fatalf("the saga: %+v", state)
	}
}
