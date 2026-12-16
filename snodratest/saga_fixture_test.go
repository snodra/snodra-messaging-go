package snodratest_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	snodra "github.com/snodra/snodra-messaging-go"
	"github.com/snodra/snodra-messaging-go/snodratest"
)

// A small order saga: an order asks for its payment, reminds every five minutes and is cancelled
// when it is not paid within twelve; a payment (found by the reference the order's header gave)
// ships it, and the shipment completes it. A failed payment request cancels it.

type orderPlaced struct {
	OrderID string `json:"orderId"`
	Cents   int64  `json:"cents"`
}

func (orderPlaced) MessageType() string { return "orders.OrderPlaced" }

type paymentReceived struct {
	PaymentRef string `json:"paymentRef"`
}

func (paymentReceived) MessageType() string { return "orders.PaymentReceived" }

type orderShipped struct {
	OrderID string `json:"orderId"`
}

func (orderShipped) MessageType() string { return "orders.OrderShipped" }

type requestPayment struct {
	OrderID string `json:"orderId"`
	Cents   int64  `json:"cents"`
}

func (requestPayment) MessageType() string { return "orders.RequestPayment" }

type shipOrder struct {
	OrderID string `json:"orderId"`
}

func (shipOrder) MessageType() string { return "orders.ShipOrder" }

type paymentReminder struct {
	OrderID string `json:"orderId"`
	N       int    `json:"n"`
}

func (paymentReminder) MessageType() string { return "orders.PaymentReminder" }

type orderCancelled struct {
	OrderID string `json:"orderId"`
	Reason  string `json:"reason"`
}

func (orderCancelled) MessageType() string { return "orders.OrderCancelled" }

type orderCompleted struct {
	OrderID string `json:"orderId"`
}

func (orderCompleted) MessageType() string { return "orders.OrderCompleted" }

type orderState struct {
	OrderID   string `json:"orderId"`
	Cents     int64  `json:"cents"`
	Reminders int    `json:"reminders"`
}

const (
	reminderEvery = 5 * time.Minute
	payWithin     = 12 * time.Minute
)

func orderSaga(d *snodra.SagaDefinition[orderState]) {
	d.StartOn(snodra.StartedOn(snodra.Associate("orderId", func(e orderPlaced) string { return e.OrderID }),
		func(ctx context.Context, saga *snodra.SagaContext, state *orderState, e orderPlaced) error {
			state.OrderID, state.Cents = e.OrderID, e.Cents
			if info, ok := snodra.MessageFrom(ctx); ok && info.Headers["payment-ref"] != "" {
				saga.AssociateWith("paymentRef", info.Headers["payment-ref"])
			}
			if _, err := saga.Deadlines().Schedule(payWithin, "payment-timeout", nil); err != nil {
				return err
			}
			if _, err := saga.Deadlines().Schedule(reminderEvery, "payment-reminder", nil); err != nil {
				return err
			}
			return saga.Send(requestPayment(e), e.OrderID)
		}))
	d.On(snodra.HandledOn(snodra.Associate("paymentRef", func(e paymentReceived) string { return e.PaymentRef }),
		func(_ context.Context, saga *snodra.SagaContext, state *orderState, _ paymentReceived) error {
			saga.Deadlines().CancelAll("payment-timeout")
			saga.Deadlines().CancelAll("payment-reminder")
			return saga.Send(shipOrder{OrderID: state.OrderID}, state.OrderID)
		}))
	d.On(snodra.HandledOn(snodra.Associate("orderId", func(e orderShipped) string { return e.OrderID }),
		func(_ context.Context, saga *snodra.SagaContext, state *orderState, _ orderShipped) error {
			return saga.Publish(orderCompleted{OrderID: state.OrderID}, state.OrderID)
		}).Ending())
	d.OnDeadline(snodra.Deadline("payment-reminder",
		func(_ context.Context, saga *snodra.SagaContext, state *orderState, _ struct{}) error {
			state.Reminders++
			if _, err := saga.Deadlines().Schedule(reminderEvery, "payment-reminder", nil); err != nil {
				return err
			}
			return saga.Publish(paymentReminder{OrderID: state.OrderID, N: state.Reminders}, state.OrderID)
		}))
	d.OnDeadline(snodra.Deadline("payment-timeout",
		func(_ context.Context, saga *snodra.SagaContext, state *orderState, _ struct{}) error {
			return saga.Publish(orderCancelled{OrderID: state.OrderID, Reason: "not paid"}, state.OrderID)
		}).Ending())
	d.OnCommandFailed(snodra.CommandFailed(
		func(_ context.Context, saga *snodra.SagaContext, state *orderState, failed snodra.SagaCommandFailed) error {
			saga.End()
			return saga.Publish(orderCancelled{OrderID: state.OrderID, Reason: string(failed.Reason)}, state.OrderID)
		}))
}

func newOrderFixture(t testing.TB) *snodratest.SagaFixture[orderState] {
	return snodratest.NewSagaFixture(t, "orders", orderSaga)
}

func TestAStartEventStartsOneSagaAndSendsItsCommand(t *testing.T) {
	newOrderFixture(t).
		WhenEvent(orderPlaced{OrderID: "o-1", Cents: 4200}).
		ExpectActiveSagas(1).
		ExpectAssociation("orderId", "o-1").
		ExpectDispatchedCommands(requestPayment{OrderID: "o-1", Cents: 4200}).
		ExpectPublishedEvents().
		ExpectScheduledDeadline("payment-timeout", snodratest.DefaultTime().Add(payWithin))
}

// What the given events caused is not expected; what every When… step after the last Given…
// step caused is, in order.
func TestGivenEventsAreNotPartOfTheExpectations(t *testing.T) {
	newOrderFixture(t).
		GivenEvents(orderPlaced{OrderID: "o-1", Cents: 1}).
		WhenEvent(orderPlaced{OrderID: "o-2", Cents: 2}).
		ExpectActiveSagas(2).
		ExpectDispatchedCommands(requestPayment{OrderID: "o-2", Cents: 2}).
		WhenEvent(orderPlaced{OrderID: "o-3", Cents: 3}).
		ExpectActiveSagas(3).
		ExpectDispatchedCommands(requestPayment{OrderID: "o-2", Cents: 2}, requestPayment{OrderID: "o-3", Cents: 3}).
		GivenCurrentTime(snodratest.DefaultTime()).
		WhenEvent(orderPlaced{OrderID: "o-4", Cents: 4}).
		ExpectDispatchedCommands(requestPayment{OrderID: "o-4", Cents: 4})
}

// The headers of a When… step reach the handler (MessageFrom); an association recorded from one
// finds the saga for a later event that carries the value.
func TestAHeaderAssociationFindsTheSaga(t *testing.T) {
	newOrderFixture(t).
		WhenEventWithHeaders(orderPlaced{OrderID: "o-1", Cents: 4200}, map[string]string{"payment-ref": "pay-1"}).
		ExpectAssociation("paymentRef", "pay-1").
		WhenEvent(paymentReceived{PaymentRef: "pay-1"}).
		ExpectDispatchedCommands(requestPayment{OrderID: "o-1", Cents: 4200}, shipOrder{OrderID: "o-1"}).
		ExpectNoScheduledDeadlines().
		ExpectActiveSagas(1)
}

func TestACommandFailureReachesItsHandler(t *testing.T) {
	newOrderFixture(t).
		GivenEvents(orderPlaced{OrderID: "o-1", Cents: 4200}).
		WhenCommandFailed(requestPayment{OrderID: "o-1", Cents: 4200}, snodra.SagaCommandFailedDenied, "no caller").
		ExpectPublishedEvents(orderCancelled{OrderID: "o-1", Reason: "DENIED"}).
		ExpectDispatchedCommands().
		ExpectSagaEnded().
		ExpectNoScheduledDeadlines()
}

// The failure notice carries the correlation id of the event whose handling sent the command.
func TestACommandFailureKeepsTheCorrelationOfItsCause(t *testing.T) {
	var correlation string
	snodratest.NewSagaFixture(t, "orders", func(d *snodra.SagaDefinition[orderState]) {
		d.StartOn(snodra.StartedOn(snodra.Associate("orderId", func(e orderPlaced) string { return e.OrderID }),
			func(_ context.Context, saga *snodra.SagaContext, _ *orderState, e orderPlaced) error {
				return saga.Send(requestPayment(e), e.OrderID)
			}))
		d.OnCommandFailed(snodra.CommandFailed(
			func(ctx context.Context, _ *snodra.SagaContext, _ *orderState, _ snodra.SagaCommandFailed) error {
				info, _ := snodra.MessageFrom(ctx)
				correlation = info.CorrelationID
				return nil
			}))
	}).
		WhenEventWithHeaders(orderPlaced{OrderID: "o-1", Cents: 4200}, map[string]string{snodra.HeaderCorrelationID: "corr-7"}).
		WhenCommandFailed(requestPayment{OrderID: "o-1", Cents: 4200}, snodra.SagaCommandFailedFailed, "")
	if correlation != "corr-7" {
		t.Fatalf("the failure handler read correlation id %q, want corr-7", correlation)
	}
}

// Elapsed time fires every deadline that falls due, each at its own due time and in due order:
// the reminder at 5 minutes reschedules itself for 10, which fires too, then the timeout at 12
// ends the saga and cancels the reminder due at 15.
func TestElapsedTimeFiresDueDeadlinesInOrder(t *testing.T) {
	newOrderFixture(t).
		GivenEvents(orderPlaced{OrderID: "o-1", Cents: 4200}).
		WhenTimeElapses(4*time.Minute).
		ExpectPublishedEvents().
		WhenTimeElapses(16*time.Minute).
		ExpectPublishedEvents(
			paymentReminder{OrderID: "o-1", N: 1},
			paymentReminder{OrderID: "o-1", N: 2},
			orderCancelled{OrderID: "o-1", Reason: "not paid"}).
		ExpectSagaEnded().
		ExpectNoScheduledDeadlines()
}

func TestAScheduledDeadlineIsExpectedAtItsInstant(t *testing.T) {
	at := time.Date(2026, 11, 3, 10, 0, 0, 0, time.UTC)
	newOrderFixture(t).
		GivenCurrentTime(at).
		WhenEvent(orderPlaced{OrderID: "o-1", Cents: 4200}).
		ExpectScheduledDeadline("payment-reminder", at.Add(5*time.Minute)).
		ExpectScheduledDeadline("payment-timeout", at.Add(12*time.Minute)).
		WhenTimeElapses(5*time.Minute).
		ExpectScheduledDeadline("payment-reminder", at.Add(10*time.Minute)).
		ExpectPublishedEvents(paymentReminder{OrderID: "o-1", N: 1})
}

func TestAnEndedSagaIsExpected(t *testing.T) {
	newOrderFixture(t).
		GivenEvents(orderPlaced{OrderID: "o-1", Cents: 4200}).
		WhenEvent(orderShipped{OrderID: "o-1"}).
		ExpectPublishedEvents(orderCompleted{OrderID: "o-1"}).
		ExpectSagaEnded().
		ExpectActiveSagas(0).
		ExpectNoScheduledDeadlines()
}

// recordingTB records the failures of the fixture under test instead of failing the test. Its
// Fatal family ends the goroutine, as testing.T's does; run the fixture with run.
type recordingTB struct {
	testing.TB
	mu       sync.Mutex
	failures []string
}

func (r *recordingTB) Helper() {}

func (r *recordingTB) Logf(string, ...any) {}

func (r *recordingTB) Log(...any) {}

func (r *recordingTB) Errorf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failures = append(r.failures, fmt.Sprintf(format, args...))
}

func (r *recordingTB) Error(args ...any) { r.Errorf("%s", fmt.Sprint(args...)) }

func (r *recordingTB) Fatalf(format string, args ...any) {
	r.Errorf(format, args...)
	runtime.Goexit()
}

func (r *recordingTB) Fatal(args ...any) { r.Fatalf("%s", fmt.Sprint(args...)) }

func (r *recordingTB) Fail() { r.Errorf("Fail") }

func (r *recordingTB) FailNow() { r.Fatalf("FailNow") }

func (r *recordingTB) Failed() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.failures) > 0
}

// run runs steps on its own goroutine with a recordingTB and returns what failed, and whether the
// steps ran to their end.
func run(t *testing.T, steps func(tb testing.TB)) (failures []string, completed bool) {
	t.Helper()
	rec := &recordingTB{TB: t}
	done := make(chan bool, 1)
	go func() {
		finished := false
		defer func() { done <- finished }()
		steps(rec)
		finished = true
	}()
	select {
	case completed = <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("the fixture did not return")
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return append([]string(nil), rec.failures...), completed
}

// A handler that returns an error fails the test with it, at once: the step does not go on and
// what the handler did is not kept.
func TestAFailingHandlerFailsTheTestWithItsError(t *testing.T) {
	failures, completed := run(t, func(tb testing.TB) {
		snodratest.NewSagaFixture(tb, "orders", func(d *snodra.SagaDefinition[orderState]) {
			d.StartOn(snodra.StartedOn(snodra.Associate("orderId", func(e orderPlaced) string { return e.OrderID }),
				func(_ context.Context, saga *snodra.SagaContext, _ *orderState, e orderPlaced) error {
					if err := saga.Send(requestPayment{OrderID: e.OrderID}, ""); err != nil {
						return err
					}
					return errors.New("the warehouse is closed")
				}))
		}).WhenEvent(orderPlaced{OrderID: "o-1"}).ExpectActiveSagas(0)
	})
	if completed || len(failures) != 1 {
		t.Fatalf("completed %t, failures %q", completed, failures)
	}
	for _, want := range []string{"orders", "orders.OrderPlaced", "the warehouse is closed"} {
		if !strings.Contains(failures[0], want) {
			t.Fatalf("the failure does not name %q: %s", want, failures[0])
		}
	}

	// A failing deadline handler too.
	failures, completed = run(t, func(tb testing.TB) {
		snodratest.NewSagaFixture(tb, "orders", func(d *snodra.SagaDefinition[orderState]) {
			d.StartOn(snodra.StartedOn(snodra.Associate("orderId", func(e orderPlaced) string { return e.OrderID }),
				func(_ context.Context, saga *snodra.SagaContext, _ *orderState, _ orderPlaced) error {
					_, err := saga.Deadlines().Schedule(time.Minute, "late", nil)
					return err
				}))
			d.OnDeadline(snodra.Deadline("late", func(context.Context, *snodra.SagaContext, *orderState, struct{}) error {
				return errors.New("too late")
			}))
		}).GivenEvents(orderPlaced{OrderID: "o-1"}).WhenTimeElapses(time.Hour)
	})
	if completed || len(failures) != 1 || !strings.Contains(failures[0], "'late'") || !strings.Contains(failures[0], "too late") {
		t.Fatalf("completed %t, failures %q", completed, failures)
	}
}

// Each expectation that does not hold fails the test naming what it expected and what it found; a
// command failure of a command never sent, and time elapsing backwards, fail clearly too. A saga
// name with a format verb in it is printed as it is.
func TestAMismatchNamesWhatWasExpectedAndWhatWasFound(t *testing.T) {
	placed := orderPlaced{OrderID: "o-1", Cents: 4200}
	cases := []struct {
		name  string
		steps func(f *snodratest.SagaFixture[orderState])
		want  []string
	}{
		{"commands", func(f *snodratest.SagaFixture[orderState]) {
			f.WhenEvent(placed).ExpectDispatchedCommands(requestPayment{OrderID: "o-1", Cents: 999})
		}, []string{`expected commands [orders.RequestPayment {"cents":999,"orderId":"o-1"}]`,
			`but found [orders.RequestPayment {"cents":4200,"orderId":"o-1"}]`}},
		{"no events", func(f *snodratest.SagaFixture[orderState]) {
			f.GivenEvents(placed).WhenTimeElapses(5 * time.Minute).ExpectPublishedEvents()
		}, []string{"expected no events", `orders.PaymentReminder {"n":1,"orderId":"o-1"}`}},
		{"active sagas", func(f *snodratest.SagaFixture[orderState]) {
			f.WhenEvent(placed).ExpectActiveSagas(2)
		}, []string{"expected 2 active sagas but found 1"}},
		{"association", func(f *snodratest.SagaFixture[orderState]) {
			f.WhenEvent(placed).ExpectAssociation("orderId", "o-2")
		}, []string{"expected a live saga associated with orderId=o-2", "[orderId=o-1]"}},
		{"deadline", func(f *snodratest.SagaFixture[orderState]) {
			f.WhenEvent(placed).ExpectScheduledDeadline("payment-timeout", snodratest.DefaultTime())
		}, []string{"expected a deadline 'payment-timeout' at 2026-01-01T00:00:00Z",
			"'payment-timeout' at 2026-01-01T00:12:00Z"}},
		{"no deadlines", func(f *snodratest.SagaFixture[orderState]) {
			f.WhenEvent(placed).ExpectNoScheduledDeadlines()
		}, []string{"expected no scheduled deadlines but found", "'payment-reminder' at 2026-01-01T00:05:00Z"}},
		{"ended", func(f *snodratest.SagaFixture[orderState]) {
			f.WhenEvent(placed).ExpectSagaEnded()
		}, []string{"expected the saga to have ended but 1 of 1 instances are not ended"}},
		{"never started", func(f *snodratest.SagaFixture[orderState]) {
			f.WhenEvent(orderShipped{OrderID: "o-1"}).ExpectSagaEnded()
		}, []string{"expected the saga to have ended but no instance was ever started"}},
		{"command never sent", func(f *snodratest.SagaFixture[orderState]) {
			f.GivenEvents(placed).WhenCommandFailed(shipOrder{OrderID: "o-1"}, snodra.SagaCommandFailedFailed, "")
		}, []string{`no saga sent orders.ShipOrder {"orderId":"o-1"}`,
			`the commands sent are [orders.RequestPayment {"cents":4200,"orderId":"o-1"}]`}},
		{"time backwards", func(f *snodratest.SagaFixture[orderState]) {
			f.WhenTimeElapses(-time.Second)
		}, []string{"time cannot elapse backwards: -1s"}},
	}
	t.Run("a verb in the saga's name", func(t *testing.T) {
		failures, completed := run(t, func(tb testing.TB) {
			snodratest.NewSagaFixture(tb, "orders-100%d", orderSaga).WhenEvent(placed).ExpectActiveSagas(2)
		})
		if completed || len(failures) != 1 || failures[0] != "orders-100%d: expected 2 active sagas but found 1" {
			t.Fatalf("completed %t, failures %q", completed, failures)
		}
	})
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			failures, completed := run(t, func(tb testing.TB) { c.steps(snodratest.NewSagaFixture(tb, "orders", orderSaga)) })
			if completed || len(failures) != 1 {
				t.Fatalf("completed %t, failures %q", completed, failures)
			}
			if !strings.HasPrefix(failures[0], "orders: ") {
				t.Fatalf("the failure does not name the saga first: %s", failures[0])
			}
			for _, want := range c.want {
				if !strings.Contains(failures[0], want) {
					t.Fatalf("the failure does not say %q:\n%s", want, failures[0])
				}
			}
		})
	}
}

// A definition error fails the test when the fixture is made.
func TestADefinitionErrorFailsTheFixture(t *testing.T) {
	failures, completed := run(t, func(tb testing.TB) {
		snodratest.NewSagaFixture(tb, "orders", func(*snodra.SagaDefinition[orderState]) {})
	})
	if completed || len(failures) != 1 || !strings.Contains(failures[0], "no start handler") {
		t.Fatalf("completed %t, failures %q", completed, failures)
	}
}

// An expectation reads the instances and deadlines after any step: right after a Given… step (where
// the dispatch expectations see nothing yet), and after a Given… step that follows a When… step.
func TestExpectationsReadTheStateAfterAGivenStep(t *testing.T) {
	newOrderFixture(t).
		GivenEvents(orderPlaced{OrderID: "o-1", Cents: 4200}).
		ExpectActiveSagas(1).
		ExpectAssociation("orderId", "o-1").
		ExpectScheduledDeadline("payment-timeout", snodratest.DefaultTime().Add(payWithin)).
		ExpectDispatchedCommands()
	newOrderFixture(t).
		WhenEvent(orderPlaced{OrderID: "o-1", Cents: 4200}).
		GivenCurrentTime(snodratest.DefaultTime().Add(time.Minute)).
		ExpectActiveSagas(1).
		ExpectPublishedEvents().
		WhenEvent(orderShipped{OrderID: "o-1"}).
		ExpectSagaEnded()
}

type tick struct {
	Name string `json:"name"`
	N    int    `json:"n"`
}

func (tick) MessageType() string { return "orders.Tick" }

type tickState struct {
	Ticks int `json:"ticks"`
}

// A deadline that keeps rescheduling itself within one step fails the test once the step fired
// more deadlines than the cap (lowered to 3 here; 10 000 by default).
func TestADeadlineThatKeepsReschedulingItselfFailsTheStep(t *testing.T) {
	defer snodratest.SetMaxDeadlinesPerStep(3)()
	failures, completed := run(t, func(tb testing.TB) {
		snodratest.NewSagaFixture(tb, "ticker", func(d *snodra.SagaDefinition[tickState]) {
			d.StartOn(snodra.StartedOn(snodra.Associate("orderId", func(e orderPlaced) string { return e.OrderID }),
				func(_ context.Context, saga *snodra.SagaContext, _ *tickState, _ orderPlaced) error {
					_, err := saga.Deadlines().Schedule(time.Second, "tick", nil)
					return err
				}))
			d.OnDeadline(snodra.Deadline("tick", func(_ context.Context, saga *snodra.SagaContext, state *tickState, _ struct{}) error {
				state.Ticks++
				_, err := saga.Deadlines().Schedule(0, "tick", nil) // due again at once
				return err
			}))
		}).GivenEvents(orderPlaced{OrderID: "o-1"}).WhenTimeElapses(time.Minute)
	})
	if completed || len(failures) != 1 ||
		failures[0] != "ticker: more than 3 deadlines fell due in one step: a deadline keeps rescheduling itself" {
		t.Fatalf("completed %t, failures %q", completed, failures)
	}
}

// Two deadlines due at the same instant fire in the order they were scheduled, whatever their
// names.
func TestDeadlinesDueAtTheSameInstantFireInSchedulingOrder(t *testing.T) {
	ticked := func(name string) snodra.SagaDeadlineHandler[tickState] {
		return snodra.Deadline(name, func(_ context.Context, saga *snodra.SagaContext, state *tickState, _ struct{}) error {
			state.Ticks++
			return saga.Publish(tick{Name: name, N: state.Ticks}, "")
		})
	}
	snodratest.NewSagaFixture(t, "ticker", func(d *snodra.SagaDefinition[tickState]) {
		d.StartOn(snodra.StartedOn(snodra.Associate("orderId", func(e orderPlaced) string { return e.OrderID }),
			func(_ context.Context, saga *snodra.SagaContext, _ *tickState, _ orderPlaced) error {
				for _, name := range []string{"zulu", "alpha", "mike"} {
					if _, err := saga.Deadlines().Schedule(time.Minute, name, nil); err != nil {
						return err
					}
				}
				return nil
			}))
		d.OnDeadline(ticked("zulu"))
		d.OnDeadline(ticked("alpha"))
		d.OnDeadline(ticked("mike"))
	}).
		GivenEvents(orderPlaced{OrderID: "o-1"}).
		WhenTimeElapses(time.Minute).
		ExpectPublishedEvents(tick{Name: "zulu", N: 1}, tick{Name: "alpha", N: 2}, tick{Name: "mike", N: 3})
}
