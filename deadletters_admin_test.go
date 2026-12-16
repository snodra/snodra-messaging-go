package snodra

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/snodra/snodra-messaging-go/internal/fakehub"
	"github.com/snodra/snodra-messaging-go/internal/hubpb"
)

// adminLetter is a parked orders.OrderPlaced record of processor at position, keyed by key (none
// when empty), parked at parkedAt.
func adminLetter(processor, position, key string, reason DeadLetterReason, parkedAt time.Time) DeadLetter {
	letter := letterFor(processor, DefaultEventsSource, "0", position, key, reason)
	letter.EventType = "orders.OrderPlaced"
	letter.Headers[HeaderType] = "orders.OrderPlaced"
	letter.Headers[HeaderCorrelationID] = "c-" + position
	letter.Payload = []byte(`{"orderId":"o-` + position + `"}`)
	letter.ParkedAt = parkedAt
	letter.LastAttemptAt = parkedAt
	letter.ExpireAt = time.Now().Add(24 * time.Hour)
	return letter
}

// park parks letters in store.
func park(t *testing.T, store MessageStore, letters ...DeadLetter) {
	t.Helper()
	for _, letter := range letters {
		if _, err := store.DeadLetters().Park(context.Background(), letter); err != nil {
			t.Fatal(err)
		}
	}
}

// letterOf is the stored letter id, nil when there is none.
func letterOf(t *testing.T, store MessageStore, id string) *DeadLetter {
	t.Helper()
	letter, err := store.DeadLetters().Get(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return letter
}

// orderCalls records the order ids a handler saw, in order.
type orderCalls struct {
	mu  sync.Mutex
	ids []string
}

func (c *orderCalls) add(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ids = append(c.ids, id)
}

func (c *orderCalls) all() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.ids)
}

// adminApp is a started app with the in-memory stores, a default processor whose handler fails
// for the order ids in failing (and records every call), and a "mail" processor that accepts
// everything.
func adminApp(t *testing.T, failing func(string) bool, opts ...Option) (*App, *MemoryMessageStore, *orderCalls) {
	t.Helper()
	store := NewMemoryMessageStore()
	calls := &orderCalls{}
	all := append([]Option{WithStore(store), WithEventStore(NewMemoryEventStore()),
		withEventSettings(consumerSettings()), withTimings(controlTimings()), OutboxEnabled(false)}, opts...)
	app := eventsApp(t, all...)
	if err := EventHandler(app, func(ctx context.Context, event OrderPlaced) error {
		calls.add(event.OrderID)
		if failing != nil && failing(event.OrderID) {
			return errText("still broken")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := EventHandler(app, func(context.Context, OrderPlaced) error { return nil }, ProcessingGroup("mail")); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	return app, store, calls
}

var adminT0 = time.Unix(1_790_000_000, 0)

func TestListIsOldestFirstAndBoundedAcrossProcessors(t *testing.T) {
	app, store, _ := adminApp(t, nil)
	newest := adminLetter(DefaultProcessor, "1", "", DeadLetterHandlerFailed, adminT0.Add(3*time.Second))
	oldest := adminLetter("mail", "2", "", DeadLetterHandlerFailed, adminT0.Add(time.Second))
	middle := adminLetter(DefaultProcessor, "3", "", DeadLetterHandlerFailed, adminT0.Add(2*time.Second))
	park(t, store, newest, oldest, middle)
	ctx := context.Background()
	letters := app.DeadLetters()

	all, err := letters.List(ctx, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	ids := func(list []DeadLetter) []string {
		out := make([]string, 0, len(list))
		for _, letter := range list {
			out = append(out, letter.ID)
		}
		return out
	}
	is(t, strings.Join(ids(all), ","), strings.Join([]string{oldest.ID, middle.ID, newest.ID}, ","))
	// The letters come whole: their record and headers too.
	is(t, string(all[0].Payload), `{"orderId":"o-2"}`)
	is(t, all[0].Headers[HeaderType], "orders.OrderPlaced")

	two, err := letters.List(ctx, "", 2)
	if err != nil {
		t.Fatal(err)
	}
	is(t, strings.Join(ids(two), ","), strings.Join([]string{oldest.ID, middle.ID}, ","))

	own, err := letters.List(ctx, DefaultProcessor, 0)
	if err != nil {
		t.Fatal(err)
	}
	is(t, strings.Join(ids(own), ","), strings.Join([]string{middle.ID, newest.ID}, ","))

	// limit 0 is 100.
	for i := 0; i < 120; i++ {
		park(t, store, adminLetter("mail", "1"+strings.Repeat("0", 3)+itoa(i), "", DeadLetterHandlerFailed,
			adminT0.Add(time.Duration(10+i)*time.Second)))
	}
	hundred, err := letters.List(ctx, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	is(t, len(hundred), 100)
	is(t, hundred[0].ID, oldest.ID)

	if _, err := letters.List(ctx, "", -1); err == nil {
		t.Fatal("a negative limit was accepted")
	}
	if _, err := letters.List(ctx, "billing", 0); !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "billing") {
		t.Fatalf("a processor this instance does not run: %v", err)
	}
}

// itoa is strconv.Itoa for the tests' ids.
func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var digits []byte
	for ; i > 0; i /= 10 {
		digits = append([]byte{byte('0' + i%10)}, digits...)
	}
	return string(digits)
}

func TestCountPerProcessorAndInAll(t *testing.T) {
	app, store, _ := adminApp(t, nil)
	park(t, store,
		adminLetter(DefaultProcessor, "1", "", DeadLetterHandlerFailed, adminT0),
		adminLetter(DefaultProcessor, "2", "", DeadLetterInvalid, adminT0),
		adminLetter("mail", "3", "", DeadLetterHandlerFailed, adminT0))
	ctx := context.Background()
	letters := app.DeadLetters()
	for processor, want := range map[string]int64{"": 3, DefaultProcessor: 2, "mail": 1} {
		got, err := letters.Count(ctx, processor)
		if err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Fatalf("Count(%q) = %d, want %d", processor, got, want)
		}
	}
	if _, err := letters.Count(ctx, "billing"); !errors.Is(err, ErrInvalid) {
		t.Fatal("a processor this instance does not run was counted")
	}
}

func TestARetryRunsTheHandlerAndDeletesTheLetter(t *testing.T) {
	app, store, calls := adminApp(t, nil)
	letter := adminLetter(DefaultProcessor, "1", "k", DeadLetterHandlerFailed, adminT0)
	park(t, store, letter)

	got, ok, err := app.DeadLetters().Get(context.Background(), letter.ID)
	if err != nil || !ok || got.ID != letter.ID || got.Attempts != letter.Attempts {
		t.Fatalf("Get: %+v, %t, %v", got, ok, err)
	}
	result, err := app.DeadLetters().Retry(context.Background(), letter.ID)
	if err != nil {
		t.Fatal(err)
	}
	is(t, result.Outcome, RetryRetried)
	is(t, strings.Join(calls.all(), ","), "o-1")
	if letterOf(t, store, letter.ID) != nil {
		t.Fatal("the retried letter is still parked")
	}
	if exists, err := store.Processed().Exists(context.Background(), ProcessorMarker(DefaultProcessor, letter.EventID)); err != nil || !exists {
		t.Fatalf("the retry's marker: %t, %v", exists, err)
	}
	// The letter is gone: a second retry finds nothing, and the handler does not run again.
	result, err = app.DeadLetters().Retry(context.Background(), letter.ID)
	if err != nil {
		t.Fatal(err)
	}
	is(t, result.Outcome, RetryNotFound)
	is(t, len(calls.all()), 1)
}

func TestARetryThatFailsKeepsTheLetter(t *testing.T) {
	app, store, _ := adminApp(t, func(string) bool { return true })
	letter := adminLetter(DefaultProcessor, "1", "", DeadLetterHandlerFailed, adminT0)
	park(t, store, letter)

	result, err := app.DeadLetters().Retry(context.Background(), letter.ID)
	if err != nil {
		t.Fatal(err)
	}
	is(t, result.Outcome, RetryFailed)
	is(t, result.Message, "still broken")
	kept := letterOf(t, store, letter.ID)
	if kept == nil {
		t.Fatal("a failed retry lost its letter")
	}
	is(t, kept.Attempts, letter.Attempts+1)
	is(t, kept.Error.Type, "errText")
	is(t, kept.Error.Message, "still broken")
	is(t, kept.Reason, DeadLetterHandlerFailed)
	if !kept.LastAttemptAt.After(letter.LastAttemptAt) {
		t.Fatalf("the last attempt was not recorded: %v", kept.LastAttemptAt)
	}
	if exists, _ := store.Processed().Exists(context.Background(), ProcessorMarker(DefaultProcessor, letter.EventID)); exists {
		t.Fatal("a failed retry left its marker")
	}
}

func TestARetryBehindAnEarlierLetterIsBlocked(t *testing.T) {
	app, store, calls := adminApp(t, nil)
	head := adminLetter(DefaultProcessor, "1", "k", DeadLetterHandlerFailed, adminT0)
	follower := adminLetter(DefaultProcessor, "2", "k", DeadLetterSequenced, adminT0.Add(time.Second))
	follower.BlockedBy = head.ID
	follower.Attempts = 0
	park(t, store, head, follower)

	result, err := app.DeadLetters().Retry(context.Background(), follower.ID)
	if err != nil {
		t.Fatal(err)
	}
	is(t, result.Outcome, RetryBlocked)
	is(t, result.HeadID, head.ID)
	is(t, len(calls.all()), 0)
	kept := letterOf(t, store, follower.ID)
	if kept == nil || kept.Attempts != 0 || kept.Reason != DeadLetterSequenced || kept.BlockedBy != head.ID {
		t.Fatalf("a blocked retry changed its letter: %+v", kept)
	}
	if letterOf(t, store, head.ID) == nil {
		t.Fatal("a blocked retry touched the head")
	}
}

func TestARetryOfAnotherVersionIsSkippedAndDeletesTheLetter(t *testing.T) {
	app, store, calls := adminApp(t, nil)
	letter := adminLetter(DefaultProcessor, "1", "", DeadLetterHandlerFailed, adminT0)
	letter.Headers[HeaderSchemaVersion] = "2"
	park(t, store, letter)

	result, err := app.DeadLetters().Retry(context.Background(), letter.ID)
	if err != nil {
		t.Fatal(err)
	}
	is(t, result.Outcome, RetrySkipped)
	is(t, result.LetterVersion, uint32(2))
	is(t, result.ConsumedVersion, uint32(1))
	is(t, len(calls.all()), 0)
	if letterOf(t, store, letter.ID) != nil {
		t.Fatal("a skipped letter is still parked")
	}
}

func TestAnInvalidLetterIsNotRetriable(t *testing.T) {
	app, store, calls := adminApp(t, nil)
	letter := adminLetter(DefaultProcessor, "1", "", DeadLetterInvalid, adminT0)
	park(t, store, letter)

	result, err := app.DeadLetters().Retry(context.Background(), letter.ID)
	if err != nil {
		t.Fatal(err)
	}
	is(t, result.Outcome, RetryNotRetriable)
	is(t, len(calls.all()), 0)
	if kept := letterOf(t, store, letter.ID); kept == nil || kept.Attempts != letter.Attempts {
		t.Fatalf("an INVALID letter changed: %+v", kept)
	}
}

func TestAnUnknownIdIsNotFound(t *testing.T) {
	app, store, _ := adminApp(t, nil)
	result, err := app.DeadLetters().Retry(context.Background(), "default:snodra.events:0:404")
	if err != nil {
		t.Fatal(err)
	}
	is(t, result.Outcome, RetryNotFound)
	if _, ok, err := app.DeadLetters().Get(context.Background(), "default:snodra.events:0:404"); ok || err != nil {
		t.Fatalf("Get of an unknown id: %t, %v", ok, err)
	}

	// A letter of a processor this instance does not run is refused by name, never touched.
	foreign := adminLetter("billing", "1", "", DeadLetterHandlerFailed, adminT0)
	park(t, store, foreign)
	result, err = app.DeadLetters().Retry(context.Background(), foreign.ID)
	if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "billing") {
		t.Fatalf("Retry of a foreign letter: %v", err)
	}
	is(t, result, RetryResult{}) // with an error the outcome is none, never RetryRetried
	if _, _, err := app.DeadLetters().Get(context.Background(), foreign.ID); !errors.Is(err, ErrInvalid) {
		t.Fatalf("Get of a foreign letter: %v", err)
	}
	if _, err := app.DeadLetters().Discard(context.Background(), foreign.ID); !errors.Is(err, ErrInvalid) {
		t.Fatalf("Discard of a foreign letter: %v", err)
	}
	if kept := letterOf(t, store, foreign.ID); kept == nil || kept.Attempts != foreign.Attempts {
		t.Fatalf("a foreign letter changed: %+v", kept)
	}
}

func TestRetryAllGoesKeyByKeyInOrderAndStopsAKeyAtItsFirstFailure(t *testing.T) {
	app, store, calls := adminApp(t, func(id string) bool { return id == "o-1" })
	// Key a: its head fails, its follower is blocked behind it. Key b's head was parked first, so
	// key b goes first. Then the keyless letter; the INVALID one is skipped.
	a1 := adminLetter(DefaultProcessor, "1", "a", DeadLetterHandlerFailed, adminT0.Add(2*time.Second))
	a2 := adminLetter(DefaultProcessor, "2", "a", DeadLetterSequenced, adminT0.Add(3*time.Second))
	b3 := adminLetter(DefaultProcessor, "3", "b", DeadLetterHandlerFailed, adminT0.Add(time.Second))
	b4 := adminLetter(DefaultProcessor, "4", "b", DeadLetterSequenced, adminT0.Add(4*time.Second))
	keyless := adminLetter(DefaultProcessor, "5", "", DeadLetterHandlerFailed, adminT0)
	invalid := adminLetter(DefaultProcessor, "6", "b", DeadLetterInvalid, adminT0)
	other := adminLetter("mail", "7", "", DeadLetterHandlerFailed, adminT0)
	park(t, store, a1, a2, b3, b4, keyless, invalid, other)

	result, err := app.DeadLetters().RetryAll(context.Background(), DefaultProcessor)
	if err != nil {
		t.Fatal(err)
	}
	is(t, result, RetryAllResult{Retried: 3, Failed: 1, Blocked: 1, Skipped: 1})
	is(t, strings.Join(calls.all(), ","), "o-3,o-4,o-1,o-5")
	remaining := lettersOf(t, store, DefaultProcessor)
	left := map[string]bool{}
	for _, letter := range remaining {
		left[letter.ID] = true
	}
	if len(remaining) != 3 || !left[a1.ID] || !left[a2.ID] || !left[invalid.ID] {
		t.Fatalf("remaining letters: %+v", remaining)
	}
	if letterOf(t, store, other.ID) == nil {
		t.Fatal("retry-all touched another processor's letter")
	}
	if _, err := app.DeadLetters().RetryAll(context.Background(), "billing"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("RetryAll of a processor this instance does not run: %v", err)
	}
}

func TestDiscardDeletesAndAnswersFalseForAnUnknownId(t *testing.T) {
	app, store, calls := adminApp(t, nil)
	letter := adminLetter(DefaultProcessor, "1", "", DeadLetterInvalid, adminT0)
	park(t, store, letter)
	deleted, err := app.DeadLetters().Discard(context.Background(), letter.ID)
	if err != nil || !deleted {
		t.Fatalf("Discard: %t, %v", deleted, err)
	}
	if letterOf(t, store, letter.ID) != nil {
		t.Fatal("a discarded letter is still parked")
	}
	is(t, len(calls.all()), 0)
	deleted, err = app.DeadLetters().Discard(context.Background(), letter.ID)
	if err != nil || deleted {
		t.Fatalf("Discard of a gone letter: %t, %v", deleted, err)
	}
}

func TestEveryCallFailsOutsideCollectionMode(t *testing.T) {
	check := func(t *testing.T, letters *DeadLetters, id, want string) {
		t.Helper()
		ctx := context.Background()
		verify := func(what string, err error) {
			t.Helper()
			if !errors.Is(err, ErrDeadLettersNotKept) || !strings.Contains(err.Error(), want) {
				t.Fatalf("%s: %v", what, err)
			}
		}
		_, err := letters.List(ctx, "", 0)
		verify("List", err)
		_, _, err = letters.Get(ctx, id)
		verify("Get", err)
		_, err = letters.Count(ctx, "")
		verify("Count", err)
		_, err = letters.Retry(ctx, id)
		verify("Retry", err)
		_, err = letters.RetryAll(ctx, DefaultProcessor)
		verify("RetryAll", err)
		_, err = letters.Discard(ctx, id)
		verify("Discard", err)
	}
	for _, mode := range []string{DeadLetterModeLog, DeadLetterModeEventStore} {
		t.Run(mode, func(t *testing.T) {
			base, err := NewMemoryEventStoreWithSegments(1)
			if err != nil {
				t.Fatal(err)
			}
			app, store, _ := adminApp(t, nil, DeadLetterMode(mode),
				WithEventStore(&nativeDeadLetterEvents{MemoryEventStore: base}))
			letter := adminLetter(DefaultProcessor, "1", "", DeadLetterHandlerFailed, adminT0)
			park(t, store, letter)
			check(t, app.DeadLetters(), letter.ID, "mode "+mode)
			if letterOf(t, store, letter.ID) == nil {
				t.Fatal("a call outside collection touched the store")
			}
		})
	}
	t.Run("no message store", func(t *testing.T) {
		app := eventsApp(t)
		check(t, app.DeadLetters(), "default:snodra.events:0:1", "no message store")
	})
}

// Every call takes the caller's context: one that ended fails at once and changes nothing.
func TestADeadLetterCallHonoursItsContext(t *testing.T) {
	app, store, calls := adminApp(t, nil)
	letter := adminLetter(DefaultProcessor, "1", "", DeadLetterHandlerFailed, adminT0)
	park(t, store, letter)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	letters := app.DeadLetters()
	if _, err := letters.Retry(ctx, letter.ID); !errors.Is(err, context.Canceled) {
		t.Fatalf("Retry: %v", err)
	}
	if _, err := letters.RetryAll(ctx, DefaultProcessor); !errors.Is(err, context.Canceled) {
		t.Fatalf("RetryAll: %v", err)
	}
	if _, err := letters.Discard(ctx, letter.ID); !errors.Is(err, context.Canceled) {
		t.Fatalf("Discard: %v", err)
	}
	if _, err := letters.List(ctx, "", 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("List: %v", err)
	}
	is(t, len(calls.all()), 0)
	if kept := letterOf(t, store, letter.ID); kept == nil || kept.Attempts != letter.Attempts {
		t.Fatalf("a cancelled call changed the letter: %+v", kept)
	}
}

// A retried letter runs an idempotent handler through its record, as a delivery does: a body
// that succeeded before is not run again.
func TestARetriedLetterDoesNotRunASucceededIdempotentBodyAgain(t *testing.T) {
	store := NewMemoryMessageStore()
	events, err := NewMemoryEventStoreWithSegments(1)
	if err != nil {
		t.Fatal(err)
	}
	settings := consumerSettings()
	settings.consumerTries = 2
	app := eventsApp(t, WithStore(store), WithEventStore(events),
		withEventSettings(settings), withTimings(controlTimings()), OutboxEnabled(false))
	var bodies, plain atomic.Int64
	var broken atomic.Bool
	broken.Store(true)
	if err := IdempotentEventHandler(app, func(e OrderPlaced, _ MessageInfo) string { return "pay-" + e.OrderID },
		func(context.Context, OrderPlaced) error {
			bodies.Add(1)
			return nil
		}); err != nil {
		t.Fatal(err)
	}
	if err := EventHandler(app, func(context.Context, OrderPlaced) error {
		plain.Add(1)
		if broken.Load() {
			return errText("still broken")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	publishTestEvent(t, events, "evt-1", "orders.OrderPlaced", nil, nil)
	waitUntil(t, "the letter", func() bool { return len(lettersOf(t, store, DefaultProcessor)) == 1 })
	is(t, bodies.Load(), int64(1)) // the second attempt replayed the record
	id := lettersOf(t, store, DefaultProcessor)[0].ID

	broken.Store(false)
	result, err := app.DeadLetters().Retry(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	is(t, result.Outcome, RetryRetried)
	is(t, bodies.Load(), int64(1))
	is(t, plain.Load(), int64(3))
	if letterOf(t, store, id) != nil {
		t.Fatal("the retried letter is still parked")
	}
}

// blockingHandlerApp is a started app served by hub whose default handler signals entered and
// waits for release before it returns.
func blockingHandlerApp(t *testing.T, hub *fakehub.Hub, store MessageStore, ran *atomic.Int64, entered, release chan struct{}, opts ...func(*App)) (*App, *fakehub.Stream) {
	t.Helper()
	return l3Serving(t, hub, func(app *App) {
		for _, o := range opts {
			o(app)
		}
		if err := EventHandler(app, func(context.Context, OrderPlaced) error {
			ran.Add(1)
			select {
			case entered <- struct{}{}:
			default:
			}
			<-release
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}, WithStore(store), WithEventStore(NewMemoryEventStore()))
}

// A local retry and the hub's retry of the same letter apply it once: the second waits for the
// first and then finds the letter gone.
func TestALocalRetryRacingTheHubsRetryAppliesTheLetterOnce(t *testing.T) {
	hub := fakehub.Start(t)
	store := NewMemoryMessageStore()
	var ran atomic.Int64
	entered, release := make(chan struct{}, 1), make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }
	app, s := blockingHandlerApp(t, hub, store, &ran, entered, release)
	t.Cleanup(releaseAll) // before the app's own cleanup stops it
	letter := adminLetter(DefaultProcessor, "1", "", DeadLetterHandlerFailed, adminT0)
	park(t, store, letter)

	local := make(chan RetryResult, 1)
	go func() {
		result, err := app.DeadLetters().Retry(context.Background(), letter.ID)
		if err != nil {
			t.Error(err)
		}
		local <- result
	}()
	<-entered
	s.Send(t, deadLetterRetryControl("retry-1", DefaultProcessor, letter.ID))
	neverWithin(t, 50*ms, "the hub's retry ran the handler while the local one held the letter",
		func() bool { return ran.Load() > 1 })
	releaseAll()
	is(t, (<-local).Outcome, RetryRetried)
	outcome := s.RecvControlReply(t).GetRetry()
	if outcome == nil || outcome.GetResult() != retryNotFound {
		t.Fatalf("the hub's retry: %v", outcome)
	}
	is(t, ran.Load(), int64(1))
	if letterOf(t, store, letter.ID) != nil {
		t.Fatal("the letter is still parked")
	}
}

// The hub's retry or discard of a letter that a local retry holds waits a short bound, then is
// refused LOCKED, well inside the hub's time for the request; the local retry goes on.
func TestTheHubsActionOnALetterHeldLocallyIsLocked(t *testing.T) {
	hub := fakehub.Start(t)
	store := NewMemoryMessageStore()
	var ran atomic.Int64
	entered, release := make(chan struct{}, 1), make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }
	app, s := blockingHandlerApp(t, hub, store, &ran, entered, release, func(app *App) {
		app.hubLockWait = 50 * ms
	})
	t.Cleanup(releaseAll)
	letter := adminLetter(DefaultProcessor, "1", "", DeadLetterHandlerFailed, adminT0)
	park(t, store, letter)

	local := make(chan RetryResult, 1)
	go func() {
		result, err := app.DeadLetters().Retry(context.Background(), letter.ID)
		if err != nil {
			t.Error(err)
		}
		local <- result
	}()
	<-entered
	for i, request := range []*hubpb.ServerMessage{
		deadLetterRetryControl("retry-1", DefaultProcessor, letter.ID),
		deadLetterDiscardControl("discard-1", DefaultProcessor, letter.ID),
		deadLetterRetryAllControl("retry-all-1", DefaultProcessor),
	} {
		started := time.Now()
		s.Send(t, request)
		refused := s.RecvControlReply(t).GetRefused()
		if refused == nil || refused.GetCode() != hubpb.ControlRefusal_CONTROL_REFUSAL_LOCKED ||
			!strings.Contains(refused.GetMessage(), "try again") {
			t.Fatalf("request %d: %v", i, refused)
		}
		if i < 2 && !strings.Contains(refused.GetMessage(), letter.ID) {
			t.Fatalf("request %d does not name the letter: %v", i, refused)
		}
		within(t, time.Since(started), 50*ms, 2*time.Second)
	}
	is(t, ran.Load(), int64(1))
	releaseAll()
	is(t, (<-local).Outcome, RetryRetried)
	if letterOf(t, store, letter.ID) != nil {
		t.Fatal("the letter is still parked")
	}
}

// The app's hard stop ends a local retry whose handlers are running: the transaction rolls back
// and no failure is recorded.
func TestTheHardStopEndsALocalRetryAndRecordsNoFailure(t *testing.T) {
	store := NewMemoryMessageStore()
	app := eventsApp(t, WithStore(store), WithEventStore(NewMemoryEventStore()),
		withEventSettings(consumerSettings()), withTimings(controlTimings()), OutboxEnabled(false))
	entered := make(chan struct{}, 1)
	if err := EventHandler(app, func(ctx context.Context, _ OrderPlaced) error {
		entered <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	letter := adminLetter(DefaultProcessor, "1", "", DeadLetterHandlerFailed, adminT0)
	park(t, store, letter)
	type answer struct {
		result RetryResult
		err    error
	}
	done := make(chan answer, 1)
	go func() {
		result, err := app.DeadLetters().Retry(context.Background(), letter.ID)
		done <- answer{result, err}
	}()
	<-entered
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = app.Shutdown(ctx)
	var got answer
	select {
	case got = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the hard stop did not end the local retry")
	}
	if !errors.Is(got.err, context.Canceled) {
		t.Fatalf("the retry ended by the hard stop: %+v", got)
	}
	is(t, got.result, RetryResult{})
	kept := letterOf(t, store, letter.ID)
	if kept == nil || kept.Attempts != letter.Attempts || kept.Error != letter.Error {
		t.Fatalf("the hard stop recorded a failure: %+v", kept)
	}
	if exists, _ := store.Processed().Exists(context.Background(), ProcessorMarker(DefaultProcessor, letter.EventID)); exists {
		t.Fatal("the rolled-back retry left its marker")
	}
}

// Two instances on one message store retrying one letter apply it at most once, whatever the
// interleaving: the marker and the letter's deletion commit together (the in-process wait does
// not reach across instances).
func TestTwoInstancesRetryingOneLetterApplyItOnce(t *testing.T) {
	store := NewMemoryMessageStore()
	newInstance := func(instance string) *App {
		app := eventsApp(t, WithStore(store), WithEventStore(NewMemoryEventStore()), InstanceID(instance),
			withEventSettings(consumerSettings()), withTimings(controlTimings()), OutboxEnabled(false))
		if err := EventHandler(app, func(ctx context.Context, event OrderPlaced) error {
			// The effect commits with the retry's transaction, or not at all.
			if err := Publish(ctx, app.Events(), OrderShipped{OrderID: event.OrderID}); err != nil {
				return err
			}
			time.Sleep(5 * ms) // both retries overlap
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := app.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		return app
	}
	apps := []*App{newInstance("i-1"), newInstance("i-2")}
	letter := adminLetter(DefaultProcessor, "1", "", DeadLetterHandlerFailed, adminT0)
	park(t, store, letter)
	published := func() int {
		pending, err := store.Outbox().Pending(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		return int(pending)
	}

	retried := 0
	for round := 0; round < 20 && letterOf(t, store, letter.ID) != nil; round++ {
		results := make(chan RetryResult, len(apps))
		var wg sync.WaitGroup
		for _, app := range apps {
			wg.Add(1)
			go func() {
				defer wg.Done()
				result, err := app.DeadLetters().Retry(context.Background(), letter.ID)
				if err != nil {
					t.Error(err)
				}
				results <- result
			}()
		}
		wg.Wait()
		close(results)
		for result := range results {
			if result.Outcome == RetryRetried {
				retried++
			}
		}
		if retried > 1 || published() > 1 {
			t.Fatalf("round %d: applied more than once (%d retried, %d published)", round, retried, published())
		}
		if retried == 0 {
			// Both lost to each other: nothing was applied, the letter is still there.
			if letterOf(t, store, letter.ID) == nil || published() != 0 {
				t.Fatalf("round %d: a failed round changed the store", round)
			}
			// One at a time it goes through.
			result, err := apps[round%2].DeadLetters().Retry(context.Background(), letter.ID)
			if err != nil || result.Outcome != RetryRetried {
				t.Fatalf("the retry on its own: %+v, %v", result, err)
			}
			retried++
		}
	}
	is(t, retried, 1)
	if letterOf(t, store, letter.ID) != nil {
		t.Fatal("the letter is still parked")
	}
	for _, app := range apps {
		result, err := app.DeadLetters().Retry(context.Background(), letter.ID)
		if err != nil || result.Outcome != RetryNotFound {
			t.Fatalf("a retry after it was applied: %+v, %v", result, err)
		}
	}
	is(t, published(), 1)
}

// A hub's retry-all that meets a letter a local retry holds, after it retried earlier letters,
// is refused LOCKED with what it already did: the earlier letters stay retried.
func TestAHubRetryAllLockedMidwaySaysWhatItRetried(t *testing.T) {
	hub := fakehub.Start(t)
	store := NewMemoryMessageStore()
	entered, release := make(chan struct{}, 1), make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }
	app, s := l3Serving(t, hub, func(app *App) {
		app.hubLockWait = 50 * ms
		if err := EventHandler(app, func(_ context.Context, e OrderPlaced) error {
			if e.OrderID == "o-2" {
				select {
				case entered <- struct{}{}:
				default:
				}
				<-release
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}, WithStore(store), WithEventStore(NewMemoryEventStore()))
	t.Cleanup(releaseAll)
	first := adminLetter(DefaultProcessor, "1", "", DeadLetterHandlerFailed, adminT0)
	held := adminLetter(DefaultProcessor, "2", "", DeadLetterHandlerFailed, adminT0.Add(time.Second))
	park(t, store, first, held)

	local := make(chan RetryResult, 1)
	go func() {
		result, err := app.DeadLetters().Retry(context.Background(), held.ID)
		if err != nil {
			t.Error(err)
		}
		local <- result
	}()
	<-entered
	s.Send(t, deadLetterRetryAllControl("retry-all-1", DefaultProcessor))
	refused := s.RecvControlReply(t).GetRefused()
	if refused == nil || refused.GetCode() != hubpb.ControlRefusal_CONTROL_REFUSAL_LOCKED ||
		!strings.Contains(refused.GetMessage(), "try again") ||
		!strings.Contains(refused.GetMessage(), "having retried 1, failed 0 and blocked 0 letters and skipped 0") {
		t.Fatalf("the locked retry-all: %v", refused)
	}
	if letterOf(t, store, first.ID) != nil {
		t.Fatal("the letter retried before the lock is still parked")
	}
	releaseAll()
	is(t, (<-local).Outcome, RetryRetried)
}
