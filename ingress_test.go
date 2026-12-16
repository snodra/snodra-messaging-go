package snodra

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type whHook struct {
	JobID  string `json:"jobId"`
	Status string `json:"status"`
}

func (whHook) MessageType() string { return "wh.Hook" }

type whShipped struct {
	ID string `json:"id"`
}

func (whShipped) MessageType() string    { return "wh.Shipped" }
func (whShipped) MessageVersion() uint32 { return 2 }

type whShippedNext struct {
	ID string `json:"id"`
}

func (whShippedNext) MessageType() string    { return "wh.Shipped" }
func (whShippedNext) MessageVersion() uint32 { return 3 }

type whUnhandled struct {
	ID string `json:"id"`
}

func (whUnhandled) MessageType() string { return "wh.Unhandled" }

type whSagaState struct {
	JobID string `json:"jobId"`
	Hooks int    `json:"hooks"`
}

// whHandlers is the ordinary handler of the webhook's event; it fails while failuresLeft is
// positive.
type whHandlers struct {
	mu           sync.Mutex
	seen         []string
	infos        []MessageInfo
	failuresLeft atomic.Int64
}

func (h *whHandlers) on(ctx context.Context, e whHook) error {
	if h.failuresLeft.Add(-1) >= 0 {
		return errors.New("handler failed on purpose")
	}
	info, _ := MessageFrom(ctx)
	h.mu.Lock()
	defer h.mu.Unlock()
	h.seen = append(h.seen, e.JobID)
	h.infos = append(h.infos, info)
	return nil
}

func (h *whHandlers) jobs() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.seen...)
}

// ingressApp is a started app on the in-memory stores with an ordinary handler of whHook and the
// saga wh.Job, which starts on it and counts the hooks of a job.
func ingressApp(t *testing.T, opts ...Option) (*App, *MemoryMessageStore, *whHandlers) {
	t.Helper()
	store := NewMemoryMessageStore()
	all := append([]Option{HubAddress("127.0.0.1:1"), WithStore(store), WithEventStore(NewMemoryEventStore()),
		withEventSettings(consumerSettings()), OutboxEnabled(false)}, opts...)
	app := newApp(t, all...)
	handlers := &whHandlers{}
	if err := EventHandler(app, handlers.on); err != nil {
		t.Fatal(err)
	}
	if err := HandleSaga[whSagaState](app, "wh.Job", func(d *SagaDefinition[whSagaState]) {
		d.StartOn(StartedOn(Associate("jobId", func(e whHook) string { return e.JobID }),
			func(_ context.Context, _ *SagaContext, state *whSagaState, e whHook) error {
				state.JobID = e.JobID
				state.Hooks++
				return nil
			}))
	}); err != nil {
		t.Fatal(err)
	}
	return app, store, handlers
}

func start(t *testing.T, app *App) {
	t.Helper()
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
}

// hooksOf is the hook count of the live wh.Job saga of jobID, -1 when there is none.
func hooksOf(t *testing.T, store *MemoryMessageStore, jobID string) int {
	t.Helper()
	live, err := store.Sagas().Sagas.FindLive(context.Background(), "wh.Job", "jobId", jobID)
	if err != nil {
		t.Fatal(err)
	}
	if len(live) != 1 {
		return -1
	}
	var state whSagaState
	if err := (jsonCodec{}).Unmarshal([]byte(live[0].State), &state); err != nil {
		t.Fatal(err)
	}
	return state.Hooks
}

func markerExists(t *testing.T, store MessageStore, id string) bool {
	t.Helper()
	exists, err := store.Processed().Exists(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return exists
}

func accept(t *testing.T, app *App, source, key string, e whHook, opts ...IngressOption) IngressResult {
	t.Helper()
	result, err := AcceptExternal(context.Background(), app, source, key, e, opts...)
	if err != nil {
		t.Fatalf("AcceptExternal(%s, %s): %v", source, key, err)
	}
	return result
}

func TestAnAcceptedEventReachesHandlersAndSagas(t *testing.T) {
	app, store, handlers := ingressApp(t)
	start(t, app)

	// Synchronous: the handler and the saga ran by the time it returned.
	is(t, accept(t, app, "printer", "evt-1", whHook{JobID: "j1", Status: "done"}), IngressAccepted)
	is(t, hooksOf(t, store, "j1"), 1)
	is(t, strings.Join(handlers.jobs(), ","), "j1")
	// The dedupe id is <source>:<dedupeKey>; the ingress marker comes after the dispatch.
	is(t, markerExists(t, store, "processor:default:printer:evt-1"), true)
	is(t, markerExists(t, store, "saga:wh.Job:printer:evt-1"), true)
	is(t, markerExists(t, store, IngressMarkerPrefix+"printer:evt-1"), true)
	is(t, IngressAccepted.String(), "ACCEPTED")
	is(t, IngressDuplicate.String(), "DUPLICATE")
}

func TestTheSameKeyAgainIsADuplicate(t *testing.T) {
	app, store, handlers := ingressApp(t)
	start(t, app)

	is(t, accept(t, app, "printer", "evt-2", whHook{JobID: "j2", Status: "done"}), IngressAccepted)
	is(t, accept(t, app, "printer", "evt-2", whHook{JobID: "j2", Status: "done"}), IngressDuplicate)
	is(t, accept(t, app, "printer", "evt-3", whHook{JobID: "j2", Status: "again"}), IngressAccepted)
	// The same key from another source is another event.
	is(t, accept(t, app, "carrier", "evt-2", whHook{JobID: "j2", Status: "other"}), IngressAccepted)

	is(t, hooksOf(t, store, "j2"), 3)
	is(t, strings.Join(handlers.jobs(), ","), "j2,j2,j2")
}

func TestTwoSimultaneousDeliveriesApplyOnce(t *testing.T) {
	app, store, handlers := ingressApp(t)
	start(t, app)

	for round := range 5 {
		key := "evt-" + string(rune('a'+round))
		ready := make(chan struct{})
		var wg sync.WaitGroup
		var accepted atomic.Int64
		errs := make(chan error, 2)
		for range 2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-ready
				result, err := AcceptExternal(context.Background(), app, "printer", key, whHook{JobID: "j-" + key})
				switch {
				case err != nil:
					// The loser may meet the winner's marker in flight: an error the partner
					// retries, which is then a duplicate.
					errs <- err
				case result == IngressAccepted:
					accepted.Add(1)
				}
			}()
		}
		close(ready)
		wg.Wait()
		close(errs)
		for err := range errs {
			if !errors.Is(err, ErrConflict) {
				t.Fatalf("round %d: %v", round, err)
			}
		}
		is(t, accepted.Load(), int64(1))
		is(t, hooksOf(t, store, "j-"+key), 1)
		is(t, accept(t, app, "printer", key, whHook{JobID: "j-" + key}), IngressDuplicate)
	}
	is(t, len(handlers.jobs()), 5)
	parked, err := store.Sagas().Failures.List(context.Background(), "")
	is(t, err, nil)
	is(t, len(parked), 0) // the sagas' conflicts were waited out, nothing was parked
}

func TestAHandlerFailureIsReturnedAndLeavesNoMarker(t *testing.T) {
	app, store, handlers := ingressApp(t)
	start(t, app)
	handlers.failuresLeft.Store(1)

	result, err := AcceptExternal(context.Background(), app, "printer", "evt-4", whHook{JobID: "j4", Status: "done"})
	if err == nil || !strings.Contains(err.Error(), "handler failed on purpose") || errors.Is(err, ErrIngressRefused) {
		t.Fatalf("the failure: %v", err)
	}
	// A failed call's result is the zero value, neither accepted nor duplicate.
	is(t, result, IngressResult(0))
	is(t, result.String(), "IngressResult(0)")
	is(t, hooksOf(t, store, "j4"), 1) // stage 1 failed, the saga stage ran
	is(t, markerExists(t, store, IngressMarkerPrefix+"printer:evt-4"), false)
	is(t, markerExists(t, store, "processor:default:printer:evt-4"), false)

	// A failed call is not a duplicate: the partner's retry is applied, and not twice to the saga.
	is(t, accept(t, app, "printer", "evt-4", whHook{JobID: "j4", Status: "done"}), IngressAccepted)
	is(t, strings.Join(handlers.jobs(), ","), "j4")
	is(t, hooksOf(t, store, "j4"), 1)
	is(t, markerExists(t, store, IngressMarkerPrefix+"printer:evt-4"), true)
}

func TestAnEventNobodyHandlesIsAccepted(t *testing.T) {
	logs := &logRecorder{}
	app, store, handlers := ingressApp(t, Logger(slog.New(logs)))
	start(t, app)

	result, err := AcceptExternal(context.Background(), app, "printer", "evt-5", whUnhandled{ID: "u-1"})
	is(t, err, nil)
	is(t, result, IngressAccepted)
	is(t, markerExists(t, store, IngressMarkerPrefix+"printer:evt-5"), false)
	is(t, len(handlers.jobs()), 0)
	is(t, logs.count(slog.LevelWarn, "an event from outside has no handler or saga in this service"), 1)
}

func TestAReservedOrBlankSourceIsRefused(t *testing.T) {
	app, store, handlers := ingressApp(t)
	start(t, app)

	for _, source := range []string{"processor", "saga", "ingress", "failed", "failed:x", "saga:orders", "processor:"} {
		result, err := AcceptExternal(context.Background(), app, source, "k-1", whHook{JobID: "j"})
		if !errors.Is(err, ErrIngressRefused) || !errors.Is(err, ErrInvalid) ||
			!strings.Contains(err.Error(), "'"+source+"'") || !strings.Contains(err.Error(), "reserved") {
			t.Errorf("source %q: %v", source, err)
		}
		if result == IngressAccepted || result == IngressDuplicate {
			t.Errorf("source %q: a refused call answered %v", source, result)
		}
	}
	for _, c := range []struct{ source, key string }{{"", "k-1"}, {"  ", "k-1"}, {"printer", ""}, {"printer", " \t"}} {
		if _, err := AcceptExternal(context.Background(), app, c.source, c.key, whHook{JobID: "j"}); !errors.Is(err, ErrIngressRefused) {
			t.Errorf("source %q, key %q: %v", c.source, c.key, err)
		}
	}
	is(t, len(handlers.jobs()), 0)
	is(t, hooksOf(t, store, "j"), -1)
}

func TestAnotherVersionOfTheTypeIsSkipped(t *testing.T) {
	logs := &logRecorder{}
	store := NewMemoryMessageStore()
	app := newApp(t, HubAddress("127.0.0.1:1"), WithStore(store), WithEventStore(NewMemoryEventStore()),
		withEventSettings(consumerSettings()), OutboxEnabled(false), Logger(slog.New(logs)))
	var clock atomic.Int64
	clock.Store(time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC).UnixNano())
	app.now = func() time.Time { return time.Unix(0, clock.Load()) }
	var seen atomic.Int64
	if err := EventHandler(app, func(context.Context, whShipped) error { seen.Add(1); return nil }); err != nil {
		t.Fatal(err)
	}
	start(t, app)
	const skipped = "events from outside of another version of a type than this service consumes are skipped (logged once a minute per source, type and version)"

	for i := range 3 {
		result, err := AcceptExternal(context.Background(), app, "partner", "k-"+string(rune('0'+i)), whShippedNext{ID: "w"})
		is(t, err, nil)
		is(t, result, IngressAccepted)
	}
	is(t, seen.Load(), int64(0))
	is(t, markerExists(t, store, IngressMarkerPrefix+"partner:k-0"), false)
	is(t, logs.count(slog.LevelInfo, skipped), 1) // three skips within the minute, one line
	if _, err := AcceptExternal(context.Background(), app, "other-partner", "k-9", whShippedNext{ID: "w"}); err != nil {
		t.Fatal(err)
	}
	is(t, logs.count(slog.LevelInfo, skipped), 2) // another source logs its own
	clock.Add(int64(61 * time.Second))
	if _, err := AcceptExternal(context.Background(), app, "partner", "k-10", whShippedNext{ID: "w"}); err != nil {
		t.Fatal(err)
	}
	is(t, logs.count(slog.LevelInfo, skipped), 3) // and again after the minute

	// The version the handler consumes is handled.
	result, err := AcceptExternal(context.Background(), app, "partner", "k-11", whShipped{ID: "w"})
	is(t, err, nil)
	is(t, result, IngressAccepted)
	is(t, seen.Load(), int64(1))
}

func TestTheHandlerSeesTheDedupeIdAndTheSource(t *testing.T) {
	app, _, handlers := ingressApp(t)
	start(t, app)

	accept(t, app, "printer", "evt-6", whHook{JobID: "j6"})
	accept(t, app, "printer", "evt-7", whHook{JobID: "j7"},
		IngressHeaders(map[string]string{HeaderCorrelationID: "c-7", "x-job": "j7", HeaderSource: "spoofed"}))

	handlers.mu.Lock()
	infos := append([]MessageInfo(nil), handlers.infos...)
	handlers.mu.Unlock()
	is(t, len(infos), 2)
	first, second := infos[0], infos[1]
	is(t, first.ID, "printer:evt-6")
	is(t, first.Type, "wh.Hook")
	is(t, first.CorrelationID, "printer:evt-6") // no correlationId header: the dedupe id
	is(t, first.Headers[HeaderID], "printer:evt-6")
	is(t, first.Headers[HeaderType], "wh.Hook")
	is(t, first.Headers[HeaderSource], "printer")
	is(t, first.Headers[HeaderSchemaVersion], "1")
	is(t, second.CorrelationID, "c-7")
	is(t, second.Headers["x-job"], "j7")
	is(t, second.Headers[HeaderSource], "printer") // the library's headers win
}

func TestAcceptExternalNeedsAStartedApp(t *testing.T) {
	app, _, handlers := ingressApp(t)
	if _, err := AcceptExternal(context.Background(), app, "printer", "evt-8", whHook{JobID: "j8"}); err == nil {
		t.Fatal("accepted before Start")
	}
	if _, err := AcceptExternal[whHook](context.Background(), nil, "printer", "evt-8", whHook{JobID: "j8"}); err == nil {
		t.Fatal("accepted on a nil App")
	}
	is(t, len(handlers.jobs()), 0)
}

// An event from outside has no caller: a userId among the given headers is replaced by an empty
// one, so an event a handler publishes acts for no user.
func TestTheCallerCannotNameTheActingUser(t *testing.T) {
	app, store, handlers := ingressApp(t)
	var seenUser atomic.Value
	if err := EventHandler(app, func(ctx context.Context, e whHook) error {
		info, _ := MessageFrom(ctx)
		seenUser.Store(info.Headers[HeaderUserID])
		return Publish(ctx, app.Events(), OrderShipped{OrderID: e.JobID})
	}, ProcessingGroup("audit")); err != nil {
		t.Fatal(err)
	}
	start(t, app)

	accept(t, app, "printer", "evt-12", whHook{JobID: "j12"},
		IngressHeaders(map[string]string{HeaderUserID: "partner-chosen-user", HeaderCorrelationID: "c-12"}))

	is(t, seenUser.Load(), any(""))
	handlers.mu.Lock()
	is(t, handlers.infos[0].Headers[HeaderUserID], "")
	handlers.mu.Unlock()
	entries, err := store.Outbox().Claim(context.Background(), "test", time.Minute, 10)
	is(t, err, nil)
	is(t, len(entries), 1)
	user, present := entries[0].Headers[HeaderUserID]
	is(t, present, true)
	is(t, user, "")
	is(t, entries[0].Headers[HeaderCorrelationID], "c-12")
}
