package snodratest

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	snodra "github.com/snodra/snodra-messaging-go"
	"github.com/snodra/snodra-messaging-go/internal/seam"
	"github.com/snodra/snodra-messaging-go/internal/uuid"
)

// InMemoryService is the service name of an [InMemory] app unless an option names another.
const InMemoryService = "service"

// inMemoryPoll is how often an InMemory wait looks again.
const inMemoryPoll = 20 * time.Millisecond

// InMemory is a service under test on the in-memory stores, with no broker, no database and no
// hub: the test publishes events to it as another service would ([InMemory.Publish]), its
// processors and sagas handle them, and the test reads back what it published, what its
// processors parked as dead letters and which events they processed. The Await… methods poll
// until what they wait for is there, at most the time given, and fail the test with what they
// saw.
//
// The app runs without a hub ([snodra.HubEnabled](false)): a command or point query of a type the
// service handles itself is answered in-process, any other fails at once as NO_HANDLER
// ([snodra.Error], never retried), a [snodra.ScatterGather], [snodra.Stream] or [snodra.Subscribe] fails
// at once as never sent ([snodra.ErrNeverSent]: no hub can take it), and [snodra.App.Ready],
// which waits for every hub, never reports ready (it returns when its context ends or the app
// stops).
type InMemory struct {
	tb      testing.TB
	app     *snodra.App
	store   *snodra.MemoryMessageStore
	events  *snodra.MemoryEventStore
	service string
	source  string
}

// NewInMemory builds an app on a new in-memory message store and event store, lets register add
// the service's handlers and sagas to it (nil for none), starts it and stops it when the test
// ends (t.Cleanup). opts are the app's options after the helper's own: the service name
// ([InMemoryService] unless one is given) and a logger that writes to the test's log. An option
// that replaces the stores fails the test. A failing registration or start fails the test.
func NewInMemory(t testing.TB, register func(*snodra.App) error, opts ...snodra.Option) *InMemory {
	t.Helper()
	m := &InMemory{tb: t, store: snodra.NewMemoryMessageStore(), events: snodra.NewMemoryEventStore()}
	logs := &testLog{tb: t}
	all := append([]snodra.Option{snodra.ServiceName(InMemoryService), snodra.Logger(slog.New(slog.NewTextHandler(logs, nil))),
		snodra.WithStore(m.store), snodra.WithEventStore(m.events)}, opts...)
	all = append(all, snodra.HubEnabled(false))
	app, err := snodra.New(all...)
	if err != nil {
		t.Fatalf("snodratest: the in-memory app: %v", err)
		return m
	}
	info := seam.Describe(app)
	if info.Store != any(m.store) || info.EventStore != any(m.events) {
		t.Fatalf("snodratest: NewInMemory runs the app on its own in-memory stores; an option replaced them " +
			"(do not pass WithStore or WithEventStore)")
		return m
	}
	m.app, m.service, m.source = app, info.Service, info.Source
	if register != nil {
		if err := register(app); err != nil {
			t.Fatalf("snodratest: registering the service's handlers: %v", err)
			return m
		}
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("snodratest: starting the in-memory app: %v", err)
		return m
	}
	t.Cleanup(func() {
		defer logs.close()
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := app.Shutdown(ctx); err != nil {
			t.Errorf("snodratest: stopping the in-memory app: %v", err)
		}
	})
	return m
}

// App is the service's app.
func (m *InMemory) App() *snodra.App { return m.app }

// Publish publishes event to the service's events source as another service would, with key as
// its order key ("" for none), and returns its id. It carries the event headers a service
// publishes with (a fresh id, which is also its correlation id, the event type, the time now, the
// source "test", an empty user id, a new trace and the type's schema version); headers are set on
// top of them, so one can replace a default (another source, another version).
func (m *InMemory) Publish(event snodra.Message, key string, headers map[string]string) string {
	m.tb.Helper()
	typ, payload, err := seam.Encode(m.app, event)
	if err != nil {
		m.tb.Fatalf("snodratest: publishing: %v", err)
		return ""
	}
	version, err := seam.EventVersion(event)
	if err != nil {
		m.tb.Fatalf("snodratest: publishing %s: %v", typ, err)
		return ""
	}
	id := uuid.New()
	trace := strings.ReplaceAll(uuid.New(), "-", "")
	all := map[string]string{
		snodra.HeaderType:          typ,
		snodra.HeaderID:            id,
		snodra.HeaderCorrelationID: id,
		snodra.HeaderTimestamp:     time.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
		snodra.HeaderSource:        "test",
		snodra.HeaderUserID:        "",
		snodra.HeaderTraceparent:   "00-" + trace + "-" + trace[:16] + "-01",
		snodra.HeaderSchemaVersion: fmt.Sprint(version),
	}
	for name, value := range headers {
		all[name] = value
	}
	var orderKey *string
	if key != "" {
		orderKey = &key
	}
	if err := m.events.Publish(context.Background(), snodra.OutgoingEvent{Source: m.source, ID: id, Type: typ,
		Key: orderKey, Headers: all, Payload: payload}); err != nil {
		m.tb.Fatalf("snodratest: publishing %s: %v", typ, err)
	}
	return id
}

// Published is what the service published (its events source's events whose source header is
// the service), oldest first.
func (m *InMemory) Published() []snodra.Delivery {
	var out []snodra.Delivery
	for _, event := range m.events.Events(m.source) {
		if event.Headers[snodra.HeaderSource] == m.service {
			out = append(out, event)
		}
	}
	return out
}

// AwaitPublished waits until the service published at least count events, at most within, and
// returns them all.
func (m *InMemory) AwaitPublished(count int, within time.Duration) []snodra.Delivery {
	m.tb.Helper()
	return await(m, fmt.Sprintf("%d event(s) published by %s", count, m.service), within, m.Published,
		func(published []snodra.Delivery) bool { return len(published) >= count }, describeDeliveries)
}

// DeadLetters is the dead letters of processor (every processor's when ""), by when they were
// parked.
func (m *InMemory) DeadLetters(processor string) []snodra.DeadLetter {
	m.tb.Helper()
	letters, err := m.store.DeadLetters().List(context.Background(), processor, 0)
	if err != nil {
		m.tb.Fatalf("snodratest: reading the dead letters: %v", err)
	}
	return letters
}

// AwaitDeadLetters waits until processor (every processor when "") has at least count dead
// letters, at most within, and returns them all.
func (m *InMemory) AwaitDeadLetters(processor string, count int, within time.Duration) []snodra.DeadLetter {
	m.tb.Helper()
	what := "any processor"
	if processor != "" {
		what = processor
	}
	return await(m, fmt.Sprintf("%d dead letter(s) of %s", count, what), within,
		func() []snodra.DeadLetter { return m.DeadLetters(processor) },
		func(letters []snodra.DeadLetter) bool { return len(letters) >= count }, describeLetters)
}

// Processed is the ids of the processed-event markers committed so far, oldest first: the
// processors' ([snodra.ProcessorMarker]), the sagas' and the idempotent calls'.
func (m *InMemory) Processed() []string {
	return seam.ProcessedIDs(m.store)
}

// AwaitProcessed waits until processor has handled the event eventID (its marker is committed), at
// most within. A handler runs in [snodra.DefaultProcessor] unless [snodra.ProcessingGroup] names
// another; "" is the default processor.
func (m *InMemory) AwaitProcessed(eventID, processor string, within time.Duration) {
	m.tb.Helper()
	if processor == "" {
		processor = snodra.DefaultProcessor
	}
	marker := snodra.ProcessorMarker(processor, eventID)
	await(m, fmt.Sprintf("event %s processed by %s", eventID, processor), within, m.Processed,
		func(ids []string) bool {
			for _, id := range ids {
				if id == marker {
					return true
				}
			}
			return false
		}, func(ids []string) string { return "the markers [" + strings.Join(ids, ", ") + "]" })
}

// await reads until done holds, at most within; then it fails the test with what it saw.
func await[T any](m *InMemory, what string, within time.Duration, read func() T, done func(T) bool, describe func(T) string) T {
	m.tb.Helper()
	deadline := time.Now().Add(within)
	for {
		seen := read()
		if done(seen) {
			return seen
		}
		if time.Now().After(deadline) {
			m.tb.Fatalf("snodratest: %s within %v; saw %s", what, within, describe(seen))
			return seen
		}
		time.Sleep(inMemoryPoll)
	}
}

func describeDeliveries(events []snodra.Delivery) string {
	parts := make([]string, len(events))
	for i, event := range events {
		parts[i] = event.Headers[snodra.HeaderType] + " " + string(event.Payload)
	}
	return fmt.Sprintf("%d: [%s]", len(events), strings.Join(parts, ", "))
}

func describeLetters(letters []snodra.DeadLetter) string {
	parts := make([]string, len(letters))
	for i, letter := range letters {
		parts[i] = fmt.Sprintf("%s %s of %s (%s)", letter.Reason, letter.EventType, letter.Processor, letter.Error.Message)
	}
	return fmt.Sprintf("%d: [%s]", len(letters), strings.Join(parts, ", "))
}

// testLog writes the app's log to the test's log, until the test's cleanup closed it.
type testLog struct {
	tb     testing.TB
	closed atomic.Bool
}

func (l *testLog) Write(p []byte) (int, error) {
	if !l.closed.Load() {
		l.tb.Log(strings.TrimRight(string(p), "\n"))
	}
	return len(p), nil
}

func (l *testLog) close() { l.closed.Store(true) }
