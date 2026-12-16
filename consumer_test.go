package snodra

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/snodra/snodra-messaging-go/internal/hubpb"
)

// consumerSettings are short settings for a consumer test.
func consumerSettings() eventSettings {
	s := defaultEventSettings()
	s.poll = 5 * time.Millisecond
	s.batch = 10
	s.lease = 100 * time.Millisecond
	s.sendTimeout = 20 * time.Millisecond
	s.consumerTries = 3
	s.consumerBackoff = time.Millisecond
	s.resubscribeMin = 5 * time.Millisecond
	s.resubscribeMax = 20 * time.Millisecond
	return s
}

// waitUntil waits until cond holds, at most 10 s, and fails naming what it waited for.
func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// recordingProcessed is a processed-event store that records what the consumer records.
type recordingProcessed struct {
	ProcessedStore
	mu      sync.Mutex
	markers []ProcessedMarker
}

func (p *recordingProcessed) Record(ctx context.Context, marker ProcessedMarker) (bool, error) {
	p.mu.Lock()
	p.markers = append(p.markers, marker)
	p.mu.Unlock()
	return p.ProcessedStore.Record(ctx, marker)
}

func (p *recordingProcessed) recorded() []ProcessedMarker {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]ProcessedMarker(nil), p.markers...)
}

// markerStore is a message store whose processed port is recordingProcessed.
type markerStore struct {
	MessageStore
	processed *recordingProcessed
}

func newMarkerStore(inner MessageStore) *markerStore {
	return &markerStore{MessageStore: inner, processed: &recordingProcessed{ProcessedStore: inner.Processed()}}
}

func (s *markerStore) Processed() ProcessedStore { return s.processed }

// ackObserver is an event store that counts acknowledgements and may check something about each.
type ackObserver struct {
	EventStore
	mu    sync.Mutex
	acks  int
	onAck func(segment, position string)
}

func (o *ackObserver) Subscribe(ctx context.Context, spec SubscriptionSpec) (EventSubscription, error) {
	sub, err := o.EventStore.Subscribe(ctx, spec)
	if err != nil {
		return nil, err
	}
	return &observedSubscription{EventSubscription: sub, observer: o}, nil
}

func (o *ackObserver) count() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.acks
}

func (o *ackObserver) acknowledged() {
	o.mu.Lock()
	o.acks++
	onAck := o.onAck
	o.mu.Unlock()
	if onAck != nil {
		onAck("", "")
	}
}

type observedSubscription struct {
	EventSubscription
	observer *ackObserver
}

func (s *observedSubscription) Ack(segment, position string) error {
	err := s.EventSubscription.Ack(segment, position)
	s.observer.acknowledged()
	return err
}

// silentStore is a message store whose outbox cannot wake the relay: the relay polls.
type silentStore struct{ MessageStore }

func (s silentStore) Outbox() OutboxStore { return silentOutbox{s.MessageStore.Outbox()} }

type silentOutbox struct{ OutboxStore }

func (silentOutbox) OnAppend(func()) func() { return func() {} }

// flakyCommitStore is a message store whose next commits fail, as a database's conflict would.
type flakyCommitStore struct {
	MessageStore
	failures atomic.Int64
}

func (s *flakyCommitStore) Begin(ctx context.Context) (context.Context, Tx, error) {
	txctx, tx, err := s.MessageStore.Begin(ctx)
	if err != nil {
		return nil, nil, err
	}
	return txctx, &flakyTx{Tx: tx, store: s}, nil
}

type flakyTx struct {
	Tx
	store *flakyCommitStore
}

func (t *flakyTx) Commit(ctx context.Context) error {
	if t.store.failures.Add(-1) >= 0 {
		_ = t.Rollback(ctx)
		return errors.New("the commit failed for the test")
	}
	return t.Tx.Commit(ctx)
}

// publishTestEvent appends an event to the in-memory event store as a publisher would.
func publishTestEvent(t testing.TB, events EventStore, id, typeName string, key *string, extra map[string]string) {
	t.Helper()
	headers := map[string]string{
		HeaderType:          typeName,
		HeaderID:            id,
		HeaderCorrelationID: "c-" + id,
		HeaderTimestamp:     eventTimestamp(time.Now()),
		HeaderSource:        "test-service",
		HeaderUserID:        "user-1",
	}
	for name, value := range extra {
		headers[name] = value
	}
	err := events.Publish(context.Background(), OutgoingEvent{
		Source:  DefaultEventsSource,
		ID:      id,
		Type:    typeName,
		Key:     key,
		Headers: headers,
		Payload: []byte(`{"orderId":"` + id + `"}`),
	})
	if err != nil {
		t.Fatalf("publish %s: %v", id, err)
	}
}

// L2-CONSUME: the stage-1 marker and the handlers' writes commit in one transaction; a failed
// attempt leaves neither, and the retry records both.
func TestConsumerRecordsTheMarkerAndHandlersInOneTransaction(t *testing.T) {
	store := newMarkerStore(NewMemoryMessageStore())
	events := NewMemoryEventStore()
	observer := &ackObserver{EventStore: events}
	app := eventsApp(t, WithStore(store), WithEventStore(observer), withEventSettings(consumerSettings()), OutboxEnabled(false))
	var calls atomic.Int64
	if err := EventHandler(app, func(ctx context.Context, event OrderPlaced) error {
		if calls.Add(1) == 1 {
			// The failed attempt's writes, the marker included, roll back.
			if err := Publish(ctx, app.Events(), OrderShipped{OrderID: event.OrderID}); err != nil {
				return err
			}
			return errors.New("the first attempt fails")
		}
		return Publish(ctx, app.Events(), OrderShipped{OrderID: event.OrderID})
	}); err != nil {
		t.Fatal(err)
	}
	observer.onAck = func(string, string) {
		exists, err := store.Processed().Exists(context.Background(), ProcessorMarker(DefaultProcessor, "evt-1"))
		if err != nil || !exists {
			t.Errorf("an event was acknowledged before its marker committed: exists=%v err=%v", exists, err)
		}
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	publishTestEvent(t, events, "evt-1", "orders.OrderPlaced", nil, nil)
	waitUntil(t, "the handler's second attempt", func() bool { return calls.Load() >= 2 })
	waitUntil(t, "the event's acknowledgement", func() bool { return observer.count() >= 1 })
	if exists, err := store.Processed().Exists(context.Background(), ProcessorMarker(DefaultProcessor, "evt-1")); err != nil || !exists {
		t.Fatalf("marker: %v, %v", exists, err)
	}
	// Exactly one event was published: the failed attempt's append rolled back with its marker.
	if pending, err := store.Outbox().Pending(context.Background()); err != nil || pending != 1 {
		t.Fatalf("pending: %d, %v", pending, err)
	}
	entry := claimEntry(t, store.Outbox())
	is(t, entry.Type, "orders.OrderShipped")
	markers := store.processed.recorded()
	if len(markers) != 2 {
		t.Fatalf("markers recorded: %d", len(markers))
	}
	for _, marker := range markers {
		is(t, marker.ID, "processor:default:evt-1")
		is(t, marker.Type, "orders.OrderPlaced")
		is(t, marker.Processor, DefaultProcessor)
		is(t, marker.Source, DefaultEventsSource)
		is(t, marker.Segment, "0")
		is(t, marker.Position, "0")
	}
}

// L2-CONSUME: a duplicate marker skips the handlers and is acknowledged.
func TestConsumerSkipsADuplicate(t *testing.T) {
	store := NewMemoryMessageStore()
	events := NewMemoryEventStore()
	observer := &ackObserver{EventStore: events}
	app := eventsApp(t, WithStore(store), WithEventStore(observer), OutboxEnabled(true), withEventSettings(consumerSettings()))
	var calls atomic.Int64
	handled := make(chan struct{}, 2)
	if err := EventHandler(app, func(context.Context, OrderPlaced) error {
		calls.Add(1)
		handled <- struct{}{}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	publishTestEvent(t, events, "dup", "orders.OrderPlaced", nil, nil)
	<-handled
	waitUntil(t, "the first acknowledgement", func() bool { return observer.count() >= 1 })
	// A redelivery of the same event id: the marker skips it, and it is acknowledged.
	publishTestEvent(t, events, "dup", "orders.OrderPlaced", nil, nil)
	waitUntil(t, "the duplicate's acknowledgement", func() bool { return observer.count() >= 2 })
	is(t, calls.Load(), int64(1))
}

// L2-CONSUME: an event type no handler handles is acknowledged and runs nothing.
func TestConsumerAcknowledgesAnUnknownTypeWithoutAMarker(t *testing.T) {
	store := NewMemoryMessageStore()
	events := NewMemoryEventStore()
	observer := &ackObserver{EventStore: events}
	app := eventsApp(t, WithStore(store), WithEventStore(observer), OutboxEnabled(true), withEventSettings(consumerSettings()))
	var calls atomic.Int64
	if err := EventHandler(app, func(context.Context, OrderPlaced) error {
		calls.Add(1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	publishTestEvent(t, events, "unknown-1", "orders.Unknown", nil, nil)
	publishTestEvent(t, events, "known-1", "orders.OrderPlaced", nil, nil)
	waitUntil(t, "both acknowledgements", func() bool { return observer.count() >= 2 })
	is(t, calls.Load(), int64(1))
	if exists, err := store.Processed().Exists(context.Background(), ProcessorMarker(DefaultProcessor, "unknown-1")); err != nil || exists {
		t.Fatalf("the unknown type has a marker: %v, %v", exists, err)
	}
}

// L3-DEAD-LETTERS: a record that fails every attempt is parked as a HANDLER_FAILED letter, and
// the next event goes on.
func TestConsumerParksARecordThatFailsEveryAttemptAndMovesOn(t *testing.T) {
	store := NewMemoryMessageStore()
	events := NewMemoryEventStore()
	observer := &ackObserver{EventStore: events}
	recorder := &logRecorder{}
	settings := consumerSettings()
	settings.consumerTries = 2
	app := eventsApp(t, WithStore(store), WithEventStore(observer), withEventSettings(settings), Logger(slog.New(recorder)))
	var badCalls, goodCalls atomic.Int64
	if err := EventHandler(app, func(ctx context.Context, event OrderPlaced) error {
		info, _ := MessageFrom(ctx)
		if info.ID == "bad-1" {
			badCalls.Add(1)
			return errors.New("this event never works")
		}
		goodCalls.Add(1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	publishTestEvent(t, events, "bad-1", "orders.OrderPlaced", nil, nil)
	publishTestEvent(t, events, "good-1", "orders.OrderPlaced", nil, nil)
	waitUntil(t, "the good event", func() bool { return goodCalls.Load() >= 1 })
	waitUntil(t, "both acknowledgements", func() bool { return observer.count() >= 2 })
	is(t, badCalls.Load(), int64(2))
	if exists, err := store.Processed().Exists(context.Background(), ProcessorMarker(DefaultProcessor, "bad-1")); err != nil || exists {
		t.Fatalf("the parked event has a marker: %v, %v", exists, err)
	}
	letters, err := store.DeadLetters().List(context.Background(), DefaultProcessor, 0)
	if err != nil || len(letters) != 1 {
		t.Fatalf("letters: %v, %v", letters, err)
	}
	is(t, letters[0].Reason, DeadLetterHandlerFailed)
	is(t, letters[0].Attempts, 2)
	is(t, letters[0].Error.Message, "this event never works")
	if recorder.count(slog.LevelError, "an event handler failed on every attempt; parking it as a dead letter") == 0 {
		t.Fatal("the park was not logged at error")
	}
}

// A panicking handler fails its attempt like an error and does not stop the processor.
func TestConsumerSurvivesAPanickingHandler(t *testing.T) {
	store := NewMemoryMessageStore()
	events := NewMemoryEventStore()
	observer := &ackObserver{EventStore: events}
	settings := consumerSettings()
	settings.consumerTries = 1
	app := eventsApp(t, WithStore(store), WithEventStore(observer), withEventSettings(settings))
	var goodCalls atomic.Int64
	if err := EventHandler(app, func(ctx context.Context, event OrderPlaced) error {
		info, _ := MessageFrom(ctx)
		if info.ID == "panic-1" {
			panic("boom")
		}
		goodCalls.Add(1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	publishTestEvent(t, events, "panic-1", "orders.OrderPlaced", nil, nil)
	publishTestEvent(t, events, "after-1", "orders.OrderPlaced", nil, nil)
	waitUntil(t, "the event after the panic", func() bool { return goodCalls.Load() >= 1 })
}

// L2-CONSUME: a record is acknowledged only after its transaction committed. A commit that fails
// leaves the marker uncommitted, the record is retried in place, and only the committed handling
// is acknowledged.
func TestConsumerAcknowledgesOnlyAfterTheCommit(t *testing.T) {
	inner := NewMemoryMessageStore()
	store := &flakyCommitStore{MessageStore: inner}
	store.failures.Store(1)
	events := NewMemoryEventStore()
	observer := &ackObserver{EventStore: events}
	settings := consumerSettings()
	settings.consumerTries = 3
	app := eventsApp(t, WithStore(store), WithEventStore(observer), withEventSettings(settings))
	var calls atomic.Int64
	if err := EventHandler(app, func(context.Context, OrderPlaced) error {
		calls.Add(1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	observer.onAck = func(string, string) {
		exists, err := inner.Processed().Exists(context.Background(), ProcessorMarker(DefaultProcessor, "commit-1"))
		if err != nil || !exists {
			t.Errorf("acknowledged before the marker committed: exists=%v err=%v", exists, err)
		}
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	publishTestEvent(t, events, "commit-1", "orders.OrderPlaced", nil, nil)
	waitUntil(t, "the acknowledgement after the second commit", func() bool { return observer.count() >= 1 })
	is(t, calls.Load(), int64(2))
}

// A crash between the publish and the mark loses nothing: the entry is published again after its
// lease, and the consumer handles the event once.
func TestACrashBetweenPublishAndMarkIsSkippedByTheConsumer(t *testing.T) {
	store := NewMemoryMessageStore()
	events := NewMemoryEventStore()
	observer := &ackObserver{EventStore: events}
	settings := consumerSettings()
	app := eventsApp(t, WithStore(store), WithEventStore(observer), withEventSettings(settings))
	var calls atomic.Int64
	if err := EventHandler(app, func(context.Context, OrderPlaced) error {
		calls.Add(1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// The event is appended, then a relay publishes it and crashes before marking it sent.
	if err := Publish(context.Background(), app.Events(), OrderPlaced{OrderID: "o-1"}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	claimed, err := store.Outbox().Claim(context.Background(), "crashed-relay", 0, 10)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claim: %d, %v", len(claimed), err)
	}
	if err := events.Publish(context.Background(), newOutboxRelay(app).outgoing(claimed[0])); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// The live relay publishes the entry again after the expired lease; the consumer handles the
	// first copy and skips the second.
	waitUntil(t, "the duplicate's acknowledgement", func() bool { return observer.count() >= 2 })
	is(t, calls.Load(), int64(1))
	if exists, err := store.Processed().Exists(context.Background(), ProcessorMarker(DefaultProcessor, claimed[0].ID)); err != nil || !exists {
		t.Fatalf("marker: %v, %v", exists, err)
	}
	published := events.Events(DefaultEventsSource)
	if len(published) != 2 {
		t.Fatalf("the event store holds %d copies, want 2", len(published))
	}
	if published[0].Headers[HeaderID] != published[1].Headers[HeaderID] {
		t.Fatalf("the copies have different ids: %s and %s",
			published[0].Headers[HeaderID], published[1].Headers[HeaderID])
	}
	waitUntil(t, "the outbox's empty backlog", func() bool {
		pending, err := store.Outbox().Pending(context.Background())
		return err == nil && pending == 0
	})
}

// idleOutbox observes the relay's claims: empty is closed at the first claim that came back
// empty, so a test knows the relay did its first poll and now waits for a wake or its timer. A
// silent one cannot wake the relay at all.
type idleOutbox struct {
	OutboxStore
	silent bool
	once   sync.Once
	empty  chan struct{}
}

func (o *idleOutbox) Claim(ctx context.Context, owner string, lease time.Duration, limit int) ([]OutboxEntry, error) {
	entries, err := o.OutboxStore.Claim(ctx, owner, lease, limit)
	if err == nil && len(entries) == 0 {
		o.once.Do(func() { close(o.empty) })
	}
	return entries, err
}

func (o *idleOutbox) OnAppend(wake func()) func() {
	if o.silent {
		return func() {}
	}
	return o.OutboxStore.OnAppend(wake)
}

// observingStore is a message store whose outbox is one idleOutbox.
type observingStore struct {
	MessageStore
	outbox *idleOutbox
}

func newObservingStore(inner MessageStore, silent bool) *observingStore {
	return &observingStore{
		MessageStore: inner,
		outbox:       &idleOutbox{OutboxStore: inner.Outbox(), silent: silent, empty: make(chan struct{})},
	}
}

func (s *observingStore) Outbox() OutboxStore { return s.outbox }

// waitForRelayedEvent waits until the event store holds n events of the default source.
func waitForRelayedEvent(t *testing.T, events *MemoryEventStore, n int) {
	t.Helper()
	waitUntil(t, fmt.Sprintf("%d relayed event(s)", n), func() bool {
		return len(events.Events(DefaultEventsSource)) == n
	})
}

// The relay publishes a committed append at once, not at its next poll: the append wakes it
// after its first, empty poll.
func TestTheRelayWakesOnACommittedAppend(t *testing.T) {
	store := newObservingStore(NewMemoryMessageStore(), false)
	events := NewMemoryEventStore()
	settings := consumerSettings()
	settings.poll = time.Hour
	app := eventsApp(t, WithStore(store), WithEventStore(events), withEventSettings(settings), ConsumerEnabled(false))
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	select {
	case <-store.outbox.empty:
	case <-time.After(5 * time.Second):
		t.Fatal("the relay did not take its first poll")
	}
	if err := Publish(context.Background(), app.Events(), OrderPlaced{OrderID: "wake-1"}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	waitForRelayedEvent(t, events, 1)
}

// Without a wake the relay polls.
func TestTheRelayPollsWhenTheStoreCannotWake(t *testing.T) {
	store := newObservingStore(NewMemoryMessageStore(), true)
	events := NewMemoryEventStore()
	settings := consumerSettings()
	settings.poll = 5 * time.Millisecond
	app := eventsApp(t, WithStore(store), WithEventStore(events), withEventSettings(settings), ConsumerEnabled(false))
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	select {
	case <-store.outbox.empty:
	case <-time.After(5 * time.Second):
		t.Fatal("the relay did not take its first poll")
	}
	if err := Publish(context.Background(), app.Events(), OrderPlaced{OrderID: "poll-1"}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	waitForRelayedEvent(t, events, 1)
}

// One event type handled in two processors reaches both; a failure in one does not affect the
// other, and each has its own marker.
func TestTwoProcessorsHandleOneEventIndependently(t *testing.T) {
	store := NewMemoryMessageStore()
	events := NewMemoryEventStore()
	settings := consumerSettings()
	settings.consumerTries = 2
	app := eventsApp(t, WithStore(store), WithEventStore(events), withEventSettings(settings))
	var defaultCalls, mailCalls atomic.Int64
	if err := EventHandler(app, func(context.Context, OrderPlaced) error {
		defaultCalls.Add(1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := EventHandler(app, func(context.Context, OrderPlaced) error {
		mailCalls.Add(1)
		return errors.New("the mail processor fails")
	}, ProcessingGroup("mail")); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	is(t, len(app.processors), 2)
	is(t, app.processors[0].subscription.Name, "orders-service.default")
	is(t, app.processors[1].subscription.Name, "orders-service.mail")
	publishTestEvent(t, events, "two-1", "orders.OrderPlaced", nil, nil)
	waitUntil(t, "the mail processor's attempts", func() bool { return mailCalls.Load() >= 2 })
	waitUntil(t, "the default processor's handling", func() bool { return defaultCalls.Load() >= 1 })
	// The default processor committed its marker; the failing one did not.
	waitUntil(t, "the default marker", func() bool {
		exists, err := store.Processed().Exists(context.Background(), "processor:default:two-1")
		return err == nil && exists
	})
	if exists, err := store.Processed().Exists(context.Background(), "processor:mail:two-1"); err != nil || exists {
		t.Fatalf("the mail marker: %v, %v", exists, err)
	}
}

// Shutdown stops the consumers and the relay, and waits for them.
func TestShutdownStopsTheEventBackground(t *testing.T) {
	store := NewMemoryMessageStore()
	events := NewMemoryEventStore()
	app := eventsApp(t, WithStore(store), WithEventStore(events), withEventSettings(consumerSettings()))
	if err := EventHandler(app, func(context.Context, OrderPlaced) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := app.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	select {
	case <-app.bgDone:
	case <-time.After(time.Second):
		t.Fatal("the background work outlived Shutdown")
	}
}

// An event published while handling an event carries that event's correlation id, userId and
// trace context; an event carries a user id, never a token.
func TestAnEventHandlersPublishedEventCarriesTheEventIdentity(t *testing.T) {
	store := NewMemoryMessageStore()
	events := NewMemoryEventStore()
	app := eventsApp(t, WithStore(store), WithEventStore(events), withEventSettings(consumerSettings()), OutboxEnabled(false))
	var calls atomic.Int64
	if err := EventHandler(app, func(ctx context.Context, event OrderPlaced) error {
		calls.Add(1)
		return Publish(ctx, app.Events(), OrderShipped{OrderID: event.OrderID})
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	publishTestEvent(t, events, "evt-2", "orders.OrderPlaced", nil, map[string]string{
		HeaderCorrelationID: "c-in",
		HeaderUserID:        "user-9",
		HeaderTraceparent:   testTraceparent,
	})
	waitUntil(t, "the handler's published event", func() bool { return calls.Load() >= 1 })
	waitUntil(t, "the outbox entry", func() bool {
		pending, err := store.Outbox().Pending(context.Background())
		return err == nil && pending == 1
	})
	entry := claimEntry(t, store.Outbox())
	is(t, entry.Type, "orders.OrderShipped")
	is(t, entry.Headers[HeaderCorrelationID], "c-in")
	is(t, entry.Headers[HeaderUserID], "user-9")
	is(t, entry.Headers[HeaderTraceparent], testTraceparent)
}

// A record without an id header is deduplicated by <source>-<segment>-<position>, as the
// specification says.
func TestAConsumerFallsBackToTheRecordPlaceForAnEventWithoutID(t *testing.T) {
	store := NewMemoryMessageStore()
	events := NewMemoryEventStore()
	app := eventsApp(t, WithStore(store), WithEventStore(events), withEventSettings(consumerSettings()), OutboxEnabled(false))
	var calls atomic.Int64
	if err := EventHandler(app, func(context.Context, OrderPlaced) error {
		calls.Add(1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	err := events.Publish(context.Background(), OutgoingEvent{
		Source:  DefaultEventsSource,
		ID:      "unused",
		Type:    "orders.OrderPlaced",
		Headers: map[string]string{HeaderType: "orders.OrderPlaced", HeaderCorrelationID: "c-1"},
		Payload: []byte(`{"orderId":"o-1"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the handling", func() bool { return calls.Load() >= 1 })
	fallback := DefaultEventsSource + "-0-0"
	waitUntil(t, "the fallback marker", func() bool {
		exists, err := store.Processed().Exists(context.Background(), ProcessorMarker(DefaultProcessor, fallback))
		return err == nil && exists
	})
}

// L3-DEAD-LETTERS: a record without a type header and one whose payload is not a JSON object run
// no handler, are acknowledged, leave no marker and are parked INVALID.
func TestConsumerParksMalformedRecords(t *testing.T) {
	store := NewMemoryMessageStore()
	events := NewMemoryEventStore()
	observer := &ackObserver{EventStore: events}
	recorder := &logRecorder{}
	app := eventsApp(t, WithStore(store), WithEventStore(observer), withEventSettings(consumerSettings()), Logger(slog.New(recorder)))
	var calls atomic.Int64
	if err := EventHandler(app, func(context.Context, OrderPlaced) error {
		calls.Add(1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	for _, record := range []OutgoingEvent{
		{Source: DefaultEventsSource, ID: "no-type", Headers: map[string]string{HeaderCorrelationID: "c-1"}, Payload: []byte(`{}`)},
		{Source: DefaultEventsSource, ID: "no-object", Type: "orders.OrderPlaced", Headers: map[string]string{HeaderType: "orders.OrderPlaced", HeaderID: "no-object"}, Payload: []byte(`[1,2]`)},
	} {
		if err := events.Publish(context.Background(), record); err != nil {
			t.Fatalf("publish %s: %v", record.ID, err)
		}
	}
	waitUntil(t, "both malformed records' acknowledgements", func() bool { return observer.count() >= 2 })
	is(t, calls.Load(), int64(0))
	for _, id := range []string{"no-type", "no-object"} {
		if exists, err := store.Processed().Exists(context.Background(), ProcessorMarker(DefaultProcessor, id)); err != nil || exists {
			t.Fatalf("the malformed record %s has a marker: %v, %v", id, exists, err)
		}
	}
	letters, err := store.DeadLetters().List(context.Background(), DefaultProcessor, 0)
	if err != nil || len(letters) != 2 {
		t.Fatalf("letters: %v, %v", letters, err)
	}
	for _, letter := range letters {
		is(t, letter.Reason, DeadLetterInvalid)
		is(t, letter.Error.Type, "InvalidMessage")
	}
	if n := recorder.count(slog.LevelWarn, "an event record has no type header; parking it as a dead letter"); n != 1 {
		t.Fatalf("the missing type was logged %d times", n)
	}
	if n := recorder.count(slog.LevelWarn, "an event record's payload is not a JSON object; parking it as a dead letter"); n != 1 {
		t.Fatalf("the non-object payload was logged %d times", n)
	}
}

// L3-DEAD-LETTERS: a payload that is a JSON object but does not decode into the handler's
// message type is not retried: no retry can change it. It is parked HANDLER_FAILED, as the
// reference parks its InvalidMessageException.
func TestConsumerParksAPayloadItsHandlerCannotReadWithoutRetrying(t *testing.T) {
	store := newMarkerStore(NewMemoryMessageStore())
	events := NewMemoryEventStore()
	observer := &ackObserver{EventStore: events}
	recorder := &logRecorder{}
	app := eventsApp(t, WithStore(store), WithEventStore(observer), withEventSettings(consumerSettings()), Logger(slog.New(recorder)))
	var calls atomic.Int64
	if err := EventHandler(app, func(context.Context, OrderPlaced) error {
		calls.Add(1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := events.Publish(context.Background(), OutgoingEvent{
		Source: DefaultEventsSource, ID: "undecodable", Type: "orders.OrderPlaced",
		Headers: map[string]string{HeaderType: "orders.OrderPlaced", HeaderID: "undecodable"},
		Payload: []byte(`{"orderId":123}`),
	}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the acknowledgement", func() bool { return observer.count() >= 1 })
	is(t, calls.Load(), int64(0))
	if markers := store.processed.recorded(); len(markers) != 1 {
		t.Fatalf("the handler's marker transaction was attempted %d times, want 1", len(markers))
	}
	if exists, err := store.Processed().Exists(context.Background(), "processor:default:undecodable"); err != nil || exists {
		t.Fatalf("marker: %v, %v", exists, err)
	}
	if n := recorder.count(slog.LevelError, "an event's payload cannot be read by its handler; parking it as a dead letter"); n != 1 {
		t.Fatalf("the unreadable payload was logged %d times", n)
	}
	letters, err := store.DeadLetters().List(context.Background(), DefaultProcessor, 0)
	if err != nil || len(letters) != 1 {
		t.Fatalf("letters: %v, %v", letters, err)
	}
	is(t, letters[0].Reason, DeadLetterHandlerFailed)
	is(t, letters[0].Attempts, 1)
	is(t, letters[0].Error.Type, "InvalidMessage")
}

// ConsumerEnabled(false) starts no subscription: the event is relayed but no handler runs and no
// marker is recorded.
func TestConsumerEnabledFalseReadsNothing(t *testing.T) {
	store := newMarkerStore(NewMemoryMessageStore())
	events := NewMemoryEventStore()
	app := eventsApp(t, WithStore(store), WithEventStore(events), withEventSettings(consumerSettings()), ConsumerEnabled(false))
	var calls atomic.Int64
	if err := EventHandler(app, func(context.Context, OrderPlaced) error {
		calls.Add(1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	admin, err := events.Admin(SubscriptionSpec{Name: "orders-service.default", Source: DefaultEventsSource})
	if err != nil {
		t.Fatal(err)
	}
	members, err := admin.Members(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	is(t, len(members), 0)
	if err := Publish(context.Background(), app.Events(), OrderPlaced{OrderID: "unread"}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	waitForRelayedEvent(t, events, 1)
	is(t, calls.Load(), int64(0))
	if markers := store.processed.recorded(); len(markers) != 0 {
		t.Fatalf("a disabled consumer recorded markers: %v", markers)
	}
}

// downSagaMarkers is a saga marker port that fails every read of one event's marker, as a
// message store that is down for that saga stage: the stage can neither apply nor park it.
type downSagaMarkers struct {
	SagaMarkerStore
	event  string
	reads  atomic.Int64
	onRead func() // when set, called on each failing read
}

func (m *downSagaMarkers) Exists(ctx context.Context, id string) (bool, error) {
	if strings.HasSuffix(id, ":"+m.event) {
		m.reads.Add(1)
		if m.onRead != nil {
			m.onRead()
		}
		return false, errors.New("the saga store is down")
	}
	return m.SagaMarkerStore.Exists(ctx, id)
}

type downSagaStore struct {
	*MemoryMessageStore
	sagas SagaStores
}

func (s *downSagaStore) Sagas() SagaStores { return s.sagas }

// A record whose saga stage keeps failing (its store cannot apply or park the event) is given up
// after the consumer's attempts: logged at error, counted in the processor's failures with the
// processor failing, and the next record goes on. Without a sequenced letter it is acknowledged
// and counted failed, never parked (stage 1, when the processor has handlers, ran once); a
// record parked SEQUENCED behind an earlier letter of its key is still parked.
func TestAFailingSagaStageIsGivenUpAfterTheConsumersAttempts(t *testing.T) {
	cases := []struct {
		name                string
		withHandler, behind bool
		log, badOutcome     string
	}{
		{"sagas only", false, false, "an event's saga stage failed on every attempt; skipping the event", consumedFailed},
		{"after stage 1", true, false, "an event's saga stage failed on every attempt; skipping the event", consumedFailed},
		{"sequenced", true, true, "a sequenced event's saga stage failed on every attempt; parking the record without it", consumedParked},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			base := NewMemoryMessageStore()
			store := &downSagaStore{MemoryMessageStore: base, sagas: base.Sagas()}
			markers := &downSagaMarkers{SagaMarkerStore: store.sagas.Markers, event: "bad-1"}
			store.sagas.Markers = markers
			events, err := NewMemoryEventStoreWithSegments(1)
			if err != nil {
				t.Fatal(err)
			}
			observer := &ackObserver{EventStore: events}
			logs := &logRecorder{}
			rec := &recorder{}
			settings := consumerSettings()
			settings.consumerTries = 3
			settings.sagaAttempts = 1 // one attempt of the saga, then its park: two marker reads per stage
			key := "k1"
			var badKey *string
			if c.behind {
				// An earlier letter of the key, so the bad record is parked SEQUENCED behind it.
				earlier := letterFor(DefaultProcessor, DefaultEventsSource, "0", "0", key, DeadLetterHandlerFailed)
				if _, err := base.DeadLetters().Park(context.Background(), earlier); err != nil {
					t.Fatal(err)
				}
				badKey = &key
			}
			app := eventsApp(t, WithStore(store), WithEventStore(observer), withEventSettings(settings),
				withTimings(controlTimings()), Logger(slog.New(logs)), Telemetry(rec), OutboxEnabled(false))
			var stageOne atomic.Int64
			if c.withHandler {
				if err := EventHandler(app, func(ctx context.Context, _ OrderPlaced) error {
					if info, _ := MessageFrom(ctx); info.ID == "bad-1" {
						stageOne.Add(1)
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			if err := HandleSaga[sagaState](app, "orders", func(d *SagaDefinition[sagaState]) {
				d.StartOn(StartedOn(Associate("orderId", func(e OrderPlaced) string { return e.OrderID }),
					func(context.Context, *SagaContext, *sagaState, OrderPlaced) error { return nil }))
			}); err != nil {
				t.Fatal(err)
			}
			if err := app.Start(context.Background()); err != nil {
				t.Fatalf("Start: %v", err)
			}
			if c.behind {
				// The earlier letter's record, at position 0 of the only segment, of a type the
				// processor does not handle: the bad record comes after it.
				publishTestEvent(t, events, "earlier-0", "orders.Unhandled", nil, nil)
			}
			publishTestEvent(t, events, "bad-1", "orders.OrderPlaced", badKey, nil)
			publishTestEvent(t, events, "good-1", "orders.OrderPlaced", nil, nil)
			waitUntil(t, "both acknowledgements", func() bool { return observer.count() >= 2 })
			waitUntil(t, "the good record's saga", func() bool {
				live, err := base.Sagas().Sagas.FindLive(context.Background(), "orders", "orderId", "good-1")
				return err == nil && len(live) == 1
			})
			time.Sleep(20 * time.Millisecond) // nothing more may run for the bad record
			is(t, markers.reads.Load(), int64(2*settings.consumerTries))
			if c.withHandler && !c.behind {
				is(t, stageOne.Load(), int64(1))
			}
			letters, err := base.DeadLetters().List(context.Background(), DefaultProcessor, 0)
			if err != nil {
				t.Fatal(err)
			}
			sequenced := 0
			for _, letter := range letters {
				if letter.EventID == "bad-1" {
					if letter.Reason != DeadLetterSequenced {
						t.Fatalf("the bad record's letter: %+v", letter)
					}
					sequenced++
				}
			}
			is(t, sequenced, map[bool]int{true: 1, false: 0}[c.behind])
			if logs.count(slog.LevelError, c.log) != 1 {
				t.Fatalf("the give-up was not logged once at error: %q", c.log)
			}
			status := app.processorStatus(app.processors[0], time.Now())
			is(t, status.GetFailedTotal(), uint64(1))
			is(t, status.GetState(), hubpb.ProcessorState_PROCESSOR_FAILING)
			if !strings.HasPrefix(status.GetLastError(), "saga stage: ") {
				t.Fatalf("the last error: %q", status.GetLastError())
			}
			_, consumed, _ := rec.events()
			counts := map[string]int{}
			for _, consumed := range consumed {
				if consumed.processor == DefaultProcessor && consumed.typ == "orders.OrderPlaced" {
					counts[consumed.outcome]++
				}
			}
			if counts[c.badOutcome] != 1 || counts[consumedHandled] != 1 || len(counts) != 2 {
				t.Fatalf("the consumed counts: %v, want one %s and one handled", counts, c.badOutcome)
			}
		})
	}
}

// A record only the sagas handle counts in the processor's processed total once its saga stage
// committed, as a record its handlers handled does.
func TestASagasOnlyRecordCountsAsProcessed(t *testing.T) {
	store := NewMemoryMessageStore()
	events := NewMemoryEventStore()
	observer := &ackObserver{EventStore: events}
	app := eventsApp(t, WithStore(store), WithEventStore(observer), withEventSettings(consumerSettings()),
		OutboxEnabled(false))
	if err := HandleSaga[sagaState](app, "orders", func(d *SagaDefinition[sagaState]) {
		d.StartOn(StartedOn(Associate("orderId", func(e OrderPlaced) string { return e.OrderID }),
			func(context.Context, *SagaContext, *sagaState, OrderPlaced) error { return nil }))
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	publishTestEvent(t, events, "e-1", "orders.OrderPlaced", nil, nil)
	waitUntil(t, "the acknowledgement", func() bool { return observer.count() >= 1 })
	status := app.processorStatus(app.processors[0], time.Now())
	is(t, status.GetProcessedTotal(), uint64(1))
	is(t, status.GetFailedTotal(), uint64(0))
}

// A record only the sagas handle whose payload is not a JSON object is malformed like any other:
// parked as an INVALID letter (mode collection) before the saga stage sees it.
func TestASagasOnlyRecordThatIsNotAnObjectIsInvalid(t *testing.T) {
	store := NewMemoryMessageStore()
	events := NewMemoryEventStore()
	observer := &ackObserver{EventStore: events}
	rec := &recorder{}
	app := eventsApp(t, WithStore(store), WithEventStore(observer), withEventSettings(consumerSettings()),
		Telemetry(rec), OutboxEnabled(false))
	var ran atomic.Int64
	if err := HandleSaga[sagaState](app, "orders", func(d *SagaDefinition[sagaState]) {
		d.StartOn(StartedOn(Associate("orderId", func(e OrderPlaced) string { return e.OrderID }),
			func(context.Context, *SagaContext, *sagaState, OrderPlaced) error {
				ran.Add(1)
				return nil
			}))
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := events.Publish(context.Background(), OutgoingEvent{Source: DefaultEventsSource, ID: "e-1",
		Type: "orders.OrderPlaced", Headers: map[string]string{HeaderType: "orders.OrderPlaced", HeaderID: "e-1"},
		Payload: []byte(`["not","an","object"]`)}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the acknowledgement", func() bool { return observer.count() >= 1 })
	is(t, ran.Load(), int64(0))
	letters, err := store.DeadLetters().List(context.Background(), DefaultProcessor, 0)
	if err != nil || len(letters) != 1 || letters[0].Reason != DeadLetterInvalid {
		t.Fatalf("letters: %+v, %v", letters, err)
	}
	if failure, err := store.Sagas().Failures.Find(context.Background(), "orders:e-1"); err != nil || failure != nil {
		t.Fatalf("the saga stage saw the malformed record: %+v, %v", failure, err)
	}
	_, consumed, _ := rec.events()
	if len(consumed) != 1 || consumed[0].typ != "orders.OrderPlaced" || consumed[0].outcome != consumedParked {
		t.Fatalf("consumed: %+v", consumed)
	}
}

// A record whose own dead letter exists (parked before a crash) is acknowledged as a duplicate
// without running the saga stage: the stage ran when the record was parked.
func TestARecordWhoseLetterExistsSkipsTheSagaStage(t *testing.T) {
	base := NewMemoryMessageStore()
	store := &downSagaStore{MemoryMessageStore: base, sagas: base.Sagas()}
	markers := &downSagaMarkers{SagaMarkerStore: store.sagas.Markers, event: "r-1"}
	store.sagas.Markers = markers
	events, err := NewMemoryEventStoreWithSegments(1)
	if err != nil {
		t.Fatal(err)
	}
	observer := &ackObserver{EventStore: events}
	rec := &recorder{}
	key := "k1"
	own := letterFor(DefaultProcessor, DefaultEventsSource, "0", "0", key, DeadLetterHandlerFailed)
	own.EventID = "r-1"
	own.Headers = map[string]string{HeaderID: "r-1", HeaderType: "orders.OrderPlaced"}
	if _, err := base.DeadLetters().Park(context.Background(), own); err != nil {
		t.Fatal(err)
	}
	app := eventsApp(t, WithStore(store), WithEventStore(observer), withEventSettings(consumerSettings()),
		withTimings(controlTimings()), Telemetry(rec), OutboxEnabled(false))
	if err := EventHandler(app, func(context.Context, OrderPlaced) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := HandleSaga[sagaState](app, "orders", func(d *SagaDefinition[sagaState]) {
		d.StartOn(StartedOn(Associate("orderId", func(e OrderPlaced) string { return e.OrderID }),
			func(context.Context, *SagaContext, *sagaState, OrderPlaced) error { return nil }))
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	publishTestEvent(t, events, "r-1", "orders.OrderPlaced", &key, nil)
	waitUntil(t, "the acknowledgement", func() bool { return observer.count() >= 1 })
	is(t, markers.reads.Load(), int64(0))
	status := app.processorStatus(app.processors[0], time.Now())
	is(t, status.GetFailedTotal(), uint64(0))
	_, consumed, _ := rec.events()
	if len(consumed) != 1 || consumed[0].outcome != consumedDuplicate {
		t.Fatalf("consumed: %+v", consumed)
	}
}

// The saga stage runs within the record's attempts, on each of them and also after a failed stage
// 1: a stage-1 handler that needs three attempts leaves the failing saga stage none of its own,
// and the record is given up after the third.
func TestTheSagaStageRunsWithinTheRecordsAttempts(t *testing.T) {
	base := NewMemoryMessageStore()
	store := &downSagaStore{MemoryMessageStore: base, sagas: base.Sagas()}
	var mu sync.Mutex
	var steps []string
	step := func(what string) {
		mu.Lock()
		steps = append(steps, what)
		mu.Unlock()
	}
	markers := &downSagaMarkers{SagaMarkerStore: store.sagas.Markers, event: "bad-1"}
	markers.onRead = func() { step("saga") }
	store.sagas.Markers = markers
	events := NewMemoryEventStore()
	observer := &ackObserver{EventStore: events}
	settings := consumerSettings()
	settings.consumerTries = 3
	settings.sagaAttempts = 1
	settings.sagaHandlerPause = time.Millisecond
	app := eventsApp(t, WithStore(store), WithEventStore(observer), withEventSettings(settings),
		OutboxEnabled(false))
	var calls atomic.Int64
	if err := EventHandler(app, func(context.Context, OrderPlaced) error {
		if calls.Add(1) < 3 {
			step("handler-failed")
			return errors.New("not yet")
		}
		step("handler-ok")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := HandleSaga[sagaState](app, "orders", func(d *SagaDefinition[sagaState]) {
		d.StartOn(StartedOn(Associate("orderId", func(e OrderPlaced) string { return e.OrderID }),
			func(context.Context, *SagaContext, *sagaState, OrderPlaced) error { return nil }))
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	publishTestEvent(t, events, "bad-1", "orders.OrderPlaced", nil, nil)
	waitUntil(t, "the acknowledgement", func() bool { return observer.count() >= 1 })
	time.Sleep(20 * time.Millisecond)
	mu.Lock()
	got := strings.Join(steps, ",")
	mu.Unlock()
	// Each saga-stage run reads its marker twice: its one attempt, then the park.
	want := "handler-failed,saga,saga,handler-failed,saga,saga,handler-ok,saga,saga"
	if got != want {
		t.Fatalf("the steps:\n%s\nwant\n%s", got, want)
	}
	if letters, err := base.DeadLetters().List(context.Background(), DefaultProcessor, 0); err != nil || len(letters) != 0 {
		t.Fatalf("letters: %v, %v", letters, err)
	}
	status := app.processorStatus(app.processors[0], time.Now())
	is(t, status.GetFailedTotal(), uint64(1))
	is(t, status.GetProcessedTotal(), uint64(0))
}
