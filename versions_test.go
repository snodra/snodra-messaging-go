package snodra

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/snodra/snodra-messaging-go/internal/fakehub"
	"github.com/snodra/snodra-messaging-go/internal/hubpb"
)

// verEvent is an event of version 2.
type verEvent struct {
	OrderID string `json:"orderId"`
}

func (verEvent) MessageType() string    { return "ver.Event" }
func (verEvent) MessageVersion() uint32 { return 2 }

// wantVersions fails unless headers carry exactly the two version headers payload and response.
func wantVersions(t *testing.T, headers map[string]string, payload, response string) {
	t.Helper()
	is(t, headers["snodra-schema-version"], payload)
	is(t, headers["snodra-response-schema-version"], response)
}

func TestEveryModeSendsBothVersionHeaders(t *testing.T) {
	app, _, s := sending(t, fakehub.Ack("hub-1"))
	ctx := context.Background()

	sent := async(func() (ctPlaced, error) { return Send[ctPlaced](ctx, app.Commands(), ctPlace{OrderID: "o-1"}) })
	r := s.RecvRequest(t)
	wantVersions(t, r.GetHeaders(), "2", "3")
	s.Send(t, replyTo(r.GetId(), `{"orderId":"o-1"}`))
	is(t, await(t, sent).err, nil)

	// A reply that is not a versioned message is version 1; the payload version is the request's.
	queried := async(func() (ctView, error) { return Send[ctView](ctx, app.Queries(), ctGet{OrderID: "o-1"}) })
	r = s.RecvRequest(t)
	wantVersions(t, r.GetHeaders(), "1", "1")
	s.Send(t, replyTo(r.GetId(), `{"total":1}`))
	is(t, await(t, queried).err, nil)

	// A command whose reply is Empty.
	cmd := async(func() (Empty, error) { return Send[Empty](ctx, app.Commands(), ctPlace{OrderID: "o-1"}) })
	r = s.RecvRequest(t)
	wantVersions(t, r.GetHeaders(), "2", "1")
	s.Send(t, replyTo(r.GetId(), `{}`))
	is(t, await(t, cmd).err, nil)

	gathered := async(func() (*Gathered[ctPlaced], error) {
		return ScatterGather[ctPlaced](ctx, app.Queries(), ctGet{OrderID: "o-1"})
	})
	r = s.RecvRequest(t)
	is(t, r.GetMode(), hubpb.RequestMode_SCATTER_GATHER)
	wantVersions(t, r.GetHeaders(), "1", "3")
	s.Send(t, endOf(r.GetId(), 0, 0, 0))
	await(t, gathered)

	streamed := async(func() ([]ctPlaced, error) { return collect(Stream[ctPlaced](ctx, app.Queries(), ctList{})) })
	r = s.RecvRequest(t)
	is(t, r.GetMode(), hubpb.RequestMode_STREAMING)
	wantVersions(t, r.GetHeaders(), "1", "3")
	s.Send(t, streamEnd(r.GetId(), 0, nil))
	is(t, await(t, streamed).err, nil)

	sub := async(func() (*Subscription[ctInitial, ctUpdate], error) {
		return Subscribe[ctInitial, ctUpdate](ctx, app.Queries(), ctWatch{Topic: "t"})
	})
	r = s.RecvRequest(t)
	is(t, r.GetMode(), hubpb.RequestMode_SUBSCRIPTION)
	wantVersions(t, r.GetHeaders(), "1", "6")
	s.Send(t, partOf(r.GetId(), 1, "B", "b1", `{"value":0}`, nil))
	o := await(t, sub)
	is(t, o.err, nil)
	o.value.Close()
}

func TestTheLocalPathCarriesBothVersionHeaders(t *testing.T) {
	hub := fakehub.Start(t)
	seen := make(chan MessageInfo, 2)
	app, s := serving(t, hub, func(app *App) {
		is(t, CommandHandler(app, func(ctx context.Context, p ctPlace) (ctPlaced, error) {
			info, _ := MessageFrom(ctx)
			seen <- info
			_ = p
			return ctPlaced{}, nil
		}), nil)
		is(t, QueryHandler(app, func(ctx context.Context, g ctGet) (ctView, error) {
			info, _ := MessageFrom(ctx)
			seen <- info
			return ctView{}, nil
		}), nil)
	})
	_, err := Send[ctPlaced](context.Background(), app.Commands(), ctPlace{OrderID: "o-1"})
	is(t, err, nil)
	wantVersions(t, receive(t, seen).Headers, "2", "3")
	_, err = Send[ctView](context.Background(), app.Queries(), ctGet{OrderID: "o-1"})
	is(t, err, nil)
	wantVersions(t, receive(t, seen).Headers, "1", "1")
	s.Nothing(t, 100*ms, "request")
}

func TestAReservedVersionHeaderIsRefusedInAnyLetterCase(t *testing.T) {
	app, _, s := sending(t, fakehub.Ack("hub-1"))
	for _, name := range []string{"Snodra-Schema-Version", "snodra-schema-version", "SNODRA-RESPONSE-SCHEMA-VERSION", "Snodra-Response-Schema-Version"} {
		_, err := Send[Empty](context.Background(), app.Commands(), ctPlace{}, Header(name, "9"))
		is(t, errors.Is(err, ErrReservedHeader), true)
	}
	s.Nothing(t, 100*ms, "request") // nothing was sent, nothing overwritten
}

func TestAMessageWithVersionZeroIsNotSent(t *testing.T) {
	app, _, s := sending(t, fakehub.Ack("hub-1"))
	_, err := Send[Empty](context.Background(), app.Commands(), ctZero{})
	is(t, err != nil, true)
	s.Nothing(t, 100*ms, "request")
}

type ctZero struct{}

func (ctZero) MessageType() string    { return "ct.Zero" }
func (ctZero) MessageVersion() uint32 { return 0 }

func TestASagaRecordsTheVersionsOfEachCommand(t *testing.T) {
	store := NewMemoryMessageStore()
	events := NewMemoryEventStore()
	settings := consumerSettings()
	settings.sagaPoll = time.Hour

	// The first instance records the commands and goes away; its relay never runs.
	recorder := newApp(t, HubAddress("127.0.0.1:1"), WithStore(store), WithEventStore(events),
		withEventSettings(settings), OutboxEnabled(false))
	is(t, CommandHandler(recorder, func(context.Context, ctPlace) (ctPlaced, error) { return ctPlaced{}, nil }), nil)
	is(t, HandleSaga[sagaState](recorder, "orders", func(d *SagaDefinition[sagaState]) {
		d.StartOn(StartedOn(Associate("orderId", func(e OrderPlaced) string { return e.OrderID }),
			func(_ context.Context, saga *SagaContext, _ *sagaState, event OrderPlaced) error {
				// Handled here with a versioned reply: version 2 and 3.
				if err := saga.Send(ctPlace{OrderID: event.OrderID}, "k-1"); err != nil {
					return err
				}
				// Not handled here, the reply named by the caller: version 1 and 3.
				if err := SendReply[ctPlaced](saga, ctGet{OrderID: event.OrderID}, "k-2"); err != nil {
					return err
				}
				// Not handled here, no reply named: 1 and 1.
				return saga.Send(ctList{}, "k-3")
			}))
	}), nil)
	recorder.sagaRuntime = newSagaRuntime(recorder)
	_, err := recorder.sagaRuntime.process(context.Background(), sagaMessage{id: "e-1", typeName: "orders.OrderPlaced",
		correlationID: "c-1", headers: map[string]string{HeaderCorrelationID: "c-1"}}, []byte(`{"orderId":"o-1"}`))
	is(t, err, nil)
	live, err := store.Sagas().Sagas.FindLive(context.Background(), "orders", "orderId", "o-1")
	if err != nil || len(live) != 1 {
		t.Fatalf("live: %+v, %v", live, err)
	}
	var recorded [3]map[string]string
	for i := range recorded {
		entry, err := store.Sagas().Dispatch.NextPending(context.Background(), live[0].ID)
		if err != nil || entry == nil {
			t.Fatalf("entry %d: %+v, %v", i, entry, err)
		}
		recorded[i] = entry.Headers
		is(t, store.Sagas().Dispatch.MarkDispatched(context.Background(), entry.ID, time.Now()), nil)
	}
	wantVersions(t, recorded[0], "2", "3")
	wantVersions(t, recorded[1], "1", "3")
	wantVersions(t, recorded[2], "1", "1")
}

func TestARestartedRelaySendsTheRecordedVersions(t *testing.T) {
	hub := fakehub.Start(t)
	store := NewMemoryMessageStore()
	events := NewMemoryEventStore()
	settings := consumerSettings()
	settings.sagaPoll = time.Hour

	recorder := newApp(t, HubAddress("127.0.0.1:1"), WithStore(store), WithEventStore(events),
		withEventSettings(settings), OutboxEnabled(false))
	is(t, HandleSaga[sagaState](recorder, "orders", func(d *SagaDefinition[sagaState]) {
		d.StartOn(StartedOn(Associate("orderId", func(e OrderPlaced) string { return e.OrderID }),
			func(_ context.Context, saga *SagaContext, _ *sagaState, event OrderPlaced) error {
				return SendReply[ctPlaced](saga, ctPlace{OrderID: event.OrderID}, "k-1")
			}))
	}), nil)
	recorder.sagaRuntime = newSagaRuntime(recorder)
	_, err := recorder.sagaRuntime.process(context.Background(), sagaMessage{id: "e-1", typeName: "orders.OrderPlaced",
		correlationID: "c-1", headers: map[string]string{HeaderCorrelationID: "c-1"}}, []byte(`{"orderId":"o-1"}`))
	is(t, err, nil)

	// The restarted instance has the store only, and no handler of that command: the hub gets it.
	app, s := l3ServingAt(t, hub, time.Now, func(app *App) {
		is(t, HandleSaga[sagaState](app, "orders", func(d *SagaDefinition[sagaState]) {
			d.StartOn(StartedOn(Associate("orderId", func(e OrderPlaced) string { return e.OrderID }),
				func(context.Context, *SagaContext, *sagaState, OrderPlaced) error { return nil }))
		}), nil)
	}, WithStore(store), WithEventStore(events), withEventSettings(settings))
	done := make(chan error, 1)
	go func() { done <- newSagaRelay(app).poll(context.Background()) }()
	req := s.RecvRequest(t)
	is(t, req.GetType(), "ct.Place")
	wantVersions(t, req.GetHeaders(), "2", "3")
	is(t, req.GetHeaders()["saga-id"] != "", true)
	s.Send(t, replyTo(req.GetId(), `{}`))
	is(t, receive(t, done), nil)
}

func TestALocalSagaCommandCarriesTheRecordedVersions(t *testing.T) {
	store := NewMemoryMessageStore()
	events := NewMemoryEventStore()
	settings := consumerSettings()
	settings.sagaPoll = time.Hour
	seen := make(chan MessageInfo, 1)
	app := newApp(t, HubAddress("127.0.0.1:1"), WithStore(store), WithEventStore(events),
		withEventSettings(settings), OutboxEnabled(false))
	is(t, CommandHandler(app, func(ctx context.Context, p ctPlace) (ctPlaced, error) {
		info, _ := MessageFrom(ctx)
		seen <- info
		return ctPlaced{}, nil
	}), nil)
	is(t, HandleSaga[sagaState](app, "orders", func(d *SagaDefinition[sagaState]) {
		d.StartOn(StartedOn(Associate("orderId", func(e OrderPlaced) string { return e.OrderID }),
			func(_ context.Context, saga *SagaContext, _ *sagaState, event OrderPlaced) error {
				return saga.Send(ctPlace{OrderID: event.OrderID}, "")
			}))
	}), nil)
	app.sagaRuntime = newSagaRuntime(app)
	_, err := app.sagaRuntime.process(context.Background(), sagaMessage{id: "e-1", typeName: "orders.OrderPlaced",
		correlationID: "c-1", headers: map[string]string{HeaderCorrelationID: "c-1"}}, []byte(`{"orderId":"o-1"}`))
	is(t, err, nil)
	is(t, newSagaRelay(app).poll(context.Background()), nil)
	info := receive(t, seen)
	wantVersions(t, info.Headers, "2", "3")
	is(t, info.Headers["saga-id"] != "", true)
}

func TestAPublishedEventCarriesItsSchemaVersion(t *testing.T) {
	store := NewMemoryMessageStore()
	app := eventsApp(t, WithStore(store), WithEventStore(NewMemoryEventStore()), OutboxEnabled(false))
	is(t, Publish(context.Background(), app.Events(), verEvent{OrderID: "o-1"}), nil)
	is(t, Publish(context.Background(), app.Events(), OrderShipped{OrderID: "o-1"}), nil)
	entries, err := store.Outbox().Claim(context.Background(), "t", time.Minute, 10)
	if err != nil || len(entries) != 2 {
		t.Fatalf("entries: %+v, %v", entries, err)
	}
	is(t, entries[0].Headers[HeaderSchemaVersion], "2")
	is(t, entries[1].Headers[HeaderSchemaVersion], "1") // explicit also for version 1
	out := newOutboxRelay(app).outgoing(entries[0])
	is(t, out.Headers[HeaderSchemaVersion], "2")
}

func TestASagaPublishedEventCarriesItsSchemaVersion(t *testing.T) {
	app, store, _ := sagaTestApp(t)
	is(t, HandleSaga[sagaState](app, "orders", func(d *SagaDefinition[sagaState]) {
		d.StartOn(StartedOn(Associate("orderId", func(e OrderPlaced) string { return e.OrderID }),
			func(_ context.Context, saga *SagaContext, _ *sagaState, event OrderPlaced) error {
				return saga.Publish(verEvent{OrderID: event.OrderID}, "")
			}))
	}), nil)
	app.sagaRuntime = newSagaRuntime(app)
	_, err := app.sagaRuntime.process(context.Background(), sagaMessage{id: "e-1", typeName: "orders.OrderPlaced",
		correlationID: "c-1", headers: map[string]string{HeaderCorrelationID: "c-1"}}, []byte(`{"orderId":"o-1"}`))
	is(t, err, nil)
	is(t, newSagaRelay(app).poll(context.Background()), nil)
	entries, err := store.Outbox().Claim(context.Background(), "t", time.Minute, 10)
	if err != nil || len(entries) != 1 {
		t.Fatalf("the outbox: %+v, %v", entries, err)
	}
	is(t, entries[0].Headers[HeaderSchemaVersion], "2")
}

func TestHeaderVersionReadsTheGrammar(t *testing.T) {
	for value, want := range map[string]uint32{"1": 1, "2": 2, "10": 10, "4294967295": 4294967295} {
		got, ok := parseVersion(value)
		is(t, ok, true)
		is(t, got, want)
	}
	for _, value := range []string{"", "0", "01", "-1", "+1", " 1", "1 ", "1.0", "4294967296", "x", "١"} {
		_, ok := parseVersion(value)
		is(t, ok, false)
	}
	v, ok := headerVersion(map[string]string{}, HeaderSchemaVersion)
	is(t, ok, true)
	is(t, v, uint32(1)) // absent reads 1
}

// versionedConsumer starts an app whose default processor handles verEvent (version 2) and counts
// what it gets; it returns the stores around it.
func versionedConsumer(t *testing.T, calls *atomic.Int64, extra ...Option) (*MemoryMessageStore, *MemoryEventStore, *ackObserver) {
	t.Helper()
	store := NewMemoryMessageStore()
	events := NewMemoryEventStore()
	observer := &ackObserver{EventStore: events}
	app := eventsApp(t, append([]Option{WithStore(store), WithEventStore(observer), withEventSettings(consumerSettings())}, extra...)...)
	is(t, EventHandler(app, func(context.Context, verEvent) error {
		calls.Add(1)
		return nil
	}), nil)
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	return store, events, observer
}

func TestARecordOfAnotherVersionIsSkippedAcknowledgedAndNotParked(t *testing.T) {
	var calls atomic.Int64
	store, events, observer := versionedConsumer(t, &calls)
	publishTestEvent(t, events, "old-1", "ver.Event", nil, map[string]string{HeaderSchemaVersion: "1"})
	publishTestEvent(t, events, "new-1", "ver.Event", nil, map[string]string{HeaderSchemaVersion: "3"})
	publishTestEvent(t, events, "absent-1", "ver.Event", nil, nil) // absent reads 1
	publishTestEvent(t, events, "mine-1", "ver.Event", nil, map[string]string{HeaderSchemaVersion: "2"})
	waitUntil(t, "the four acknowledgements", func() bool { return observer.count() >= 4 })
	is(t, calls.Load(), int64(1)) // the position advanced past the skipped records to mine-1
	for _, id := range []string{"old-1", "new-1", "absent-1"} {
		if exists, err := store.Processed().Exists(context.Background(), ProcessorMarker(DefaultProcessor, id)); err != nil || exists {
			t.Fatalf("the skipped record %s has a marker: %v, %v", id, exists, err)
		}
	}
	letters, err := store.DeadLetters().List(context.Background(), DefaultProcessor, 0)
	if err != nil || len(letters) != 0 {
		t.Fatalf("a skipped record was parked: %v, %v", letters, err)
	}
	if exists, err := store.Processed().Exists(context.Background(), ProcessorMarker(DefaultProcessor, "mine-1")); err != nil || !exists {
		t.Fatalf("mine-1 has no marker: %v, %v", exists, err)
	}
}

func TestAnAbsentVersionReadsOne(t *testing.T) {
	store := NewMemoryMessageStore()
	events := NewMemoryEventStore()
	observer := &ackObserver{EventStore: events}
	app := eventsApp(t, WithStore(store), WithEventStore(observer), withEventSettings(consumerSettings()))
	var calls atomic.Int64
	is(t, EventHandler(app, func(context.Context, OrderPlaced) error { calls.Add(1); return nil }), nil)
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	publishTestEvent(t, events, "e-1", "orders.OrderPlaced", nil, nil) // no version header: version 1
	publishTestEvent(t, events, "e-2", "orders.OrderPlaced", nil, map[string]string{HeaderSchemaVersion: "1"})
	waitUntil(t, "both handled", func() bool { return calls.Load() == 2 })
}

func TestAMalformedVersionIsAnInvalidRecord(t *testing.T) {
	var calls atomic.Int64
	store, events, observer := versionedConsumer(t, &calls)
	for i, bad := range []string{"0", "02", "two", "", "-1", "4294967296", " 2"} {
		publishTestEvent(t, events, "bad-"+string(rune('a'+i)), "ver.Event", nil, map[string]string{HeaderSchemaVersion: bad})
	}
	waitUntil(t, "every acknowledgement", func() bool { return observer.count() >= 7 })
	is(t, calls.Load(), int64(0))
	letters, err := store.DeadLetters().List(context.Background(), DefaultProcessor, 0)
	if err != nil || len(letters) != 7 {
		t.Fatalf("letters: %d, %v", len(letters), err)
	}
	for _, letter := range letters {
		is(t, letter.Reason, DeadLetterInvalid)
	}
}

func TestATypeNoOneConsumesIsNotCheckedForItsVersion(t *testing.T) {
	var calls atomic.Int64
	store, events, observer := versionedConsumer(t, &calls)
	publishTestEvent(t, events, "other-1", "orders.Unknown", nil, map[string]string{HeaderSchemaVersion: "garbage"})
	waitUntil(t, "the acknowledgement", func() bool { return observer.count() >= 1 })
	letters, err := store.DeadLetters().List(context.Background(), DefaultProcessor, 0)
	if err != nil || len(letters) != 0 {
		t.Fatalf("letters: %v, %v", letters, err)
	}
}

func TestASagaStageSkipsAnotherVersionOfItsEvent(t *testing.T) {
	store := NewMemoryMessageStore()
	events := NewMemoryEventStore()
	observer := &ackObserver{EventStore: events}
	app := eventsApp(t, WithStore(store), WithEventStore(observer), withEventSettings(consumerSettings()))
	is(t, HandleSaga[sagaState](app, "orders", func(d *SagaDefinition[sagaState]) {
		d.StartOn(StartedOn(Associate("orderId", func(e verEvent) string { return e.OrderID }),
			func(_ context.Context, _ *SagaContext, state *sagaState, _ verEvent) error {
				state.Orders++
				return nil
			}))
	}), nil)
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	publishTestEvent(t, events, "o-1", "ver.Event", nil, map[string]string{HeaderSchemaVersion: "1"})
	publishTestEvent(t, events, "o-2", "ver.Event", nil, map[string]string{HeaderSchemaVersion: "2"})
	waitUntil(t, "the saga of the matching version", func() bool {
		live, err := store.Sagas().Sagas.FindLive(context.Background(), "orders", "orderId", "o-2")
		return err == nil && len(live) == 1
	})
	live, err := store.Sagas().Sagas.FindLive(context.Background(), "orders", "orderId", "o-1")
	if err != nil || len(live) != 0 {
		t.Fatalf("the other version started a saga: %v, %v", live, err)
	}
	waitUntil(t, "both acknowledgements", func() bool { return observer.count() >= 2 })
	letters, _ := store.DeadLetters().List(context.Background(), DefaultProcessor, 0)
	is(t, len(letters), 0)
}

// Request shapes whose response version both the contract and the request header decide.
type (
	parityOne     struct{}
	parityList    struct{}
	parityWatch   struct{}
	parityPlain   struct{ N int }
	parityAny     struct{}
	parityPointer struct{}
)

func (parityOne) MessageType() string     { return "parity.One" }
func (parityList) MessageType() string    { return "parity.List" }
func (parityWatch) MessageType() string   { return "parity.Watch" }
func (parityPlain) MessageType() string   { return "parity.Plain" }
func (parityAny) MessageType() string     { return "parity.Any" }
func (parityPointer) MessageType() string { return "parity.Pointer" }

// The contract and the request header take the response version from one function: the table lists
// the shapes (a message reply, also through a pointer, a slice, Empty, any, a plain structure, a
// stream item, a subscription's initial type) and compares them.
func TestTheRequestHeaderAndTheContractAgreeOnTheResponseVersion(t *testing.T) {
	type shape struct {
		name     string
		contract func() (document, error)
		header   func() (requestVersions, error)
		want     uint32
	}
	reply := func(name string, want uint32, contract func() (document, error), m Message, response reflect.Type) shape {
		return shape{name, contract, func() (requestVersions, error) { return versionsOf(m, m.MessageType(), response) }, want}
	}
	shapes := []shape{
		reply("a message reply", 3, responseDocument[parityOne, ctPlaced], parityOne{}, reflect.TypeFor[ctPlaced]()),
		reply("a pointer to a message reply", 3, responseDocument[parityPointer, *ctPlaced], parityPointer{}, reflect.TypeFor[*ctPlaced]()),
		reply("a plain structure", 1, responseDocument[parityPlain, ctView], parityPlain{}, reflect.TypeFor[ctView]()),
		reply("a slice of messages", 1, responseDocument[parityList, []ctPlaced], parityList{}, reflect.TypeFor[[]ctPlaced]()),
		reply("Empty", 1, responseDocument[parityOne, Empty], parityOne{}, reflect.TypeFor[Empty]()),
		reply("any", 1, responseDocument[parityAny, any], parityAny{}, reflect.TypeFor[any]()),
		reply("a stream item", 3, responseDocument[parityList, ctPlaced], parityList{}, reflect.TypeFor[ctPlaced]()),
		reply("a subscription's initial type", 6, subscriptionDocument[parityWatch, ctInitial, ctUpdate], parityWatch{}, reflect.TypeFor[ctInitial]()),
		reply("a subscription's plain initial type", 1, subscriptionDocument[parityWatch, ctView, ctUpdate], parityWatch{}, reflect.TypeFor[ctView]()),
	}
	for _, s := range shapes {
		doc, err := s.contract()
		is(t, err, nil)
		got, err := s.header()
		is(t, err, nil)
		if doc.version != s.want || got.response != s.want {
			t.Errorf("%s: contract %d, header %d, want %d", s.name, doc.version, got.response, s.want)
		}
	}
}

func TestTwoHandlersOfOneTypeInOneProcessorAgreeOnTheVersionWithoutAHub(t *testing.T) {
	app := newApp(t, HubAddress("127.0.0.1:1"), WithStore(NewMemoryMessageStore()), WithEventStore(NewMemoryEventStore()))
	is(t, EventHandler(app, ctTickOneHandler), nil)
	err := EventHandler(app, ctTickTwoHandler) // the same (default) processor, version 2
	if err == nil || !strings.Contains(err.Error(), "different versions") || !strings.Contains(err.Error(), "'ct.Tick'") {
		t.Fatalf("EventHandler: %v", err)
	}
	if err := app.Start(context.Background()); err == nil || !strings.Contains(err.Error(), "different versions") {
		t.Fatalf("Start: %v", err)
	}
}

func TestASkippedVersionIsCountedAndLoggedOnceAtInfo(t *testing.T) {
	var calls atomic.Int64
	recorder := &logRecorder{}
	store, events, observer := versionedConsumer(t, &calls, Logger(slog.New(recorder)))
	_ = store
	for i := range 5 {
		publishTestEvent(t, events, "v3-"+string(rune('a'+i)), "ver.Event", nil, map[string]string{HeaderSchemaVersion: "3"})
	}
	publishTestEvent(t, events, "v4-a", "ver.Event", nil, map[string]string{HeaderSchemaVersion: "4"})
	waitUntil(t, "six acknowledgements", func() bool { return observer.count() >= 6 })
	is(t, calls.Load(), int64(0))
	const info = "events of another version of a type are skipped: a publisher is on a different version"
	is(t, recorder.count(slog.LevelInfo, info), 2) // once per (type, version), not per record
	is(t, recorder.count(slog.LevelDebug, "an event record is another version of its type than the processor consumes; skipping it"), 6)
}

func TestAParkedRecordOfAnotherVersionIsSkippedByItsRetry(t *testing.T) {
	hub := fakehub.Start(t)
	store := NewMemoryMessageStore()
	var calls atomic.Int64
	app, s := l3Serving(t, hub, func(app *App) {
		is(t, EventHandler(app, func(context.Context, verEvent) error { calls.Add(1); return nil }), nil)
	}, WithStore(store), WithEventStore(NewMemoryEventStore()))
	park := func(position, version string) DeadLetter {
		letter := letterFor(DefaultProcessor, DefaultEventsSource, "0", position, "", DeadLetterHandlerFailed)
		letter.EventType = "ver.Event"
		letter.Headers[HeaderType] = "ver.Event"
		if version != "" {
			letter.Headers[HeaderSchemaVersion] = version
		}
		_, err := store.DeadLetters().Park(context.Background(), letter)
		is(t, err, nil)
		return letter
	}
	other, mine, bad := park("0", "1"), park("1", "2"), park("2", "x")

	s.Send(t, deadLetterRetryControl("retry-other", DefaultProcessor, other.ID))
	outcome := s.RecvControlReply(t).GetRetry()
	is(t, outcome.GetResult(), "Skipped") // the letter is gone and nothing failed
	is(t, outcome.GetDetail(), "letter is version 1, the processor consumes version 2")
	is(t, calls.Load(), int64(0)) // the handler did not run
	if got, _ := store.DeadLetters().Get(context.Background(), other.ID); got != nil {
		t.Fatalf("the letter of another version is still parked: %+v", got)
	}
	if exists, _ := store.Processed().Exists(context.Background(), ProcessorMarker(DefaultProcessor, other.EventID)); exists {
		t.Fatal("a skipped retry recorded a marker")
	}

	s.Send(t, deadLetterRetryControl("retry-bad", DefaultProcessor, bad.ID))
	is(t, s.RecvControlReply(t).GetRetry().GetResult(), retryNotRetriable)

	s.Send(t, deadLetterRetryControl("retry-mine", DefaultProcessor, mine.ID))
	is(t, s.RecvControlReply(t).GetRetry().GetResult(), retryRetried)
	is(t, calls.Load(), int64(1))

	// Retry-all counts the skipped as skipped.
	again := park("3", "9")
	s.Send(t, deadLetterRetryAllControl("retry-all", DefaultProcessor))
	all := s.RecvControlReply(t).GetRetryAll()
	is(t, all.GetSkipped() >= 1, true)
	if got, _ := store.DeadLetters().Get(context.Background(), again.ID); got != nil {
		t.Fatalf("retry-all kept the letter of another version: %+v", got)
	}
	is(t, app.processors[0].skippedTotal.Load() >= 2, true)
}

func TestTheSkippedVersionLogIsBounded(t *testing.T) {
	var s skippedVersions
	for v := uint32(1); v <= maxSkippedVersions; v++ {
		is(t, s.first("default", "ver.Event", v), firstSkip)
	}
	is(t, s.first("default", "ver.Event", 1), skipLogged)                     // remembered
	is(t, s.first("default", "ver.Event", maxSkippedVersions+1), skipLogFull) // the cap: one line
	is(t, s.first("default", "ver.Event", maxSkippedVersions+2), skipLogged)  // nothing more is added
	is(t, s.first("audit", "ver.Event", 1), skipLogged)
	is(t, len(s.seen), maxSkippedVersions)
	is(t, s.first("default", "ver.Event", 2), skipLogged) // the entries already there still count
}

func TestMoreSkippedVersionsThanTheCapLogOneFullLine(t *testing.T) {
	var calls atomic.Int64
	recorder := &logRecorder{}
	_, events, observer := versionedConsumer(t, &calls, Logger(slog.New(recorder)))
	const records = maxSkippedVersions + 20
	for i := range records {
		publishTestEvent(t, events, "v-"+strconv.Itoa(i), "ver.Event", nil,
			map[string]string{HeaderSchemaVersion: strconv.Itoa(i + 3)})
	}
	waitUntil(t, "every acknowledgement", func() bool { return observer.count() >= records })
	is(t, calls.Load(), int64(0))
	is(t, recorder.count(slog.LevelInfo, "events of another version of a type are skipped: a publisher is on a different version"), maxSkippedVersions)
	is(t, recorder.count(slog.LevelInfo, "too many distinct skipped event versions; further first skips are not reported"), 1)
}

func TestTheVersionCheckOfARetryComesBeforeTheNoHandlerCheck(t *testing.T) {
	hub := fakehub.Start(t)
	store := NewMemoryMessageStore()
	_, s := l3Serving(t, hub, func(app *App) {
		is(t, EventHandler(app, func(context.Context, verEvent) error { return nil }), nil)
	}, WithStore(store), WithEventStore(NewMemoryEventStore()))
	letter := letterFor(DefaultProcessor, DefaultEventsSource, "0", "0", "", DeadLetterHandlerFailed)
	letter.EventType = "ver.Event"
	letter.Headers[HeaderSchemaVersion] = "7"
	_, err := store.DeadLetters().Park(context.Background(), letter)
	is(t, err, nil)
	// A type the processor does not handle is NoHandler (Failed) whatever its version header says.
	other := letterFor(DefaultProcessor, DefaultEventsSource, "0", "1", "", DeadLetterHandlerFailed)
	other.EventType = "orders.Unknown"
	other.Headers[HeaderSchemaVersion] = "7"
	_, err = store.DeadLetters().Park(context.Background(), other)
	is(t, err, nil)
	s.Send(t, deadLetterRetryControl("retry-1", DefaultProcessor, letter.ID))
	is(t, s.RecvControlReply(t).GetRetry().GetResult(), "Skipped")
	s.Send(t, deadLetterRetryControl("retry-2", DefaultProcessor, other.ID))
	is(t, s.RecvControlReply(t).GetRetry().GetResult(), retryFailed)
}
