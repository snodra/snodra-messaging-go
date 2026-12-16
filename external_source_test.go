package snodra

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// partnerTopic is a partner's source read from an in-memory event store: a subscription of its
// own over the topic, whose acknowledgements, subscriptions and closes the tests count, and which
// fails on purpose when told to.
type partnerTopic struct {
	store *MemoryEventStore
	topic string
	group string

	subscribes    atomic.Int64
	closes        atomic.Int64
	failSubscribe atomic.Int64 // the next n subscribes fail
	failAcks      atomic.Int64 // the next n acks fail
	dropOnRefusal atomic.Bool  // a refused ack also breaks the connection: the next read fails
	failNext      atomic.Int64 // the next n reads fail
	panicOnNext   atomic.Bool

	mu    sync.Mutex
	acked []string // "<segment>@<position>"
}

func newPartnerTopic(t *testing.T) *partnerTopic {
	t.Helper()
	store, err := NewMemoryEventStoreWithSegments(1)
	if err != nil {
		t.Fatal(err)
	}
	return &partnerTopic{store: store, topic: "partner.printer", group: "orders-service.external.printer"}
}

func (p *partnerTopic) Source() string       { return p.topic }
func (p *partnerTopic) Subscription() string { return p.group }

func (p *partnerTopic) Subscribe(ctx context.Context) (EventSubscription, error) {
	p.subscribes.Add(1)
	if p.failSubscribe.Add(-1) >= 0 {
		return nil, errors.New("the partner's cluster is unreachable")
	}
	sub, err := p.store.Subscribe(ctx, SubscriptionSpec{Name: p.group, Source: p.topic})
	if err != nil {
		return nil, err
	}
	return &partnerSubscription{EventSubscription: sub, topic: p}, nil
}

// produce appends one partner record: a plain JSON body, the partner's own headers, a key.
func (p *partnerTopic) produce(t *testing.T, body string, headers map[string]string) {
	t.Helper()
	key := "k"
	if err := p.store.Publish(context.Background(), OutgoingEvent{Source: p.topic, Key: &key,
		Headers: headers, Payload: []byte(body)}); err != nil {
		t.Fatal(err)
	}
}

func (p *partnerTopic) acks() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.acked)
}

type partnerSubscription struct {
	EventSubscription
	topic *partnerTopic
}

func (s *partnerSubscription) Next(ctx context.Context) (SubscriptionEvent, error) {
	if s.topic.panicOnNext.Load() {
		panic("the add-on broke")
	}
	if s.topic.failNext.Add(-1) >= 0 {
		return nil, errors.New("the connection to the partner's cluster dropped")
	}
	return s.EventSubscription.Next(ctx)
}

func (s *partnerSubscription) Ack(segment, position string) error {
	if s.topic.failAcks.Add(-1) >= 0 {
		if s.topic.dropOnRefusal.Load() {
			s.topic.failNext.Store(1)
		}
		return errors.New("the commit was refused")
	}
	s.topic.mu.Lock()
	s.topic.acked = append(s.topic.acked, segment+"@"+position)
	s.topic.mu.Unlock()
	return s.EventSubscription.Ack(segment, position)
}

func (s *partnerSubscription) Close(ctx context.Context) error {
	s.topic.closes.Add(1)
	return s.EventSubscription.Close(ctx)
}

// printerTranslator reads `{"jobId", "status", "eventId"?}`: status "ignore" is ignored, "boom"
// fails, "invalid" is invalid, "panic" panics; eventId is the dedupe key.
type printerTranslator struct {
	calls   atomic.Int64
	mu      sync.Mutex
	records []ExternalRecord
}

func (tr *printerTranslator) translate(record ExternalRecord) (*TranslatedEvent, error) {
	tr.calls.Add(1)
	tr.mu.Lock()
	tr.records = append(tr.records, record)
	tr.mu.Unlock()
	var body struct {
		JobID   string `json:"jobId"`
		Status  string `json:"status"`
		EventID string `json:"eventId"`
	}
	if err := json.Unmarshal(record.Payload, &body); err != nil {
		return nil, fmt.Errorf("%w: the record is not JSON: %w", ErrInvalid, err)
	}
	switch body.Status {
	case "ignore":
		return nil, nil
	case "boom":
		return nil, errors.New("cannot translate")
	case "invalid":
		return nil, fmt.Errorf("%w: the partner sent a status this service cannot read", ErrInvalid)
	case "panic":
		panic("the translator broke")
	}
	return &TranslatedEvent{Event: whHook{JobID: body.JobID, Status: body.Status}, DedupeKey: body.EventID}, nil
}

func (tr *printerTranslator) seen() []ExternalRecord {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return slices.Clone(tr.records)
}

// sourceApp is ingressApp with the source "printer" on topic, translated by tr.
func sourceApp(t *testing.T, topic *partnerTopic, tr *printerTranslator, opts ...Option) (*App, *MemoryMessageStore, *whHandlers) {
	t.Helper()
	return ingressApp(t, append([]Option{ExternalSource("printer", topic, tr.translate)}, opts...)...)
}

func waitForAcks(t *testing.T, topic *partnerTopic, n int) {
	t.Helper()
	waitUntil(t, fmt.Sprintf("%d acknowledgements", n), func() bool { return len(topic.acks()) >= n })
}

func TestARecordIsTranslatedAndDispatchedOnce(t *testing.T) {
	topic := newPartnerTopic(t)
	tr := &printerTranslator{}
	app, store, handlers := sourceApp(t, topic, tr)
	start(t, app)

	topic.produce(t, `{"jobId":"j1","status":"done"}`, map[string]string{"x-partner": "acme"})
	waitForAcks(t, topic, 1)

	is(t, strings.Join(handlers.jobs(), ","), "j1")
	is(t, hooksOf(t, store, "j1"), 1)
	// The dedupe id is the source's name, the segment and the position; both stages' markers carry it.
	is(t, markerExists(t, store, "processor:default:printer:0:0"), true)
	is(t, markerExists(t, store, "saga:wh.Job:printer:0:0"), true)
	is(t, markerExists(t, store, IngressMarkerPrefix+"printer:0:0"), false)
	is(t, strings.Join(topic.acks(), ","), "0@0")

	records := tr.seen()
	is(t, len(records), 1)
	is(t, records[0].Source, "partner.printer")
	is(t, records[0].Segment, "0")
	is(t, records[0].Position, "0")
	is(t, *records[0].Key, "k")
	is(t, records[0].Headers["x-partner"], "acme")

	handlers.mu.Lock()
	info := handlers.infos[0]
	handlers.mu.Unlock()
	is(t, info.ID, "printer:0:0")
	is(t, info.Type, "wh.Hook")
	is(t, info.CorrelationID, "printer:0:0")
	is(t, info.Headers[HeaderID], "printer:0:0")
	is(t, info.Headers[HeaderSource], "printer")
	is(t, info.Headers[HeaderSchemaVersion], "1")
	is(t, info.Headers["x-partner"], "acme")

	// Never republished: nothing reached the outbox.
	entries, err := store.Outbox().Claim(context.Background(), "test", time.Minute, 10)
	is(t, err, nil)
	is(t, len(entries), 0)
}

func TestTheRecordsCorrelationIdIsTheEvents(t *testing.T) {
	topic := newPartnerTopic(t)
	tr := &printerTranslator{}
	app, _, handlers := sourceApp(t, topic, tr)
	start(t, app)

	topic.produce(t, `{"jobId":"j1","status":"done"}`, map[string]string{
		HeaderCorrelationID: "c-1", HeaderType: "partner.Printed", HeaderSchemaVersion: "7", HeaderID: "p-1"})
	waitForAcks(t, topic, 1)

	handlers.mu.Lock()
	info := handlers.infos[0]
	handlers.mu.Unlock()
	is(t, info.CorrelationID, "c-1")
	// The library's own headers replace the partner's of the same name.
	is(t, info.Headers[HeaderType], "wh.Hook")
	is(t, info.Headers[HeaderSchemaVersion], "1")
	is(t, info.Headers[HeaderID], "printer:0:0")
}

func TestARedeliveredRecordIsAppliedOnce(t *testing.T) {
	topic := newPartnerTopic(t)
	// The first commit is refused and the connection drops with it: the record was handled, never
	// acknowledged, and comes again to the next subscription.
	topic.failAcks.Store(1)
	topic.dropOnRefusal.Store(true)
	tr := &printerTranslator{}
	app, store, handlers := sourceApp(t, topic, tr)
	start(t, app)

	topic.produce(t, `{"jobId":"j2","status":"done"}`, nil)
	waitForAcks(t, topic, 1)

	is(t, tr.calls.Load(), int64(2))
	is(t, strings.Join(handlers.jobs(), ","), "j2")
	is(t, hooksOf(t, store, "j2"), 1)
	if topic.subscribes.Load() < 2 {
		t.Fatalf("subscribed %d times, want a second subscription after the dropped connection", topic.subscribes.Load())
	}
}

func TestARefusedAcknowledgementKeepsTheSubscription(t *testing.T) {
	topic := newPartnerTopic(t)
	topic.failAcks.Store(1)
	tr := &printerTranslator{}
	app, _, handlers := sourceApp(t, topic, tr)
	start(t, app)

	topic.produce(t, `{"jobId":"j2","status":"done"}`, nil)
	topic.produce(t, `{"jobId":"j3","status":"done"}`, nil)
	waitForAcks(t, topic, 1) // the second record's acknowledgement covers the first

	is(t, strings.Join(topic.acks(), ","), "0@1")
	is(t, strings.Join(handlers.jobs(), ","), "j2,j3")
	is(t, topic.subscribes.Load(), int64(1))
	is(t, topic.closes.Load(), int64(0))
}

func TestEachAttemptReadsTheRecordAsProduced(t *testing.T) {
	topic := newPartnerTopic(t)
	var payloads []string
	var mu sync.Mutex
	app, _, handlers := ingressApp(t, ExternalSource("printer", topic, func(r ExternalRecord) (*TranslatedEvent, error) {
		mu.Lock()
		payloads = append(payloads, string(r.Payload))
		first := len(payloads) == 1
		mu.Unlock()
		if first {
			copy(r.Payload, "XXXXXXXX") // a translator that scribbles on its input, then fails
			return nil, errors.New("cannot translate yet")
		}
		var body whHook
		if err := json.Unmarshal(r.Payload, &body); err != nil {
			return nil, err
		}
		return &TranslatedEvent{Event: body}, nil
	}))
	start(t, app)

	topic.produce(t, `{"jobId":"j4","status":"done"}`, nil)
	waitForAcks(t, topic, 1)
	mu.Lock()
	defer mu.Unlock()
	is(t, len(payloads), 2)
	is(t, payloads[1], `{"jobId":"j4","status":"done"}`)
	is(t, strings.Join(handlers.jobs(), ","), "j4")
}

// namedTopic is a partner topic whose provider knows its source's name.
type namedTopic struct {
	*partnerTopic
	name string
}

func (n namedTopic) Name() string { return n.name }

func TestAProviderOfAnotherNameIsRefused(t *testing.T) {
	topic := newPartnerTopic(t)
	tr := &printerTranslator{}
	_, err := New(ServiceName("orders-service"), HubAddress("127.0.0.1:1"), WithStore(NewMemoryMessageStore()),
		ExternalSource("printer", namedTopic{topic, "printing"}, tr.translate))
	if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "'printer'") || !strings.Contains(err.Error(), "'printing'") {
		t.Fatalf("got %v, want an ErrInvalid naming both names", err)
	}
	app := newApp(t, HubAddress("127.0.0.1:1"), WithStore(NewMemoryMessageStore()),
		ExternalSource("printer", namedTopic{topic, "printer"}, tr.translate))
	_ = app
}

func TestATranslatorsDedupeKeyWins(t *testing.T) {
	topic := newPartnerTopic(t)
	tr := &printerTranslator{}
	app, store, handlers := sourceApp(t, topic, tr)
	start(t, app)

	topic.produce(t, `{"jobId":"j3","status":"done","eventId":"evt-1"}`, nil)
	topic.produce(t, `{"jobId":"j3","status":"done","eventId":"evt-1"}`, nil)
	topic.produce(t, `{"jobId":"j3","status":"again","eventId":"evt-2"}`, nil)
	waitForAcks(t, topic, 3)

	is(t, strings.Join(handlers.jobs(), ","), "j3,j3") // evt-1 once, evt-2 once
	is(t, hooksOf(t, store, "j3"), 2)
	is(t, markerExists(t, store, "processor:default:printer:evt-1"), true)
	is(t, markerExists(t, store, "saga:wh.Job:printer:evt-2"), true)
	is(t, markerExists(t, store, "processor:default:printer:0:0"), false)
}

func TestANilTranslationIsAcknowledgedWithoutAMarker(t *testing.T) {
	topic := newPartnerTopic(t)
	tr := &printerTranslator{}
	app, store, handlers := sourceApp(t, topic, tr)
	start(t, app)

	topic.produce(t, `{"jobId":"skipped","status":"ignore"}`, nil)
	topic.produce(t, `{"jobId":"j4","status":"done"}`, nil)
	waitForAcks(t, topic, 2)

	is(t, tr.calls.Load(), int64(2))
	is(t, strings.Join(handlers.jobs(), ","), "j4")
	is(t, hooksOf(t, store, "skipped"), -1)
	is(t, markerExists(t, store, "processor:default:printer:0:0"), false)
	is(t, strings.Join(topic.acks(), ","), "0@0,0@1")
}

func TestAPoisonRecordIsSkippedAfterItsAttempts(t *testing.T) {
	t.Run("a translator that fails", func(t *testing.T) {
		topic := newPartnerTopic(t)
		tr := &printerTranslator{}
		app, store, handlers := sourceApp(t, topic, tr)
		start(t, app)

		topic.produce(t, `{"jobId":"bad","status":"boom"}`, nil)
		topic.produce(t, `{"jobId":"j5","status":"done"}`, nil)
		waitForAcks(t, topic, 2)

		is(t, tr.calls.Load(), int64(4)) // three attempts for the bad record, one for the next
		is(t, strings.Join(handlers.jobs(), ","), "j5")
		is(t, hooksOf(t, store, "bad"), -1)
		is(t, strings.Join(topic.acks(), ","), "0@0,0@1")
		letters, err := store.DeadLetters().Count(context.Background(), "")
		is(t, err, nil)
		is(t, letters, int64(0))
	})
	t.Run("a translator that panics", func(t *testing.T) {
		topic := newPartnerTopic(t)
		tr := &printerTranslator{}
		app, _, handlers := sourceApp(t, topic, tr)
		start(t, app)

		topic.produce(t, `{"jobId":"bad","status":"panic"}`, nil)
		topic.produce(t, `{"jobId":"j5","status":"done"}`, nil)
		waitForAcks(t, topic, 2)

		is(t, tr.calls.Load(), int64(4))
		is(t, strings.Join(handlers.jobs(), ","), "j5")
		is(t, len(app.StoppedSources()), 0)
	})
	t.Run("a handler that fails", func(t *testing.T) {
		topic := newPartnerTopic(t)
		tr := &printerTranslator{}
		app, store, handlers := sourceApp(t, topic, tr)
		handlers.failuresLeft.Store(3) // every attempt of the first record
		start(t, app)

		topic.produce(t, `{"jobId":"bad","status":"done"}`, nil)
		topic.produce(t, `{"jobId":"j5","status":"done"}`, nil)
		waitForAcks(t, topic, 2)

		is(t, tr.calls.Load(), int64(4))
		is(t, strings.Join(handlers.jobs(), ","), "j5")
		is(t, markerExists(t, store, "processor:default:printer:0:0"), false)
		// The sagas ran on the first attempt; their marker kept the later attempts from applying it again.
		is(t, hooksOf(t, store, "bad"), 1)
		letters, err := store.DeadLetters().Count(context.Background(), "")
		is(t, err, nil)
		is(t, letters, int64(0))
		failures, err := store.Sagas().Failures.List(context.Background(), "")
		is(t, err, nil)
		is(t, len(failures), 0)
	})
}

func TestAnInvalidMessageIsSkippedAtOnce(t *testing.T) {
	topic := newPartnerTopic(t)
	tr := &printerTranslator{}
	app, _, handlers := sourceApp(t, topic, tr)
	start(t, app)

	topic.produce(t, `{"jobId":"bad","status":"invalid"}`, nil)
	topic.produce(t, `not json`, nil)
	topic.produce(t, `{"jobId":"j6","status":"done"}`, nil)
	waitForAcks(t, topic, 3)

	is(t, tr.calls.Load(), int64(3)) // one attempt each
	is(t, strings.Join(handlers.jobs(), ","), "j6")
}

func TestATranslationWithoutAnEventIsSkippedAtOnce(t *testing.T) {
	topic := newPartnerTopic(t)
	calls := atomic.Int64{}
	app, _, _ := ingressApp(t, ExternalSource("printer", topic, func(ExternalRecord) (*TranslatedEvent, error) {
		calls.Add(1)
		return &TranslatedEvent{DedupeKey: "k-1"}, nil
	}))
	start(t, app)

	topic.produce(t, `{}`, nil)
	waitForAcks(t, topic, 1)
	is(t, calls.Load(), int64(1))
}

func TestAReservedSourceNameIsRefused(t *testing.T) {
	topic := newPartnerTopic(t)
	tr := &printerTranslator{}
	base := []Option{ServiceName("orders-service"), HubAddress("127.0.0.1:1"), WithStore(NewMemoryMessageStore())}
	refused := func(why string, opts ...Option) error {
		t.Helper()
		app, err := New(append(slices.Clone(base), opts...)...)
		if err == nil {
			_ = app.Shutdown(context.Background())
			t.Fatalf("%s: New accepted it", why)
		}
		return err
	}
	for _, name := range []string{"processor", "saga", "ingress", "failed", "failed:partner"} {
		err := refused(name, ExternalSource(name, topic, tr.translate))
		if !strings.Contains(err.Error(), "external source '"+name+"'") || !strings.Contains(err.Error(), "reserved") {
			t.Fatalf("%s: %v", name, err)
		}
	}
	for why, opt := range map[string]Option{
		"a blank name":       ExternalSource("  ", topic, tr.translate),
		"no provider":        ExternalSource("printer", nil, tr.translate),
		"no translator":      ExternalSource("printer", topic, nil),
		"a name with spaces": ExternalSource(" printer", topic, tr.translate),
	} {
		if err := refused(why, opt); !strings.Contains(err.Error(), "external source") {
			t.Fatalf("%s: the refusal does not name the external source: %v", why, err)
		}
	}
	err := refused("a name twice", ExternalSource("printer", topic, tr.translate), ExternalSource("printer", topic, tr.translate))
	if !strings.Contains(err.Error(), "twice") {
		t.Fatal(err)
	}
	// Without a message store there is nowhere to keep the markers.
	_, err = New(ServiceName("orders-service"), HubAddress("127.0.0.1:1"), ExternalSource("printer", topic, tr.translate))
	if err == nil || !strings.Contains(err.Error(), "message store") {
		t.Fatalf("got %v, want a refusal naming the message store", err)
	}
}

func TestSourcesStopWithTheApp(t *testing.T) {
	topic := newPartnerTopic(t)
	tr := &printerTranslator{}
	app, _, handlers := sourceApp(t, topic, tr)
	start(t, app)

	topic.produce(t, `{"jobId":"j7","status":"done"}`, nil)
	waitForAcks(t, topic, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	is(t, app.Shutdown(ctx), nil)
	is(t, topic.closes.Load(), topic.subscribes.Load()) // every subscription left

	topic.produce(t, `{"jobId":"late","status":"done"}`, nil)
	time.Sleep(50 * time.Millisecond)
	is(t, tr.calls.Load(), int64(1))
	is(t, strings.Join(handlers.jobs(), ","), "j7")
}

// A service whose only events come from partner sources needs no event store of its own.
func TestASourceNeedsNoEventStore(t *testing.T) {
	topic := newPartnerTopic(t)
	tr := &printerTranslator{}
	app := newApp(t, HubAddress("127.0.0.1:1"), WithStore(NewMemoryMessageStore()), withEventSettings(consumerSettings()),
		ExternalSource("printer", topic, tr.translate))
	start(t, app)

	topic.produce(t, `{"jobId":"j8","status":"done"}`, nil)
	waitForAcks(t, topic, 1) // nobody handles it: dispatched to no one and acknowledged
	is(t, tr.calls.Load(), int64(1))
}

func TestAFailedSubscriptionIsSubscribedAgain(t *testing.T) {
	topic := newPartnerTopic(t)
	topic.failSubscribe.Store(2)
	topic.failNext.Store(1)
	tr := &printerTranslator{}
	app, _, handlers := sourceApp(t, topic, tr)
	start(t, app)

	topic.produce(t, `{"jobId":"j9","status":"done"}`, nil)
	waitForAcks(t, topic, 1)
	is(t, strings.Join(handlers.jobs(), ","), "j9")
	if topic.subscribes.Load() < 4 { // two refused, one whose read failed, one that delivered
		t.Fatalf("subscribed %d times, want 4", topic.subscribes.Load())
	}
	is(t, topic.closes.Load()+2, topic.subscribes.Load()-1) // each subscription that read failed was closed
	is(t, len(app.StoppedSources()), 0)
}

func TestAReaderEndedByAPanicStaysStopped(t *testing.T) {
	topic := newPartnerTopic(t)
	topic.panicOnNext.Store(true)
	tr := &printerTranslator{}
	app, _, _ := sourceApp(t, topic, tr)
	start(t, app)

	waitUntil(t, "the source stopped", func() bool { return len(app.StoppedSources()) == 1 })
	is(t, app.StoppedSources()[0], "printer")
	is(t, topic.closes.Load(), int64(1)) // the subscription it held was left
	topic.panicOnNext.Store(false)
	topic.produce(t, `{"jobId":"j10","status":"done"}`, nil)
	time.Sleep(50 * time.Millisecond)
	is(t, tr.calls.Load(), int64(0)) // no automatic restart
	is(t, topic.subscribes.Load(), int64(1))
}

// A partner's record headers are untrusted: whatever names a user or carries a token, in any letter
// case, reaches nothing a handler sends or publishes.
func TestAnExternalRecordCannotActForAUserOrForwardAToken(t *testing.T) {
	topic := newPartnerTopic(t)
	tr := &printerTranslator{}
	app, store, _ := sourceApp(t, topic, tr)
	commandInfo := make(chan MessageInfo, 1)
	commandCaller := make(chan bool, 1)
	if err := CommandHandler(app, func(ctx context.Context, c ShipOrder) (Receipt, error) {
		info, _ := MessageFrom(ctx)
		_, caller := CallerFrom(ctx)
		commandInfo <- info
		commandCaller <- caller
		return Receipt{OrderID: c.OrderID}, nil
	}); err != nil {
		t.Fatal(err)
	}
	outgoing := make(chan map[string]string, 1)
	if err := EventHandler(app, func(ctx context.Context, e whHook) error {
		outgoing <- outgoingHeaders(ctx, nil, true) // what a request through a hub would carry
		if _, err := Send[Receipt](ctx, app.Commands(), ShipOrder{OrderID: e.JobID}); err != nil {
			return err
		}
		return Publish(ctx, app.Events(), OrderShipped{OrderID: e.JobID})
	}, ProcessingGroup("shipping")); err != nil {
		t.Fatal(err)
	}
	start(t, app)

	topic.produce(t, `{"jobId":"j11","status":"done"}`, map[string]string{
		"authorization": "Bearer partner-a", "Authorization": "Bearer partner-b", "AUTHORIZATION": "Bearer partner-c",
		"userId": "partner-user", "UserId": "partner-user-2", "userid": "partner-user-3", "USERID": "partner-user-4",
	})
	waitForAcks(t, topic, 1)

	for name := range <-outgoing {
		if strings.EqualFold(name, "authorization") || strings.EqualFold(name, "userid") {
			t.Fatalf("a request sent from the handler carries %q", name)
		}
	}
	info := <-commandInfo
	for name := range info.Headers {
		if strings.EqualFold(name, "authorization") || strings.EqualFold(name, "userid") {
			t.Fatalf("the command handler sees %q", name)
		}
	}
	is(t, <-commandCaller, false)
	entries, err := store.Outbox().Claim(context.Background(), "test", time.Minute, 10)
	is(t, err, nil)
	is(t, len(entries), 1)
	for name, value := range entries[0].Headers {
		if strings.EqualFold(name, "authorization") {
			t.Fatalf("the published event carries %q", name)
		}
		if strings.EqualFold(name, "userid") && value != "" {
			t.Fatalf("the published event acts for %q", value)
		}
	}
}
