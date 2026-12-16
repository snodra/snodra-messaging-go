package snodra

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/snodra/snodra-messaging-go/internal/fakehub"
	"github.com/snodra/snodra-messaging-go/internal/hubpb"
)

type ctPlace struct {
	OrderID string `json:"orderId"`
}

func (ctPlace) MessageType() string    { return "ct.Place" }
func (ctPlace) MessageVersion() uint32 { return 2 }

type ctPlaced struct {
	OrderID string `json:"orderId"`
}

func (ctPlaced) MessageType() string    { return "ct.Placed" }
func (ctPlaced) MessageVersion() uint32 { return 3 }

type ctGet struct {
	OrderID string `json:"orderId"`
}

func (ctGet) MessageType() string { return "ct.Get" }

type ctView struct {
	Total int `json:"total"`
}

type ctList struct{}

func (ctList) MessageType() string { return "ct.List" }

type ctItem struct {
	N int `json:"n"`
}

type ctPrices struct{}

func (ctPrices) MessageType() string { return "ct.Prices" }

type ctWatch struct {
	Topic string `json:"topic"`
}

func (ctWatch) MessageType() string { return "ct.Watch" }

type ctInitial struct {
	Value int `json:"value"`
}

func (ctInitial) MessageType() string    { return "ct.Initial" }
func (ctInitial) MessageVersion() uint32 { return 6 }

type ctUpdate struct {
	Delta int `json:"delta"`
}

type ctWatchAll struct{}

func (ctWatchAll) MessageType() string { return "ct.WatchAll" }

type ctOverridden struct{}

func (ctOverridden) MessageType() string { return "ct.Overridden" }
func (ctOverridden) JSONSchema() []byte {
	return []byte(`{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"ct.Overridden","type":"object"}`)
}

type ctResponseOverridden struct{}

func (ctResponseOverridden) MessageType() string { return "ct.ResponseOverridden" }
func (ctResponseOverridden) ResponseJSONSchema() []byte {
	return []byte(`{"type":"object"}`)
}

type ctPaid struct {
	OrderID string `json:"orderId"`
}

func (ctPaid) MessageType() string    { return "ct.Paid" }
func (ctPaid) MessageVersion() uint32 { return 2 }

type ctShipped struct {
	OrderID string `json:"orderId"`
}

func (ctShipped) MessageType() string { return "ct.Shipped" }

type ctSagaStarted struct {
	OrderID string `json:"orderId"`
}

func (ctSagaStarted) MessageType() string    { return "ct.SagaStarted" }
func (ctSagaStarted) MessageVersion() uint32 { return 7 }

type ctTickOne struct {
	N int `json:"n"`
}

func (ctTickOne) MessageType() string { return "ct.Tick" }

type ctTickTwo struct {
	N int `json:"n"`
}

func (ctTickTwo) MessageType() string    { return "ct.Tick" }
func (ctTickTwo) MessageVersion() uint32 { return 2 }

type ctTickWide struct {
	N    int    `json:"n"`
	Note string `json:"note"`
}

func (ctTickWide) MessageType() string { return "ct.Tick" }

type ctTickSame struct {
	N int `json:"n"`
}

func (ctTickSame) MessageType() string { return "ct.Tick" }

type ctHuge struct{}

func (ctHuge) MessageType() string { return "ct.Huge" }
func (ctHuge) JSONSchema() []byte {
	return []byte(`{"title":"` + strings.Repeat("x", 65*1024) + `"}`)
}

type ctVersionZero struct{}

func (ctVersionZero) MessageType() string    { return "ct.VersionZero" }
func (ctVersionZero) MessageVersion() uint32 { return 0 }

type ctUnsupported struct {
	Keys map[int]string `json:"keys"`
}

func (ctUnsupported) MessageType() string { return "ct.Unsupported" }

func ctPlaceHandler(context.Context, ctPlace) (ctPlaced, error) { return ctPlaced{}, nil }
func ctGetHandler(context.Context, ctGet) (ctView, error)       { return ctView{}, nil }
func ctListHandler(context.Context, ctList, *StreamWriter[ctItem]) error {
	return nil
}
func ctPricesHandler(context.Context, ctPrices) (Empty, error)   { return Empty{}, nil }
func ctWatchHandler(context.Context, ctWatch) (ctInitial, error) { return ctInitial{}, nil }
func ctWatchAllHandler(context.Context, ctWatchAll) (ctInitial, error) {
	return ctInitial{}, nil
}
func ctOverriddenHandler(context.Context, ctOverridden) (Empty, error) { return Empty{}, nil }
func ctResponseOverriddenHandler(context.Context, ctResponseOverridden) ([]string, error) {
	return nil, nil
}
func ctPaidDefault(context.Context, ctPaid) error     { return nil }
func ctPaidAudit(context.Context, ctPaid) error       { return nil }
func ctShippedAudit(context.Context, ctShipped) error { return nil }
func ctTickOneHandler(context.Context, ctTickOne) error {
	return nil
}
func ctTickTwoHandler(context.Context, ctTickTwo) error   { return nil }
func ctTickWideHandler(context.Context, ctTickWide) error { return nil }
func ctTickSameHandler(context.Context, ctTickSame) error { return nil }

// ctApp is an app with the two stores events and sagas need, on hub.
func ctApp(t *testing.T, hub *fakehub.Hub, opts ...Option) *App {
	t.Helper()
	all := append([]Option{HubAddress(hub.Addr()), WithStore(NewMemoryMessageStore()), WithEventStore(NewMemoryEventStore()),
		withEventSettings(consumerSettings()), OutboxEnabled(false)}, opts...)
	return newApp(t, all...)
}

func ctHandlers(t *testing.T, app *App) {
	t.Helper()
	is(t, CommandHandler(app, ctPlaceHandler), nil)
	is(t, QueryHandler(app, ctGetHandler), nil)
	is(t, StreamingQueryHandler(app, ctListHandler), nil)
	is(t, QueryHandler(app, ctPricesHandler, Shared()), nil)
	_, err := SubscriptionQueryHandler[ctWatch, ctInitial, ctUpdate](app, ctWatchHandler)
	is(t, err, nil)
	_, err = SubscriptionQueryHandler[ctWatchAll, ctInitial, ctUpdate](app, ctWatchAllHandler, Shared())
	is(t, err, nil)
	is(t, CommandHandler(app, ctOverriddenHandler), nil)
	is(t, QueryHandler(app, ctResponseOverriddenHandler), nil)
}

func contractOf(t *testing.T, r *hubpb.Register, typ string) *hubpb.MessageContract {
	t.Helper()
	var found *hubpb.MessageContract
	for _, c := range r.GetContracts() {
		if c.GetType() == typ {
			if found != nil {
				t.Fatalf("two contracts for %s", typ)
			}
			found = c
		}
	}
	if found == nil {
		t.Fatalf("no contract for %s in %v", typ, r.GetContracts())
	}
	return found
}

func eventTypesOf(r *hubpb.Register) []string {
	var out []string
	for _, e := range r.GetEventContracts() {
		out = append(out, e.GetType())
	}
	return out
}

func tree(t *testing.T, schema []byte) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(schema, &out); err != nil {
		t.Fatalf("%s: %v", schema, err)
	}
	return out
}

func TestRegisterCarriesOneContractPerHandledTypeWithMatchingFlags(t *testing.T) {
	hub := fakehub.Start(t)
	app := ctApp(t, hub)
	ctHandlers(t, app)
	is(t, app.Start(context.Background()), nil)
	r := hub.Next(t).RecvRegister(t)

	handled := slices.Concat(r.GetCommandTypes(), r.GetQueryTypes(), r.GetSharedQueryTypes())
	is(t, len(r.GetContracts()), len(handled))
	for _, typ := range handled {
		contractOf(t, r, typ)
	}
	sortedTypes := make([]string, 0, len(r.GetContracts()))
	for _, c := range r.GetContracts() {
		sortedTypes = append(sortedTypes, c.GetType())
	}
	is(t, slices.IsSorted(sortedTypes), true)

	place := contractOf(t, r, "ct.Place")
	is(t, place.GetKind(), hubpb.ContractKind_CONTRACT_KIND_COMMAND)
	is(t, place.GetShared() || place.GetSubscription(), false)
	is(t, place.GetPayloadVersion(), uint32(2))
	is(t, place.GetResponseVersion(), uint32(3)) // the reply type's own version
	want, err := payloadDocument[ctPlace]()
	is(t, err, nil)
	is(t, string(place.GetPayloadSchema()), string(want.schema))
	reply, err := responseDocument[ctPlace, ctPlaced]()
	is(t, err, nil)
	is(t, string(place.GetResponseSchema()), string(reply.schema))
	is(t, place.GetSchemaOverride(), false)

	get := contractOf(t, r, "ct.Get")
	is(t, get.GetKind(), hubpb.ContractKind_CONTRACT_KIND_QUERY)
	is(t, get.GetPayloadVersion(), uint32(1))
	is(t, get.GetResponseVersion(), uint32(1)) // a reply with no message type is version 1
	is(t, tree(t, get.GetResponseSchema())["title"], any("ct.Get.Response"))

	list := contractOf(t, r, "ct.List")
	is(t, list.GetKind(), hubpb.ContractKind_CONTRACT_KIND_QUERY)
	is(t, list.GetSubscription(), false)
	is(t, tree(t, list.GetResponseSchema())["title"], any("ct.List.Response"))
}

func TestASharedQueryAndASubscriptionQueryCarryTheirFlags(t *testing.T) {
	hub := fakehub.Start(t)
	app := ctApp(t, hub)
	ctHandlers(t, app)
	is(t, app.Start(context.Background()), nil)
	r := hub.Next(t).RecvRegister(t)

	prices := contractOf(t, r, "ct.Prices")
	is(t, prices.GetShared(), true)
	is(t, prices.GetSubscription(), false)
	is(t, prices.GetKind(), hubpb.ContractKind_CONTRACT_KIND_QUERY)
	is(t, strings.Join(r.GetSharedQueryTypes(), ","), "ct.Prices,ct.WatchAll")

	watch := contractOf(t, r, "ct.Watch")
	is(t, watch.GetSubscription(), true)
	is(t, watch.GetShared(), false)
	is(t, watch.GetKind(), hubpb.ContractKind_CONTRACT_KIND_QUERY)
	is(t, watch.GetResponseVersion(), uint32(6)) // the version of the initial type
	response := tree(t, watch.GetResponseSchema())
	is(t, response["title"], any("ct.Watch.Response"))
	defs, _ := response["$defs"].(map[string]any)
	is(t, len(defs), 2)
	_, hasInitial := defs["initial"]
	_, hasUpdate := defs["update"]
	is(t, hasInitial && hasUpdate, true)

	both := contractOf(t, r, "ct.WatchAll")
	is(t, both.GetShared() && both.GetSubscription(), true)
	is(t, strings.Join(r.GetSubscriptionQueryTypes(), ","), "ct.Watch,ct.WatchAll")
}

func TestTheOverrideFlagIsEitherDocumentsOverride(t *testing.T) {
	hub := fakehub.Start(t)
	app := ctApp(t, hub)
	ctHandlers(t, app)
	is(t, app.Start(context.Background()), nil)
	r := hub.Next(t).RecvRegister(t)
	is(t, contractOf(t, r, "ct.Overridden").GetSchemaOverride(), true)         // the payload's
	is(t, contractOf(t, r, "ct.ResponseOverridden").GetSchemaOverride(), true) // the response's
	is(t, contractOf(t, r, "ct.Place").GetSchemaOverride(), false)
	is(t, string(contractOf(t, r, "ct.Overridden").GetPayloadSchema()), string(ctOverridden{}.JSONSchema())) // as written
}

func TestAnIdempotentCommandDeclaresItsContract(t *testing.T) {
	hub := fakehub.Start(t)
	app := ctApp(t, hub)
	is(t, IdempotentCommandHandler(app, ctPlaceHandler), nil)
	is(t, app.Start(context.Background()), nil)
	c := contractOf(t, hub.Next(t).RecvRegister(t), "ct.Place")
	is(t, c.GetKind(), hubpb.ContractKind_CONTRACT_KIND_COMMAND)
	is(t, c.GetPayloadVersion(), uint32(2))
}

func ctSaga(t *testing.T, app *App) {
	t.Helper()
	is(t, HandleSaga[sagaState](app, "ct-saga", func(d *SagaDefinition[sagaState]) {
		d.StartOn(StartedOn(Associate("orderId", func(e ctSagaStarted) string { return e.OrderID }),
			func(context.Context, *SagaContext, *sagaState, ctSagaStarted) error { return nil }))
		d.On(HandledOn(Associate("orderId", func(e ctPaid) string { return e.OrderID }),
			func(context.Context, *SagaContext, *sagaState, ctPaid) error { return nil }))
		d.OnCommandFailed(CommandFailed(func(context.Context, *SagaContext, *sagaState, SagaCommandFailed) error { return nil }))
	}), nil)
}

func TestConsumedEventsAndSagaEventsCarryEventContracts(t *testing.T) {
	hub := fakehub.Start(t)
	app := ctApp(t, hub)
	is(t, EventHandler(app, ctPaidDefault), nil)
	is(t, EventHandler(app, ctPaidAudit, ProcessingGroup("audit")), nil)
	is(t, EventHandler(app, ctShippedAudit, ProcessingGroup("audit")), nil)
	ctSaga(t, app)
	is(t, app.Start(context.Background()), nil)
	r := hub.Next(t).RecvRegister(t)

	// Once per type across the processors and the sagas, sorted.
	// The saga failure notice is local to the instance: never declared.
	is(t, strings.Join(eventTypesOf(r), ","), "ct.Paid,ct.SagaStarted,ct.Shipped")
	versions := map[string]uint32{}
	for _, e := range r.GetEventContracts() {
		versions[e.GetType()] = e.GetPayloadVersion()
	}
	is(t, versions["ct.Paid"], uint32(2))
	is(t, versions["ct.SagaStarted"], uint32(7))
	is(t, versions["ct.Shipped"], uint32(1))
	paid, err := payloadDocument[ctPaid]()
	is(t, err, nil)
	for _, e := range r.GetEventContracts() {
		if e.GetType() == "ct.Paid" {
			is(t, string(e.GetPayloadSchema()), string(paid.schema))
			is(t, e.GetSchemaOverride(), false)
		}
	}
	is(t, len(r.GetCommandTypes())+len(r.GetContracts()), 0) // a service that consumes only handles no command or query
}

func TestAProcessorHandlerOfTheSagaFailureNoticeDeclaresNothing(t *testing.T) {
	hub := fakehub.Start(t)
	app := ctApp(t, hub)
	is(t, CommandHandler(app, ctPlaceHandler), nil)
	is(t, EventHandler(app, func(context.Context, SagaCommandFailed) error { return nil }), nil)
	is(t, EventHandler(app, ctShippedAudit, ProcessingGroup("audit")), nil)
	is(t, app.Start(context.Background()), nil)
	r := hub.Next(t).RecvRegister(t)
	is(t, strings.Join(eventTypesOf(r), ","), "ct.Shipped")
}

func TestAServiceThatOnlyPublishesDeclaresNoEventContract(t *testing.T) {
	hub := fakehub.Start(t)
	app := ctApp(t, hub)
	is(t, CommandHandler(app, ctPlaceHandler), nil)
	is(t, app.Start(context.Background()), nil)
	r := hub.Next(t).RecvRegister(t)
	is(t, len(r.GetEventContracts()), 0)
	is(t, len(r.GetContracts()), 1)
}

func TestTwoHandlersOfOneEventTypeThatAgreeDeclareItOnce(t *testing.T) {
	hub := fakehub.Start(t)
	app := ctApp(t, hub)
	is(t, EventHandler(app, ctTickOneHandler), nil)
	is(t, EventHandler(app, ctTickSameHandler, ProcessingGroup("audit")), nil)
	is(t, app.Start(context.Background()), nil)
	r := hub.Next(t).RecvRegister(t)
	is(t, strings.Join(eventTypesOf(r), ","), "ct.Tick")
}

func TestTwoHandlersOfOneEventTypeWithDifferentVersionsFailStart(t *testing.T) {
	hub := fakehub.Start(t)
	app := ctApp(t, hub)
	is(t, EventHandler(app, ctTickOneHandler), nil)
	is(t, EventHandler(app, ctTickTwoHandler, ProcessingGroup("audit")), nil)
	err := app.Start(context.Background())
	if err == nil {
		t.Fatal("Start accepted two versions of one event type")
	}
	for _, want := range []string{"'ct.Tick'", "ctTickOneHandler", "ctTickTwoHandler", "different versions"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("the error %q misses %q", err, want)
		}
	}
	hub.NoStreamWithin(t, 200*ms) // before any connection
}

func TestTwoHandlersOfOneEventTypeWithDifferentSchemasFailStart(t *testing.T) {
	hub := fakehub.Start(t)
	app := ctApp(t, hub)
	is(t, EventHandler(app, ctTickOneHandler), nil)
	is(t, EventHandler(app, ctTickWideHandler, ProcessingGroup("audit")), nil)
	err := app.Start(context.Background())
	if err == nil || !strings.Contains(err.Error(), "'ct.Tick'") || !strings.Contains(err.Error(), "different schemas") {
		t.Fatalf("Start: %v", err)
	}
	hub.NoStreamWithin(t, 200*ms)
}

func TestAnEventHandlerAndASagaOfOneEventTypeMustAgreeToo(t *testing.T) {
	hub := fakehub.Start(t)
	app := ctApp(t, hub)
	is(t, EventHandler(app, func(context.Context, ctTickTwo) error { return nil }), nil)
	is(t, HandleSaga[sagaState](app, "ct-saga", func(d *SagaDefinition[sagaState]) {
		d.StartOn(StartedOn(Associate("n", func(e ctTickOne) string { return "x" }),
			func(context.Context, *SagaContext, *sagaState, ctTickOne) error { return nil }))
	}), nil)
	err := app.Start(context.Background())
	if err == nil || !strings.Contains(err.Error(), "different versions") || !strings.Contains(err.Error(), `saga "ct-saga"`) {
		t.Fatalf("Start: %v", err)
	}
}

func TestAContractThatCannotBeBuiltFailsTheRegistrationAndStartBeforeConnecting(t *testing.T) {
	hub := fakehub.Start(t)
	app := ctApp(t, hub)
	bad := map[string]error{
		"ct.Huge": CommandHandler(app, func(context.Context, ctHuge) (Empty, error) { return Empty{}, nil }),
		"ct.VersionZero": CommandHandler(app, func(context.Context, ctVersionZero) (Empty, error) {
			return Empty{}, nil
		}),
		"ct.Unsupported": QueryHandler(app, func(context.Context, ctUnsupported) (Empty, error) { return Empty{}, nil }),
	}
	for typ, err := range bad {
		if err == nil || !strings.Contains(err.Error(), typ) {
			t.Fatalf("the registration of %s: %v", typ, err)
		}
	}
	err := app.Start(context.Background())
	if err == nil {
		t.Fatal("Start ignored the contracts that cannot be built")
	}
	for typ := range bad {
		if !strings.Contains(err.Error(), typ) {
			t.Fatalf("Start's error misses %s: %v", typ, err)
		}
	}
	hub.NoStreamWithin(t, 200*ms) // a local error, not a hub refusal after connecting
}

func TestAnEventTypeThatCannotBeBuiltFailsStart(t *testing.T) {
	hub := fakehub.Start(t)
	app := ctApp(t, hub)
	err := EventHandler(app, func(context.Context, ctUnsupported) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "ct.Unsupported") {
		t.Fatalf("the registration: %v", err)
	}
	is(t, app.Start(context.Background()) != nil, true)
	hub.NoStreamWithin(t, 200*ms)
}

// Every Register with types carries the full contracts, a reconnect's too.
func TestEveryRegisterWithTypesCarriesTheContracts(t *testing.T) {
	hub := fakehub.Start(t)
	app := ctApp(t, hub)
	ctHandlers(t, app)
	is(t, EventHandler(app, ctPaidDefault), nil)
	is(t, app.Start(context.Background()), nil)
	s, first := registered(t, hub, "hub-1")
	is(t, len(first.GetContracts()), 8)
	is(t, len(first.GetEventContracts()), 1)
	is(t, len(hub.Contracts()), 8)
	is(t, len(hub.EventContracts()), 1)

	// A reconnect registers them again.
	s.Close(codes.Unavailable, "restart")
	again := hub.Next(t).RecvRegister(t)
	is(t, len(again.GetContracts()), 8)
	is(t, len(again.GetEventContracts()), 1)
}

func TestTheEmptyRegisterOfAShutdownCarriesNoContracts(t *testing.T) {
	hub := fakehub.Start(t)
	app := ctApp(t, hub)
	ctHandlers(t, app)
	is(t, EventHandler(app, ctPaidDefault), nil)
	is(t, app.Start(context.Background()), nil)
	s, first := registered(t, hub, "hub-1")
	is(t, len(first.GetContracts()), 8)
	is(t, app.Ready(ctxWithin(t, time.Second)), nil)
	done := make(chan error, 1)
	go func() { done <- app.Shutdown(ctxWithin(t, 5*s_)) }()
	empty := s.RecvRegister(t)
	is(t, len(empty.GetCommandTypes())+len(empty.GetQueryTypes())+len(empty.GetSharedQueryTypes()), 0)
	is(t, len(empty.GetContracts()), 0)
	is(t, len(empty.GetEventContracts()), 0)
	is(t, len(hub.Contracts())+len(hub.EventContracts()), 0) // the hub holds none of them
	s.Ack(t, fakehub.Ack("hub-1"))
	s.HalfClosed(t, 2*s_)
	s.Close(codes.OK, "")
	is(t, <-done, nil)
}

func TestADrainingRegisterCarriesNoContractsAndTheRevivedOneCarriesThemAgain(t *testing.T) {
	a := fakehub.Start(t)
	failing := func(context.Context, string, string) ([]string, error) { return nil, context.DeadlineExceeded }
	app := ctApp(t, a, HubAddress("dns:///hubs.example:7000"), withResolver(failing), MaxConcurrentHandlers(1))
	is(t, CommandHandler(app, ctPlaceHandler), nil)
	is(t, EventHandler(app, ctPaidDefault), nil)
	is(t, app.Start(context.Background()), nil)
	app.pool.apply([]string{a.Addr()})
	sa, first := registered(t, a, "hub-a")
	hubIDsAre(t, app, "hub-a")
	is(t, len(first.GetContracts()), 1)
	is(t, len(first.GetEventContracts()), 1)

	held := async(func() (Empty, error) { return Send[Empty](ctxWithin(t, 5*s_), app.Commands(), PlaceOrder{}) })
	r := sa.RecvRequest(t) // in flight: the drain waits for it
	app.pool.apply([]string{"127.0.0.1:1"})
	drain := sa.RecvRegister(t)
	is(t, len(drain.GetCommandTypes()), 0)
	is(t, len(drain.GetContracts()), 0)
	is(t, len(drain.GetEventContracts()), 0)
	is(t, len(a.Contracts())+len(a.EventContracts()), 0) // the hub holds none of them now

	app.pool.apply([]string{a.Addr()})
	back := sa.RecvRegister(t)
	for len(back.GetCommandTypes()) == 0 { // the empty one may be written again before the revival
		back = sa.RecvRegister(t)
	}
	is(t, len(back.GetContracts()), 1)
	is(t, len(back.GetEventContracts()), 1)
	is(t, back.GetContracts()[0].GetType(), "ct.Place")
	sa.Send(t, replyTo(r.GetId(), "{}"))
	is(t, await(t, held).err, nil)
	is(t, len(a.Contracts()), 1)
}

// FAILED_PRECONDITION is a refusal: the instance keeps running, exposes it and waits the
// backoff cap, with no reconnect storm.
func TestFailedPreconditionIsARefusalWithAtMostOneRegisterInASecond(t *testing.T) {
	hub := fakehub.Start(t)
	first := ctApp(t, hub)
	is(t, CommandHandler(first, ctPlaceHandler), nil)
	is(t, first.Start(context.Background()), nil)
	registered(t, hub, "hub-1")
	is(t, first.Ready(ctxWithin(t, time.Second)), nil)

	// Another instance declares ct.Place with another schema at the same versions.
	second := ctApp(t, hub, InstanceID("i-2"), ReconnectBackoff(500*ms, 1250*ms))
	is(t, CommandHandler(second, func(context.Context, ctPlaceWider) (ctPlaced, error) { return ctPlaced{}, nil }), nil)
	is(t, second.Start(context.Background()), nil)
	s := hub.Next(t)
	r := s.RecvRegister(t)
	is(t, contractOf(t, r, "ct.Place").GetPayloadVersion(), uint32(2))
	s.Ended(t, 2*s_) // refused
	hub.NoStreamWithin(t, 900*ms)
	rej, ok := second.Rejection()
	is(t, ok, true)
	is(t, rej.Code, "FAILED_PRECONDITION")
	if !strings.Contains(rej.Message, "ct.Place (payload 2, response 3)") || !strings.Contains(rej.Message, "a changed schema needs a new version") {
		t.Fatalf("the hub's message: %q", rej.Message)
	}
	_, ok = first.Rejection()
	is(t, ok, false)
}

// ctPlaceWider is ct.Place at the same version with another schema.
type ctPlaceWider struct {
	OrderID string `json:"orderId"`
	Note    string `json:"note"`
}

func (ctPlaceWider) MessageType() string    { return "ct.Place" }
func (ctPlaceWider) MessageVersion() uint32 { return 2 }

func TestACodeOfFailedPreconditionIsARefusal(t *testing.T) {
	is(t, isRefusal(codes.FailedPrecondition), true)
	is(t, isRefusal(codes.Unavailable), false)
}

// ctResponsive has ResponseJSONSchema, which only a request type may have.
type ctResponsive struct {
	N int `json:"n"`
}

func (ctResponsive) MessageType() string        { return "ct.Responsive" }
func (ctResponsive) ResponseJSONSchema() []byte { return []byte(`{"type":"object"}`) }

// ctResponsivePlain is ctResponsive without a message type.
type ctResponsivePlain struct {
	N int `json:"n"`
}

func (ctResponsivePlain) ResponseJSONSchema() []byte { return []byte(`{"type":"object"}`) }

func TestAResponseOverrideOnATypeThatIsNotARequestFailsStartNamingTheType(t *testing.T) {
	for name, register := range map[string]func(*App) error{
		"an event type": func(app *App) error {
			return EventHandler(app, func(context.Context, ctResponsive) error { return nil })
		},
		"a saga start event": func(app *App) error {
			return HandleSaga[sagaState](app, "s", func(d *SagaDefinition[sagaState]) {
				d.StartOn(StartedOn(Associate("n", func(ctResponsive) string { return "x" }),
					func(context.Context, *SagaContext, *sagaState, ctResponsive) error { return nil }))
			})
		},
		"a saga event": func(app *App) error {
			return HandleSaga[sagaState](app, "s", func(d *SagaDefinition[sagaState]) {
				d.StartOn(StartedOn(Associate("orderId", func(e ctSagaStarted) string { return e.OrderID }),
					func(context.Context, *SagaContext, *sagaState, ctSagaStarted) error { return nil }))
				d.On(HandledOn(Associate("n", func(ctResponsive) string { return "x" }),
					func(context.Context, *SagaContext, *sagaState, ctResponsive) error { return nil }))
			})
		},
		"a named reply type": func(app *App) error {
			return CommandHandler(app, func(context.Context, ctPlace) (ctResponsive, error) { return ctResponsive{}, nil })
		},
		"an unnamed reply type": func(app *App) error {
			return QueryHandler(app, func(context.Context, ctGet) (*ctResponsivePlain, error) { return nil, nil })
		},
		"a stream item type": func(app *App) error {
			return StreamingQueryHandler(app, func(context.Context, ctList, *StreamWriter[ctResponsivePlain]) error { return nil })
		},
		"a subscription initial type": func(app *App) error {
			_, err := SubscriptionQueryHandler[ctWatch, ctResponsive, ctUpdate](app, func(context.Context, ctWatch) (ctResponsive, error) {
				return ctResponsive{}, nil
			})
			return err
		},
		"a subscription update type": func(app *App) error {
			_, err := SubscriptionQueryHandler[ctWatch, ctInitial, ctResponsivePlain](app, ctWatchHandler)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			hub := fakehub.Start(t)
			app := ctApp(t, hub)
			err := register(app)
			if err == nil || !strings.Contains(err.Error(), "ResponseJSONSchema()") || !strings.Contains(err.Error(), "ctResponsive") {
				t.Fatalf("the registration: %v", err)
			}
			if err := app.Start(context.Background()); err == nil || !strings.Contains(err.Error(), "ctResponsive") {
				t.Fatalf("Start: %v", err)
			}
			hub.NoStreamWithin(t, 100*ms)
		})
	}
}

func TestAResponseOverrideOnARequestTypeIsAccepted(t *testing.T) {
	hub := fakehub.Start(t)
	app := ctApp(t, hub)
	is(t, QueryHandler(app, func(context.Context, ctResponsive) ([]string, error) { return nil, nil }), nil)
	is(t, app.Start(context.Background()), nil)
	is(t, contractOf(t, hub.Next(t).RecvRegister(t), "ct.Responsive").GetSchemaOverride(), true)
}

func TestContractsListEveryHandledTypeAndConsumedEvent(t *testing.T) {
	hub := fakehub.Start(t)
	app := ctApp(t, hub)
	is(t, CommandHandler(app, ctPlaceHandler), nil)
	is(t, QueryHandler(app, ctGetHandler), nil)
	is(t, StreamingQueryHandler(app, ctListHandler), nil)
	_, err := SubscriptionQueryHandler[ctWatch, ctInitial, ctUpdate](app, ctWatchHandler)
	is(t, err, nil)
	is(t, EventHandler(app, ctShippedAudit, ProcessingGroup("audit")), nil)
	ctSaga(t, app)

	before, err := app.Contracts() // before Start: what Start will declare
	is(t, err, nil)
	var kinds []string
	for _, m := range before.Messages {
		kinds = append(kinds, m.Type+"="+m.Kind)
	}
	is(t, strings.Join(kinds, ","), "ct.Get=query,ct.List=streaming-query,ct.Place=command,ct.Watch=subscription-query")
	place := before.Messages[2]
	is(t, place.Version, uint32(2))
	var schema, reply map[string]any
	is(t, json.Unmarshal(place.Schema, &schema), nil)
	is(t, json.Unmarshal(place.ResponseSchema, &reply), nil)
	is(t, schema["title"], any("ct.Place"))
	if _, ok := reply["properties"].(map[string]any)["orderId"]; !ok {
		t.Fatalf("the reply schema of ct.Place: %s", place.ResponseSchema)
	}
	var events []string
	for _, e := range before.Events {
		events = append(events, fmt.Sprintf("%s@%d", e.Type, e.Version))
		if len(e.Schema) == 0 {
			t.Fatalf("no schema for %s", e.Type)
		}
	}
	// A processor's event, the saga's events; the saga failure notice is not declared.
	is(t, strings.Join(events, ","), "ct.Paid@2,ct.SagaStarted@7,ct.Shipped@1")

	// After Start: the same, and what the Register carried.
	is(t, app.Start(context.Background()), nil)
	r := hub.Next(t).RecvRegister(t)
	after, err := app.Contracts()
	is(t, err, nil)
	is(t, len(after.Messages), len(r.GetContracts()))
	is(t, len(after.Events), len(r.GetEventContracts()))
	for i, m := range after.Messages {
		is(t, m.Type, r.GetContracts()[i].GetType())
		is(t, string(m.Schema), string(r.GetContracts()[i].GetPayloadSchema()))
	}
	// The caller's copy is its own.
	after.Messages[0].Schema[0] = 'X'
	again, _ := app.Contracts()
	is(t, again.Messages[0].Schema[0], byte('{'))

	// A registration that fails is the error, with what could be built.
	broken := ctApp(t, hub)
	is(t, EventHandler(broken, ctTickOneHandler), nil)
	is(t, EventHandler(broken, ctTickTwoHandler, ProcessingGroup("audit")), nil)
	_, err = broken.Contracts()
	if err == nil || !strings.Contains(err.Error(), "ct.Tick") {
		t.Fatalf("the conflicting contracts: %v", err)
	}
}
