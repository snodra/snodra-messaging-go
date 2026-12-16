package snodra

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/snodra/snodra-messaging-go/internal/fakehub"
	"github.com/snodra/snodra-messaging-go/internal/hubpb"
)

// GetStock is a query many services answer.
type GetStock struct {
	SKU string `json:"sku,omitempty"`
}

func (GetStock) MessageType() string { return "orders.GetStock" }

// Stock is an answer to GetStock.
type Stock struct {
	Count int `json:"count,omitempty"`
}

// partOf is a ReplyPart of gather id from service/instance: a payload, or e when set.
func partOf(id string, seq uint64, service, instance, payload string, e *hubpb.Error) *hubpb.ServerMessage {
	p := &hubpb.ReplyPart{RequestId: id, Seq: seq, ResponderService: service, ResponderInstance: instance, Error: e}
	if e == nil {
		p.Payload = []byte(payload)
	}
	return &hubpb.ServerMessage{Message: &hubpb.ServerMessage_Part{Part: p}}
}

// endOf is the ReplyEnd of gather id.
func endOf(id string, parts, failed, timedOut uint32) *hubpb.ServerMessage {
	return &hubpb.ServerMessage{Message: &hubpb.ServerMessage_End{End: &hubpb.ReplyEnd{
		RequestId: id, Parts: parts, Failed: failed, TimedOut: timedOut,
	}}}
}

func TestScatterGatherCollectsThePartsUntilTheEnd(t *testing.T) {
	app, _, s := sending(t, fakehub.Ack("hub-1"))
	gathered := async(func() (*Gathered[Stock], error) {
		return ScatterGather[Stock](context.Background(), app.Queries(), GetStock{SKU: "sku-1"}, RoutingKey("ignored"))
	})
	r := s.RecvRequest(t)
	is(t, r.GetMode(), hubpb.RequestMode_SCATTER_GATHER)
	is(t, r.GetKind(), hubpb.RequestKind_QUERY)
	is(t, r.GetType(), "orders.GetStock")
	is(t, r.GetMaxResults(), uint32(0))
	is(t, r.GetRoutingKey(), "") // a gather goes to every target: unkeyed
	is(t, r.GetTimeoutMs(), uint32(0))
	is(t, string(r.GetPayload()), `{"sku":"sku-1"}`)
	id := r.GetId()
	s.Send(t, partOf(id, 0, "B", "b2", `{"count":2}`, nil))
	s.Send(t, partOf(id, 1, "A", "a1", "", &hubpb.Error{RequestId: id, Code: hubpb.ErrorCode_HANDLER_ERROR,
		Message: "out of stock", Details: []byte(`{"sku":"sku-1"}`)}))
	s.Send(t, partOf(id, 2, "B", "b1", `{"count":1}`, nil))
	s.Send(t, replyTo(id, `{"count":9}`)) // a Reply is no answer to a gather: ignored
	s.Send(t, endOf(id, 3, 1, 0))
	o := await(t, gathered)
	is(t, o.err, nil)
	g := o.value
	is(t, len(g.Parts), 3) // in arrival order
	is(t, g.Parts[0].Service, "B")
	is(t, g.Parts[0].Instance, "b2")
	is(t, g.Parts[0].Err, nil)
	is(t, g.Parts[0].Value.Count, 2)
	var e *Error
	if !errors.As(g.Parts[1].Err, &e) {
		t.Fatalf("part 1: got %v, want an *Error", g.Parts[1].Err)
	}
	is(t, e.Code, CodeHandlerError)
	is(t, e.Message, "out of stock")
	is(t, string(e.Details), `{"sku":"sku-1"}`)
	is(t, g.Parts[1].Service, "A")
	is(t, g.Parts[1].Instance, "a1")
	is(t, g.Parts[2].Instance, "b1")
	is(t, g.Parts[2].Value.Count, 1)
	is(t, g.Failed, 1)
	is(t, g.TimedOut, 0)
	is(t, g.Targets, 3)
	is(t, waiting(app), 0)
}

func TestScatterGatherSendsMaxResults(t *testing.T) {
	app, _, s := sending(t, fakehub.Ack("hub-1"))
	gathered := async(func() (*Gathered[Stock], error) {
		return ScatterGather[Stock](context.Background(), app.Queries(), GetStock{}, MaxResults(2))
	})
	r := s.RecvRequest(t)
	is(t, r.GetMaxResults(), uint32(2))
	// The hub ends the gather after the second success and cancels the rest: they are in
	// neither count, so Targets is the parts sent (5 targets here, Targets 2).
	s.Send(t, partOf(r.GetId(), 0, "B", "b1", `{"count":1}`, nil))
	s.Send(t, partOf(r.GetId(), 1, "B", "b2", `{"count":2}`, nil))
	s.Send(t, endOf(r.GetId(), 2, 0, 0))
	o := await(t, gathered)
	is(t, o.err, nil)
	is(t, len(o.value.Parts), 2)
	is(t, o.value.TimedOut, 0)
	is(t, o.value.Targets, 2)
}

func TestScatterGatherCountsTheTimedOutTargets(t *testing.T) {
	app, _, s := sending(t, fakehub.Ack("hub-1"))
	gathered := async(func() (*Gathered[Stock], error) {
		return ScatterGather[Stock](context.Background(), app.Queries(), GetStock{}, Timeout(1500*ms))
	})
	r := s.RecvRequest(t)
	is(t, r.GetMaxResults(), uint32(0))
	is(t, r.GetTimeoutMs(), uint32(1500)) // the deadline of the whole gather
	s.Send(t, partOf(r.GetId(), 0, "B", "b1", `{"count":1}`, nil))
	s.Send(t, endOf(r.GetId(), 1, 0, 2)) // the deadline passed with two targets silent
	o := await(t, gathered)
	is(t, o.err, nil)
	is(t, len(o.value.Parts), 1)
	is(t, o.value.Failed, 0)
	is(t, o.value.TimedOut, 2)
	is(t, o.value.Targets, 3)
}

func TestFramesAfterTheGatherEndedAreIgnored(t *testing.T) {
	app, _, s := sending(t, &hubpb.RegisterAck{HubId: "hub-1", HeartbeatIntervalMs: 3000, HeartbeatTimeoutMs: 10000,
		DefaultTimeoutMs: 200, MaxTimeoutMs: 200})
	// After the end: a part and a second end of the same gather change nothing.
	gathered := async(func() (*Gathered[Stock], error) {
		return ScatterGather[Stock](context.Background(), app.Queries(), GetStock{})
	})
	r := s.RecvRequest(t)
	s.Send(t, partOf(r.GetId(), 0, "B", "b1", `{"count":1}`, nil))
	s.Send(t, endOf(r.GetId(), 1, 0, 0))
	o := await(t, gathered)
	is(t, o.err, nil)
	is(t, len(o.value.Parts), 1)
	s.Send(t, partOf(r.GetId(), 1, "B", "b2", `{"count":2}`, nil))
	s.Send(t, endOf(r.GetId(), 2, 0, 0)) // harmless: the clean gather at the end proves it

	// After the local guard fired (the hub's bound, 200 ms, plus 1 s).
	gathered = async(func() (*Gathered[Stock], error) {
		return ScatterGather[Stock](context.Background(), app.Queries(), GetStock{})
	})
	guarded := s.RecvRequest(t)
	o = await(t, gathered)
	var e *Error
	is(t, errors.As(o.err, &e), true)
	is(t, e.Code, CodeTimeout)
	s.Send(t, partOf(guarded.GetId(), 0, "B", "b1", `{"count":1}`, nil))
	s.Send(t, endOf(guarded.GetId(), 1, 0, 0))

	// After the caller cancelled.
	ctx, cancel := context.WithCancel(context.Background())
	gathered = async(func() (*Gathered[Stock], error) { return ScatterGather[Stock](ctx, app.Queries(), GetStock{}) })
	cancelled := s.RecvRequest(t)
	cancel()
	o = await(t, gathered)
	is(t, errors.Is(o.err, context.Canceled), true)
	s.Send(t, partOf(cancelled.GetId(), 0, "B", "b1", `{"count":1}`, nil))
	s.Send(t, endOf(cancelled.GetId(), 1, 0, 0))

	// None of them reached a later gather, and nothing is left waiting.
	gathered = async(func() (*Gathered[Stock], error) {
		return ScatterGather[Stock](context.Background(), app.Queries(), GetStock{})
	})
	later := s.RecvRequest(t)
	s.Send(t, endOf(later.GetId(), 0, 0, 0))
	o = await(t, gathered)
	is(t, o.err, nil)
	is(t, len(o.value.Parts), 0)
	is(t, waiting(app), 0)
}

func TestAPartThatDoesNotDecodeIsAFailedPart(t *testing.T) {
	app, _, s := sending(t, fakehub.Ack("hub-1"))
	gathered := async(func() (*Gathered[Stock], error) {
		return ScatterGather[Stock](context.Background(), app.Queries(), GetStock{})
	})
	r := s.RecvRequest(t)
	s.Send(t, partOf(r.GetId(), 0, "B", "b1", `{"count":"many"}`, nil))
	s.Send(t, partOf(r.GetId(), 1, "B", "b2", ``, nil)) // an empty payload reads as {}
	s.Send(t, endOf(r.GetId(), 2, 0, 0))
	o := await(t, gathered)
	is(t, o.err, nil)
	is(t, len(o.value.Parts), 2)
	if o.value.Parts[0].Err == nil {
		t.Fatal("a payload that does not decode is a failed part")
	}
	var e *Error
	is(t, errors.As(o.value.Parts[0].Err, &e), false) // a local failure, not the target's error
	is(t, o.value.Parts[1].Err, nil)
	is(t, o.value.Failed, 1) // counted from the parts
}

func TestScatterGatherWithoutTargetsIsNoHandler(t *testing.T) {
	app, _, s := sending(t, fakehub.Ack("hub-1"))
	gathered := async(func() (*Gathered[Stock], error) {
		return ScatterGather[Stock](context.Background(), app.Queries(), GetStock{})
	})
	r := s.RecvRequest(t)
	s.Send(t, fakehub.HubError(r.GetId(), hubpb.ErrorCode_NO_HANDLER, "no live instance"))
	o := await(t, gathered)
	is(t, o.value, (*Gathered[Stock])(nil))
	var e *Error
	if !errors.As(o.err, &e) {
		t.Fatalf("got %v, want an *Error", o.err)
	}
	is(t, e.Code, CodeNoHandler)
	is(t, waiting(app), 0)
}

func TestScatterGatherOnALostStreamIsOutcomeUnknown(t *testing.T) {
	app, _, s := sending(t, fakehub.Ack("hub-1"))
	gathered := async(func() (*Gathered[Stock], error) {
		return ScatterGather[Stock](ctxWithin(t, 5*time.Second), app.Queries(), GetStock{})
	})
	r := s.RecvRequest(t)
	s.Send(t, partOf(r.GetId(), 0, "B", "b1", `{"count":1}`, nil)) // dropped with the gather
	s.Close(codes.Unavailable, "restart")
	o := await(t, gathered)
	is(t, errors.Is(o.err, ErrOutcomeUnknown), true)
	is(t, errors.Is(o.err, ErrNeverSent), false)
	is(t, o.value, (*Gathered[Stock])(nil))
	is(t, waiting(app), 0)
}

func TestScatterGatherIsBoundedByTheLocalGuard(t *testing.T) {
	app, _, s := sending(t, &hubpb.RegisterAck{HubId: "hub-1", HeartbeatIntervalMs: 3000, HeartbeatTimeoutMs: 10000,
		DefaultTimeoutMs: 200, MaxTimeoutMs: 200})
	gathered := async(func() (*Gathered[Stock], error) {
		return ScatterGather[Stock](context.Background(), app.Queries(), GetStock{})
	})
	r := s.RecvRequest(t)
	s.Send(t, partOf(r.GetId(), 0, "B", "b1", `{"count":1}`, nil))
	o := await(t, gathered) // the hub never ends it: its bound (200 ms) plus 1 s
	var e *Error
	if !errors.As(o.err, &e) {
		t.Fatalf("got %v, want an *Error", o.err)
	}
	is(t, e.Code, CodeTimeout)
	is(t, e.Message, "Timed out waiting for reply to 'orders.GetStock'")
	within(t, o.elapsed, 1100*ms, 2500*ms)
	is(t, waiting(app), 0)
}

func TestScatterGatherIsRetriedLikeAQuery(t *testing.T) {
	app, _, s := sending(t, fakehub.Ack("hub-1"))
	p := RetryNeverRan
	p.InitialBackoff = 10 * ms
	gathered := async(func() (*Gathered[Stock], error) {
		return ScatterGather[Stock](context.Background(), app.Queries(), GetStock{}, SendRetry(p), Timeout(3*time.Second))
	})
	first := s.RecvRequest(t)
	s.Send(t, fakehub.HubError(first.GetId(), hubpb.ErrorCode_NO_HANDLER, "no live instance"))
	second := s.RecvRequest(t)
	is(t, second.GetId() != first.GetId(), true) // a new gather, collected from scratch
	is(t, second.GetMode(), hubpb.RequestMode_SCATTER_GATHER)
	s.Send(t, partOf(second.GetId(), 0, "B", "b1", `{"count":1}`, nil))
	s.Send(t, endOf(second.GetId(), 1, 0, 0))
	o := await(t, gathered)
	is(t, o.err, nil)
	is(t, len(o.value.Parts), 1)
}

func TestScatterGatherRefusesWhatItCannotSend(t *testing.T) {
	app, _, s := sending(t, fakehub.Ack("hub-1"))
	_, err := ScatterGather[Stock](context.Background(), app.Queries(), nil)
	is(t, err != nil, true)
	_, err = ScatterGather[Stock](context.Background(), app.Queries(), GetStock{}, Header("traceparent", "x"))
	is(t, errors.Is(err, ErrReservedHeader), true)
	_, err = ScatterGather[Stock](context.Background(), (*App)(nil).Queries(), GetStock{})
	is(t, err != nil, true)
	s.Nothing(t, 200*ms, "request")
	sent := async(func() (Empty, error) { return Send[Empty](context.Background(), app.Queries(), GetStock{}) })
	r := s.RecvRequest(t) // the stream is alive: a later request is written
	s.Send(t, replyTo(r.GetId(), `{}`))
	is(t, await(t, sent).err, nil)
}

func TestASharedQueryIsRegisteredAsShared(t *testing.T) {
	hub := fakehub.Start(t)
	app := newApp(t, HubAddress(hub.Addr()))
	is(t, QueryHandler(app, func(context.Context, GetStock) (Stock, error) { return Stock{}, nil }, Shared()), nil)
	is(t, QueryHandler(app, get), nil)
	is(t, app.Start(context.Background()), nil)
	r := hub.Next(t).RecvRegister(t)
	is(t, len(r.GetSharedQueryTypes()), 1)
	is(t, r.GetSharedQueryTypes()[0], "orders.GetStock")
	is(t, len(r.GetQueryTypes()), 1)
	is(t, r.GetQueryTypes()[0], "orders.GetOrder") // not in query_types
	is(t, len(r.GetCommandTypes()), 0)
}

func TestACommandCannotBeShared(t *testing.T) {
	hub := fakehub.Start(t)
	app := newApp(t, HubAddress(hub.Addr()))
	err := CommandHandler(app, place, Shared())
	if err == nil {
		t.Fatal("a shared command was accepted")
	}
	if app.Start(context.Background()) == nil {
		t.Fatal("Start ignored the registration error")
	}
}

func TestASharedQueryAnswersPointQueries(t *testing.T) {
	hub := fakehub.Start(t)
	_, s := serving(t, hub, func(app *App) {
		is(t, QueryHandler(app, func(_ context.Context, q GetStock) (Stock, error) { return Stock{Count: len(q.SKU)}, nil }, Shared()), nil)
	})
	s.Send(t, fakehub.Forward(&hubpb.Request{Id: "q-1", Kind: hubpb.RequestKind_QUERY, Type: "orders.GetStock", Payload: []byte(`{"sku":"abc"}`)}))
	r := nextReply(t, s)
	is(t, r.GetRequestId(), "q-1")
	is(t, string(r.GetPayload()), `{"count":3}`)
}

// An end that carries an error fails the whole gather, as an Error with that code does, also
// after parts.
func TestAGatherEndWithAnErrorFailsTheGather(t *testing.T) {
	app, _, s := sending(t, fakehub.Ack("hub-1"))
	gathered := async(func() (*Gathered[Stock], error) {
		return ScatterGather[Stock](context.Background(), app.Queries(), GetStock{})
	})
	r := s.RecvRequest(t)
	s.Send(t, partOf(r.GetId(), 1, "stock-service", "s-1", `{"count":3}`, nil))
	s.Send(t, streamEnd(r.GetId(), 1, &hubpb.Error{RequestId: r.GetId(), Code: hubpb.ErrorCode_CANCELLED, Message: "the gather outlived its limit"}))
	o := await(t, gathered)
	is(t, o.value, (*Gathered[Stock])(nil))
	var e *Error
	if !errors.As(o.err, &e) {
		t.Fatalf("got %v, want an *Error", o.err)
	}
	is(t, e.Code, CodeCancelled)
	is(t, waiting(app), 0)
}

// ScatterGatherStream yields each part as it arrives and ends at the hub's end.
func TestScatterGatherStreamYieldsEachPartAsItArrives(t *testing.T) {
	app, _, s := sending(t, fakehub.Ack("hub-1"))
	type got struct {
		part Part[Stock]
		err  error
	}
	parts := make(chan got, 4)
	go func() {
		for p, err := range ScatterGatherStream[Stock](context.Background(), app.Queries(), GetStock{SKU: "sku-1"}, MaxResults(5)) {
			parts <- got{p, err}
		}
		close(parts)
	}()
	r := s.RecvRequest(t)
	is(t, r.GetMode(), hubpb.RequestMode_SCATTER_GATHER)
	is(t, r.GetMaxResults(), uint32(5))
	is(t, r.GetRoutingKey(), "")
	s.Send(t, partOf(r.GetId(), 0, "B", "b1", `{"count":1}`, nil))
	first := <-parts // before the end: the part is yielded as it comes
	is(t, first.err, nil)
	is(t, first.part.Instance, "b1")
	is(t, first.part.Value.Count, 1)
	s.Send(t, partOf(r.GetId(), 1, "A", "a1", "", &hubpb.Error{RequestId: r.GetId(), Code: hubpb.ErrorCode_HANDLER_ERROR, Message: "out"}))
	second := <-parts
	is(t, second.err, nil)
	var e *Error
	is(t, errors.As(second.part.Err, &e), true)
	is(t, e.Message, "out")
	s.Send(t, endOf(r.GetId(), 2, 1, 0))
	if _, open := <-parts; open {
		t.Fatal("the sequence went on after the end")
	}
	is(t, waiting(app), 0)
}

// Breaking out of the loop abandons the gather: its later parts are dropped (the hub takes no
// Cancel for a gather). A retry starts a new gather until the first part; an error is the last
// thing yielded.
func TestScatterGatherStreamCancelsWhenTheCallerStops(t *testing.T) {
	app, _, s := sending(t, fakehub.Ack("hub-1"))
	p := RetryNeverRan
	p.InitialBackoff = 10 * ms
	done := make(chan struct{})
	go func() {
		defer close(done)
		for _, err := range ScatterGatherStream[Stock](context.Background(), app.Queries(), GetStock{}, SendRetry(p), Timeout(3*time.Second)) {
			if err != nil {
				t.Errorf("the first part: %v", err)
			}
			break
		}
	}()
	first := s.RecvRequest(t)
	s.Send(t, fakehub.HubError(first.GetId(), hubpb.ErrorCode_NO_HANDLER, "no live instance"))
	second := s.RecvRequest(t)
	is(t, second.GetId() != first.GetId(), true)
	s.Send(t, partOf(second.GetId(), 0, "B", "b1", `{"count":1}`, nil))
	<-done
	is(t, waiting(app), 0)
	s.Send(t, partOf(second.GetId(), 1, "B", "b2", `{"count":2}`, nil)) // dropped
	s.Nothing(t, 200*ms, "cancel")

	var last error
	for _, err := range ScatterGatherStream[Stock](context.Background(), (*App)(nil).Queries(), GetStock{}) {
		last = err
	}
	is(t, last != nil, true)
}
