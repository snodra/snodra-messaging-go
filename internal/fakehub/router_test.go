package fakehub

import (
	"context"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/snodra/snodra-messaging-go/internal/hubpb"
)

// client is one raw stream to a Router.
type client struct {
	t testing.TB
	c hubpb.Hub_ConnectClient
}

func connect(t testing.TB, r *Router, reg *hubpb.Register) *client {
	t.Helper()
	c := &client{t: t, c: dial(t, r.Addr())}
	c.send(&hubpb.ClientMessage{Message: &hubpb.ClientMessage_Register{Register: reg}})
	if c.recv().GetRegisterAck() == nil {
		t.Fatal("no RegisterAck")
	}
	return c
}

func (c *client) send(m *hubpb.ClientMessage) {
	c.t.Helper()
	if err := c.c.Send(m); err != nil {
		c.t.Fatalf("send: %v", err)
	}
}

func (c *client) recv() *hubpb.ServerMessage {
	c.t.Helper()
	m, err := c.c.Recv()
	if err != nil {
		c.t.Fatalf("recv: %v", err)
	}
	return m
}

func (c *client) request(r *hubpb.Request) {
	c.t.Helper()
	c.send(&hubpb.ClientMessage{Message: &hubpb.ClientMessage_Request{Request: r}})
}

func (c *client) reply(id string, payload string) {
	c.t.Helper()
	c.send(&hubpb.ClientMessage{Message: &hubpb.ClientMessage_Reply{Reply: &hubpb.Reply{
		RequestId: id, Result: &hubpb.Reply_Payload{Payload: []byte(payload)},
	}}})
}

// handler is a Register of service/instance serving the queries, with their contracts.
func handler(service, instance string, permits uint32, queries ...string) *hubpb.Register {
	reg := &hubpb.Register{ServiceName: service, InstanceId: instance, InitialPermits: permits, QueryTypes: queries}
	for _, q := range queries {
		reg.Contracts = append(reg.Contracts, &hubpb.MessageContract{
			Type: q, Kind: hubpb.ContractKind_CONTRACT_KIND_QUERY, PayloadSchema: []byte("{}"), ResponseSchema: []byte("{}"),
		})
	}
	return reg
}

func query(id, typ string) *hubpb.Request {
	return &hubpb.Request{Id: id, Kind: hubpb.RequestKind_QUERY, Type: typ, Payload: []byte("{}")}
}

func TestARouterForwardsAQueryAndRelaysItsReply(t *testing.T) {
	r := StartRouter(t)
	h := connect(t, r, handler("orders-service", "orders-1", 4, "orders.GetOrder"))
	s := connect(t, r, handler("web", "web-1", 4))
	if got := r.Registered(); !slices.Equal(got, []string{"orders-1", "web-1"}) {
		t.Fatalf("Registered: %v", got)
	}
	s.request(query("q-1", "orders.GetOrder"))
	is(t, h.recv().GetRequest().GetId(), "q-1")
	h.reply("q-1", `{"ok":true}`)
	is(t, string(s.recv().GetReply().GetPayload()), `{"ok":true}`)
}

func TestARouterRefusesADuplicateIDAndAnUnknownType(t *testing.T) {
	r := StartRouter(t)
	h := connect(t, r, handler("orders-service", "orders-1", 4, "orders.GetOrder"))
	s := connect(t, r, handler("web", "web-1", 4))
	s.request(query("q-1", "orders.GetOrder"))
	h.recv()
	s.request(query("q-1", "orders.GetOrder"))
	e := s.recv().GetError()
	is(t, e.GetCode(), hubpb.ErrorCode_INVALID_REQUEST)
	is(t, e.GetMessage(), duplicateID)
	s.request(query("q-2", "orders.Nobody"))
	is(t, s.recv().GetError().GetCode(), hubpb.ErrorCode_NO_HANDLER)
}

func TestARequestWaitsForAPermitAndTimesOut(t *testing.T) {
	r := StartRouter(t)
	h := connect(t, r, handler("orders-service", "orders-1", 1, "orders.GetOrder"))
	s := connect(t, r, handler("web", "web-1", 4))
	s.request(query("q-1", "orders.GetOrder"))
	is(t, h.recv().GetRequest().GetId(), "q-1")
	second := query("q-2", "orders.GetOrder")
	second.TimeoutMs = 200
	s.request(second)
	// No permit: q-2 is queued and times out there, never forwarded.
	e := s.recv().GetError()
	is(t, e.GetRequestId(), "q-2")
	is(t, e.GetCode(), hubpb.ErrorCode_TIMEOUT)
	h.send(&hubpb.ClientMessage{Message: &hubpb.ClientMessage_Permits{Permits: &hubpb.Permits{Count: 1}}})
	s.request(query("q-3", "orders.GetOrder"))
	is(t, h.recv().GetRequest().GetId(), "q-3") // q-2 left the queue
}

func TestAHandlerThatLeavesFailsWhatItHeld(t *testing.T) {
	r := StartRouter(t)
	h := connect(t, r, handler("orders-service", "orders-1", 4, "orders.GetOrder"))
	s := connect(t, r, handler("web", "web-1", 4))
	s.request(query("q-1", "orders.GetOrder"))
	h.recv()
	if err := h.c.CloseSend(); err != nil {
		t.Fatal(err)
	}
	e := s.recv().GetError()
	is(t, e.GetRequestId(), "q-1")
	is(t, e.GetCode(), hubpb.ErrorCode_HANDLER_DISCONNECTED)
	if got := r.Registered(); !slices.Equal(got, []string{"web-1"}) {
		t.Fatalf("Registered: %v", got)
	}
}

func TestASubscriptionTypeIsRefusedInAnotherMode(t *testing.T) {
	r := StartRouter(t)
	reg := handler("orders-service", "orders-1", 4, "orders.WatchOrder")
	reg.SubscriptionQueryTypes = []string{"orders.WatchOrder"}
	reg.Contracts[0].Subscription = true
	connect(t, r, reg)
	s := connect(t, r, handler("web", "web-1", 4))
	s.request(query("q-1", "orders.WatchOrder"))
	e := s.recv().GetError()
	is(t, e.GetCode(), hubpb.ErrorCode_INVALID_REQUEST)
	is(t, e.GetMessage(), "invalid request: orders.WatchOrder is a subscription type; unary is not for it")
}

func TestATypeOfAnotherServiceIsAlreadyExists(t *testing.T) {
	r := StartRouter(t)
	connect(t, r, handler("orders-service", "orders-1", 4, "orders.GetOrder"))
	c := dial(t, r.Addr())
	if err := c.Send(&hubpb.ClientMessage{Message: &hubpb.ClientMessage_Register{Register: handler("billing-service", "billing-1", 4, "orders.GetOrder")}}); err != nil {
		t.Fatal(err)
	}
	_, err := c.Recv()
	is(t, status.Code(err), codes.AlreadyExists)
}

func TestANewStreamOfAnInstanceReplacesTheOlder(t *testing.T) {
	r := StartRouter(t)
	old := connect(t, r, handler("orders-service", "orders-1", 4, "orders.GetOrder"))
	connect(t, r, handler("orders-service", "orders-1", 4, "orders.GetOrder"))
	if _, err := old.c.Recv(); err == nil {
		t.Fatal("the older stream is still open")
	}
	if got := r.Registered(); !slices.Equal(got, []string{"orders-1"}) {
		t.Fatalf("Registered: %v", got)
	}
}

func TestAControlWaitsForTheReplyOfItsStream(t *testing.T) {
	r := StartRouter(t)
	h := connect(t, r, handler("orders-service", "orders-1", 4))
	done := make(chan *hubpb.ControlReply, 1)
	go func() {
		reply, err := r.Control(context.Background(), "orders-1", &hubpb.ControlRequest{Processor: "default",
			Action: &hubpb.ControlRequest_Pause{Pause: &hubpb.ProcessorPause{}}})
		if err != nil {
			t.Errorf("Control: %v", err)
		}
		done <- reply
	}()
	req := h.recv().GetControl()
	if req.GetControlId() == "" {
		t.Fatal("no control id")
	}
	h.send(&hubpb.ClientMessage{Message: &hubpb.ClientMessage_ControlReply{ControlReply: &hubpb.ControlReply{
		ControlId: req.GetControlId(), Result: &hubpb.ControlReply_Ok{Ok: &hubpb.ControlOk{Detail: "paused"}},
	}}})
	select {
	case reply := <-done:
		is(t, reply.GetOk().GetDetail(), "paused")
	case <-time.After(5 * time.Second):
		t.Fatal("Control did not return")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := r.Control(ctx, "nobody", &hubpb.ControlRequest{}); err == nil {
		t.Fatal("a control of an instance that is not connected succeeded")
	}
}
