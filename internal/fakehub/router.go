package fakehub

import (
	"context"
	"fmt"
	"net"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/snodra/snodra-messaging-go/internal/hubpb"
	"github.com/snodra/snodra-messaging-go/internal/uuid"
)

// The bounds of a [Router], the reference hub's defaults.
const (
	routerDefaultTimeout   = 5 * time.Second
	routerMaxTimeout       = 60 * time.Second
	routerStreamDuration   = 10 * time.Minute
	routerSubscriberBuffer = 256
	routerSubscriptions    = 1024 // subscription targets one instance serves at once
	routerQueueCapacity    = 10_000
	routerControlTimeout   = 10 * time.Second
	routerExecuteTimeout   = 120 * time.Second // a reset_execute's control timeout
	routerWriterWait       = 5 * time.Second
)

// Router is an in-process hub that routes, unlike the scripted [Hub]: the instances connected to
// it exchange commands and queries through it as through the reference hub, by the rules of
// https://snodra.damoreira.com/docs/library-authors/protocol/.
//
// A stream's first frame must be a Register (FAILED_PRECONDITION), judged as [Hub] judges it
// (INVALID_ARGUMENT) and by the catalogue (see catalogue.go); a type another service owns is
// ALREADY_EXISTS, as are a type registered shared by one and exclusive by another and a query type
// on which the registrants disagree about being a subscription type. A later Register replaces the
// stream's types; the first Register of an instance id that already has a stream replaces that
// stream. Every accepted Register is answered with a RegisterAck, every heartbeat echoed.
//
// Requests: a unary request goes to one live instance listing the type, round-robin per type,
// through the instance's permits and queue (priority first, then arrival); its reply comes back by
// request id; NO_HANDLER when nobody lists the type, TIMEOUT after the effective timeout (5 s by
// default, a request's own timeout_ms clamped at 60 s), HANDLER_DISCONNECTED when the handler
// leaves first, INVALID_REQUEST for a malformed request, a duplicate id or a mode the type is not
// served in. Scatter-gather, streaming and subscription queries follow the protocol's sections of
// those names, with the reference hub's defaults (a 10-minute stream, a subscriber buffer of 256,
// 1024 subscriptions per instance, no subscription limit in time). Routing keys are not hashed:
// a keyed command is routed round-robin as any other. There is no access control, no eviction on
// missed heartbeats and no owner grace period.
//
// [Router.Control] sends a processor control request to an instance and waits for its reply.
type Router struct {
	hubpb.UnimplementedHubServer

	id     string
	addr   string
	srv    *grpc.Server
	served chan struct{}
	cat    catalogue

	mu       sync.Mutex
	stopped  bool
	sessions []*session
	pending  map[string]*pending
	gathers  map[string]*gather
	streams  map[string]*stream
	subs     map[string]*subscription
	rotation map[string]int
	seq      int64
	controls map[string]*controlWait
}

// StartRouter listens on 127.0.0.1:0 and routes until the test ends (t.Cleanup).
func StartRouter(t testing.TB) *Router {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("fakehub: listen: %v", err)
	}
	r := &Router{
		id:       "in-process-" + uuid.New()[:8],
		addr:     ln.Addr().String(),
		pending:  map[string]*pending{},
		gathers:  map[string]*gather{},
		streams:  map[string]*stream{},
		subs:     map[string]*subscription{},
		rotation: map[string]int{},
		controls: map[string]*controlWait{},
		served:   make(chan struct{}),
	}
	r.srv = grpc.NewServer()
	hubpb.RegisterHubServer(r.srv, r)
	go func() {
		defer close(r.served)
		_ = r.srv.Serve(ln)
	}()
	t.Cleanup(r.stop)
	return r
}

// Addr is the host:port the router listens on.
func (r *Router) Addr() string { return r.addr }

// Registered is the instance id of every registered stream, sorted, each once.
func (r *Router) Registered() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, s := range r.sessions {
		if s.registered && !slices.Contains(out, s.instance) {
			out = append(out, s.instance)
		}
	}
	sort.Strings(out)
	return out
}

func (r *Router) stop() {
	r.mu.Lock()
	r.stopped = true
	for _, p := range r.pending {
		p.stopTimer()
	}
	for _, g := range r.gathers {
		g.timer.Stop()
	}
	for _, st := range r.streams {
		st.stopTimers()
	}
	r.mu.Unlock()
	r.srv.Stop()
	<-r.served
}

// Topology answers an empty snapshot.
func (r *Router) Topology(context.Context, *hubpb.TopologyRequest) (*hubpb.TopologyResponse, error) {
	return &hubpb.TopologyResponse{}, nil
}

// Control writes req to the live stream of instanceID and waits for the ControlReply with its
// control id from that stream: at most the hub's control timeout (10 s, a reset_execute 120 s),
// less when ctx ends sooner. An empty control id is given a fresh one.
func (r *Router) Control(ctx context.Context, instanceID string, req *hubpb.ControlRequest) (*hubpb.ControlReply, error) {
	if req.GetControlId() == "" {
		req.ControlId = uuid.New()
	}
	r.mu.Lock()
	var target *session
	for _, s := range r.sessions {
		if s.registered && s.instance == instanceID {
			target = s
		}
	}
	if target == nil {
		r.mu.Unlock()
		return nil, fmt.Errorf("no live stream of instance %s", instanceID)
	}
	w := &controlWait{s: target, reply: make(chan *hubpb.ControlReply, 1), left: make(chan struct{})}
	r.controls[req.GetControlId()] = w
	target.out.push(&hubpb.ServerMessage{Message: &hubpb.ServerMessage_Control{Control: req}})
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		if r.controls[req.GetControlId()] == w {
			delete(r.controls, req.GetControlId())
		}
		r.mu.Unlock()
	}()
	limit := routerControlTimeout
	if req.GetResetExecute() != nil {
		limit = routerExecuteTimeout
	}
	timer := time.NewTimer(limit)
	defer timer.Stop()
	select {
	case reply := <-w.reply:
		return reply, nil
	case <-w.left:
		return nil, fmt.Errorf("instance %s left before it answered control %s", instanceID, req.GetControlId())
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		return nil, fmt.Errorf("no reply to control %s from instance %s within %v", req.GetControlId(), instanceID, limit)
	}
}

// Notify writes n to the live stream of instanceID.
func (r *Router) Notify(instanceID string, n *hubpb.Notice) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	var target *session
	for _, s := range r.sessions {
		if s.registered && s.instance == instanceID {
			target = s
		}
	}
	if target == nil {
		return fmt.Errorf("no live stream of instance %s", instanceID)
	}
	target.out.push(&hubpb.ServerMessage{Message: &hubpb.ServerMessage_Notice{Notice: n}})
	return nil
}

type controlWait struct {
	s     *session
	reply chan *hubpb.ControlReply
	left  chan struct{}
}

// session is one Connect stream.
type session struct {
	out       *outbox
	done      chan struct{}
	closeOnce sync.Once
	err       error

	// Guarded by Router.mu.
	first         bool // its first Register was accepted
	registered    bool
	gone          bool
	service       string
	instance      string
	types         map[string]bool
	commands      map[string]bool
	shared        map[string]bool
	subscriptions map[string]bool
	permits, cap  int
	queue         []queued
}

type queued struct {
	req *hubpb.Request
	seq int64
}

// end ends the stream with code and msg (codes.OK ends it cleanly); the first call wins.
func (s *session) end(code codes.Code, msg string) {
	s.closeOnce.Do(func() {
		if code != codes.OK {
			s.err = status.Error(code, msg)
		}
		close(s.done)
	})
}

// outbox is an unbounded queue of the frames for one stream, written by one goroutine, so the
// router never waits for a client while it holds its lock.
type outbox struct {
	mu     sync.Mutex
	q      []*hubpb.ServerMessage
	closed bool
	sig    chan struct{}
}

func newOutbox() *outbox { return &outbox{sig: make(chan struct{}, 1)} }

func (o *outbox) wake() {
	select {
	case o.sig <- struct{}{}:
	default:
	}
}

func (o *outbox) push(m *hubpb.ServerMessage) {
	o.mu.Lock()
	if !o.closed {
		o.q = append(o.q, m)
	}
	o.mu.Unlock()
	o.wake()
}

// close lets the writer end once what is queued is written.
func (o *outbox) close() {
	o.mu.Lock()
	o.closed = true
	o.mu.Unlock()
	o.wake()
}

func (o *outbox) pop() (*hubpb.ServerMessage, bool) {
	for {
		o.mu.Lock()
		if len(o.q) > 0 {
			m := o.q[0]
			o.q = o.q[1:]
			o.mu.Unlock()
			return m, true
		}
		closed := o.closed
		o.mu.Unlock()
		if closed {
			return nil, false
		}
		<-o.sig
	}
}

// Connect serves one stream until the client leaves, the router ends it or the router stops.
func (r *Router) Connect(srv grpc.BidiStreamingServer[hubpb.ClientMessage, hubpb.ServerMessage]) error {
	s := &session{out: newOutbox(), done: make(chan struct{})}
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return status.Error(codes.Unavailable, "the hub is stopping")
	}
	r.sessions = append(r.sessions, s)
	r.mu.Unlock()
	wrote := make(chan struct{})
	go func() {
		defer close(wrote)
		for {
			m, ok := s.out.pop()
			if !ok || srv.Send(m) != nil {
				return
			}
		}
	}()
	go func() {
		for {
			m, err := srv.Recv()
			if err != nil {
				s.end(codes.OK, "")
				return
			}
			if code, msg := r.handle(s, m); code != codes.OK {
				s.end(code, msg)
				return
			}
		}
	}()
	var err error
	select {
	case <-s.done:
		err = s.err
	case <-srv.Context().Done():
		err = status.FromContextError(srv.Context().Err()).Err()
	}
	r.mu.Lock()
	r.leave(s)
	r.mu.Unlock()
	select {
	case <-wrote:
	case <-time.After(routerWriterWait):
	}
	return err
}

// handle applies one frame of s: the status to end the stream with, or codes.OK.
func (r *Router) handle(s *session, m *hubpb.ClientMessage) (codes.Code, string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if s.gone {
		return codes.OK, ""
	}
	if !s.first {
		if code, msg := checkFirst(m); code != codes.OK {
			return code, msg
		}
	}
	switch k := m.GetMessage().(type) {
	case *hubpb.ClientMessage_Register:
		return r.register(s, k.Register)
	case *hubpb.ClientMessage_Heartbeat:
		s.out.push(&hubpb.ServerMessage{Message: &hubpb.ServerMessage_Heartbeat{
			Heartbeat: &hubpb.Heartbeat{SentAtMs: k.Heartbeat.GetSentAtMs()},
		}})
	case *hubpb.ClientMessage_Permits:
		r.grant(s, int(k.Permits.GetCount()), int(k.Permits.GetGrant()))
	case *hubpb.ClientMessage_Request:
		r.forward(s, k.Request)
	case *hubpb.ClientMessage_Reply:
		r.relayReply(s, k.Reply)
	case *hubpb.ClientMessage_Part:
		r.relayPart(s, k.Part)
	case *hubpb.ClientMessage_End:
		r.relayEnd(s, k.End)
	case *hubpb.ClientMessage_Flow:
		r.relayFlow(s, k.Flow)
	case *hubpb.ClientMessage_Cancel:
		r.onCancel(s, k.Cancel)
	case *hubpb.ClientMessage_ControlReply:
		id := k.ControlReply.GetControlId()
		if w := r.controls[id]; w != nil && w.s == s { // only the stream asked answers
			delete(r.controls, id)
			w.reply <- k.ControlReply
		}
	}
	return codes.OK, ""
}

func setOf(lists ...[]string) map[string]bool {
	out := map[string]bool{}
	for _, l := range lists {
		for _, t := range l {
			out[t] = true
		}
	}
	return out
}

// register judges and applies a Register of s. Called with r.mu held.
func (r *Router) register(s *session, reg *hubpb.Register) (codes.Code, string) {
	if reg.GetServiceName() == "" || reg.GetInstanceId() == "" {
		return codes.InvalidArgument, "service_name and instance_id must not be empty"
	}
	exclusive := setOf(reg.GetCommandTypes(), reg.GetQueryTypes())
	shared := setOf(reg.GetSharedQueryTypes())
	for t := range shared {
		if exclusive[t] {
			return codes.InvalidArgument, "type " + t + " is listed as shared and as exclusive"
		}
	}
	queries := setOf(reg.GetQueryTypes(), reg.GetSharedQueryTypes())
	declared := setOf(reg.GetSubscriptionQueryTypes())
	for t := range declared {
		if !queries[t] {
			return codes.InvalidArgument, "subscription type " + t + " is not one of the query types"
		}
	}
	for _, o := range r.sessions {
		if o == s || !o.registered {
			continue
		}
		for t := range exclusive {
			if o.types[t] && o.service != reg.GetServiceName() {
				return codes.AlreadyExists, "type " + t + " is owned by service " + o.service
			}
			if o.shared[t] {
				return codes.AlreadyExists, "type " + t + " is shared by service " + o.service
			}
		}
		for t := range shared {
			if o.types[t] && !o.shared[t] {
				return codes.AlreadyExists, "type " + t + " is owned exclusively by service " + o.service
			}
		}
		for t := range queries {
			if !o.types[t] || o.commands[t] || o.subscriptions[t] == declared[t] {
				continue
			}
			what := "a query type, not a subscription type"
			if o.subscriptions[t] {
				what = "a subscription type"
			}
			return codes.AlreadyExists, "type " + t + " is registered by service " + o.service + " as " + what
		}
	}
	if code, msg := r.cat.admit(s, reg); code != codes.OK {
		return code, msg
	}
	if !s.first {
		s.first = true
		s.permits, s.cap = int(reg.GetInitialPermits()), int(reg.GetInitialPermits())
		// One stream per instance id: the newer one wins, the older one ends.
		for _, o := range slices.Clone(r.sessions) {
			if o != s && o.registered && o.instance == reg.GetInstanceId() {
				r.leave(o)
				o.end(codes.OK, "")
			}
		}
	}
	s.registered = true
	s.service, s.instance = reg.GetServiceName(), reg.GetInstanceId()
	s.types = setOf(reg.GetCommandTypes(), reg.GetQueryTypes(), reg.GetSharedQueryTypes())
	s.commands = setOf(reg.GetCommandTypes())
	s.shared = shared
	s.subscriptions = declared
	s.out.push(&hubpb.ServerMessage{Message: &hubpb.ServerMessage_RegisterAck{RegisterAck: Ack(r.id)}})
	return codes.OK, ""
}

func (r *Router) grant(s *session, count, grant int) {
	if !s.registered {
		return
	}
	s.cap = max(s.cap, grant)
	s.permits = min(s.permits+count, s.cap)
	for s.permits > 0 && len(s.queue) > 0 {
		next := s.queue[0]
		s.queue = s.queue[1:]
		if r.pending[next.req.GetId()] != nil { // skip what already ended
			r.deliver(s, next.req)
		}
	}
}

func (r *Router) fail(s *session, id string, code hubpb.ErrorCode, msg string) {
	s.out.push(&hubpb.ServerMessage{Message: &hubpb.ServerMessage_Error{Error: hubError(id, code, msg)}})
}

func hubError(id string, code hubpb.ErrorCode, msg string) *hubpb.Error {
	return &hubpb.Error{RequestId: id, Code: code, Message: msg}
}

// after runs f under r.mu after d, unless the router stopped meanwhile.
func (r *Router) after(d time.Duration, f func()) *time.Timer {
	return time.AfterFunc(d, func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if !r.stopped {
			f()
		}
	})
}

// owners are the registered streams listing typ, in connection order.
func (r *Router) owners(typ string) []*session {
	var out []*session
	for _, s := range r.sessions {
		if s.registered && s.types[typ] {
			out = append(out, s)
		}
	}
	return out
}

func (r *Router) pick(typ string, owners []*session) *session {
	n := r.rotation[typ]
	r.rotation[typ] = n + 1
	return owners[n%len(owners)]
}

func sortedTargets(owners []*session) []*session {
	out := slices.Clone(owners)
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].service != out[j].service {
			return out[i].service < out[j].service
		}
		return out[i].instance < out[j].instance
	})
	return out
}

func (r *Router) inFlight(ids ...string) bool {
	for _, id := range ids {
		if r.pending[id] != nil || r.gathers[id] != nil || r.streams[id] != nil || r.subs[id] != nil {
			return true
		}
	}
	return false
}

func effectiveTimeout(req *hubpb.Request) time.Duration {
	if ms := req.GetTimeoutMs(); ms > 0 {
		return min(time.Duration(ms)*time.Millisecond, routerMaxTimeout)
	}
	return routerDefaultTimeout
}

func noHandler(typ string) string { return "no handler registered for type " + typ }

const duplicateID = "invalid request: duplicate id"

// refusedAsSubscriptionType answers a request of a subscription type in another mode.
func (r *Router) refusedAsSubscriptionType(sender *session, req *hubpb.Request, owners []*session, mode string) bool {
	if !slices.ContainsFunc(owners, func(o *session) bool { return o.subscriptions[req.GetType()] }) {
		return false
	}
	r.fail(sender, req.GetId(), hubpb.ErrorCode_INVALID_REQUEST,
		"invalid request: "+req.GetType()+" is a subscription type; "+mode+" is not for it")
	return true
}

// pending is a request forwarded to one handler: a unary one, a target of a gather, the target
// of a stream or the initial request of a subscription.
type pending struct {
	sender, handler *session
	typ             string
	timer           *time.Timer
	gather          *gather
	stream          *stream
	sub             *subscription
}

func (p *pending) stopTimer() {
	if p.timer != nil {
		p.timer.Stop()
	}
}

// deliverOrQueue forwards req to h when it holds a permit, else queues it; false when the queue
// is full.
func (r *Router) deliverOrQueue(h *session, req *hubpb.Request) bool {
	if h.permits > 0 {
		r.deliver(h, req)
		return true
	}
	if len(h.queue) >= routerQueueCapacity {
		return false
	}
	h.queue = append(h.queue, queued{req: req, seq: r.seq})
	r.seq++
	sort.SliceStable(h.queue, func(i, j int) bool {
		a, b := h.queue[i], h.queue[j]
		if a.req.GetPriority() != b.req.GetPriority() {
			return a.req.GetPriority() > b.req.GetPriority()
		}
		return a.seq < b.seq
	})
	return true
}

func (r *Router) deliver(h *session, req *hubpb.Request) {
	h.permits--
	h.out.push(Forward(req))
	if p := r.pending[req.GetId()]; p != nil {
		if p.stream != nil {
			p.stream.forwarded = true
			r.armIdle(p.stream)
		}
		if p.sub != nil {
			p.sub.initialForwarded = true
		}
	}
}

func (h *session) unqueue(id string) bool {
	n := len(h.queue)
	h.queue = slices.DeleteFunc(h.queue, func(q queued) bool { return q.req.GetId() == id })
	return len(h.queue) != n
}

func (h *session) cancel(id, reason string) {
	h.out.push(Cancel(id, reason))
}

func (r *Router) forward(sender *session, req *hubpb.Request) {
	if req.GetId() == "" || req.GetType() == "" {
		r.fail(sender, req.GetId(), hubpb.ErrorCode_INVALID_REQUEST, "invalid request: request id and type must not be empty")
		return
	}
	if req.GetKind() != hubpb.RequestKind_COMMAND && req.GetKind() != hubpb.RequestKind_QUERY {
		r.fail(sender, req.GetId(), hubpb.ErrorCode_INVALID_REQUEST, "invalid request: the request kind is unspecified")
		return
	}
	switch req.GetMode() {
	case hubpb.RequestMode_UNARY:
		r.unary(sender, req)
	case hubpb.RequestMode_SCATTER_GATHER:
		r.scatter(sender, req)
	case hubpb.RequestMode_STREAMING:
		r.startStream(sender, req)
	case hubpb.RequestMode_SUBSCRIPTION:
		r.startSubscription(sender, req)
	default:
		r.fail(sender, req.GetId(), hubpb.ErrorCode_INVALID_REQUEST,
			fmt.Sprintf("invalid request: unknown request mode %d", req.GetMode()))
	}
}

func (r *Router) unary(sender *session, req *hubpb.Request) {
	id := req.GetId()
	if r.inFlight(id) {
		r.fail(sender, id, hubpb.ErrorCode_INVALID_REQUEST, duplicateID)
		return
	}
	owners := r.owners(req.GetType())
	if len(owners) == 0 {
		r.fail(sender, id, hubpb.ErrorCode_NO_HANDLER, noHandler(req.GetType()))
		return
	}
	if r.refusedAsSubscriptionType(sender, req, owners, "unary") {
		return
	}
	h := r.pick(req.GetType(), owners)
	timeout := effectiveTimeout(req)
	p := &pending{sender: sender, handler: h, typ: req.GetType()}
	r.pending[id] = p
	p.timer = r.after(timeout, func() {
		if r.pending[id] != p {
			return
		}
		delete(r.pending, id)
		h.unqueue(id)
		r.fail(sender, id, hubpb.ErrorCode_TIMEOUT, fmt.Sprintf("no reply for %s within %d ms", req.GetType(), timeout.Milliseconds()))
	})
	if !r.deliverOrQueue(h, req) {
		delete(r.pending, id)
		p.stopTimer()
		r.fail(sender, id, hubpb.ErrorCode_RESOURCE_EXHAUSTED, "queue of "+h.instance+" is full")
	}
}

func (r *Router) relayReply(h *session, reply *hubpb.Reply) {
	id := reply.GetRequestId()
	if st := r.streamOfTarget(id, h); st != nil {
		// A handler that does not stream: its reply is the stream's one part, or its error.
		if e := reply.GetError(); e != nil {
			r.closeStream(st, withID(e, st.id), "")
			return
		}
		st.parts++
		st.sender.out.push(&hubpb.ServerMessage{Message: &hubpb.ServerMessage_Part{Part: &hubpb.ReplyPart{
			RequestId: st.id, Payload: reply.GetPayload(), ResponderService: h.service, ResponderInstance: h.instance, Seq: 1,
		}}})
		r.closeStream(st, nil, "")
		return
	}
	if r.subscriptionOfTarget(id, h) != nil {
		return // a unary reply to an update target is ignored
	}
	p := r.pending[id]
	if p == nil || p.handler != h {
		return // late or unknown: dropped
	}
	delete(r.pending, id)
	p.stopTimer()
	switch {
	case p.gather != nil:
		r.answered(p.gather, id, h, reply.GetPayload(), reply.GetError())
	case p.sub != nil:
		r.onSubscriptionInitial(p.sub, h, reply)
	default:
		p.sender.out.push(&hubpb.ServerMessage{Message: &hubpb.ServerMessage_Reply{Reply: reply}})
	}
}

func withID(e *hubpb.Error, id string) *hubpb.Error {
	return &hubpb.Error{RequestId: id, Code: e.GetCode(), Message: e.GetMessage(), Details: e.GetDetails()}
}

// --- scatter-gather ---

type gather struct {
	id         string
	sender     *session
	maxResults uint32
	remaining  map[string]bool
	seq        uint64
	parts      uint32
	failed     uint32
	ok         uint32
	timer      *time.Timer
}

func (r *Router) scatter(sender *session, req *hubpb.Request) {
	id := req.GetId()
	if req.GetKind() == hubpb.RequestKind_COMMAND {
		r.fail(sender, id, hubpb.ErrorCode_INVALID_REQUEST, "invalid request: scatter-gather is for queries only")
		return
	}
	owners := r.owners(req.GetType())
	if len(owners) == 0 {
		r.fail(sender, id, hubpb.ErrorCode_NO_HANDLER, noHandler(req.GetType()))
		return
	}
	if slices.ContainsFunc(owners, func(o *session) bool { return o.commands[req.GetType()] }) {
		r.fail(sender, id, hubpb.ErrorCode_INVALID_REQUEST, "invalid request: scatter-gather is for queries only")
		return
	}
	if r.refusedAsSubscriptionType(sender, req, owners, "scatter_gather") {
		return
	}
	targets := sortedTargets(owners)
	ids := make([]string, len(targets))
	for n := range targets {
		ids[n] = fmt.Sprintf("%s#%d", id, n)
	}
	if r.inFlight(append(ids, id)...) {
		r.fail(sender, id, hubpb.ErrorCode_INVALID_REQUEST, duplicateID)
		return
	}
	g := &gather{id: id, sender: sender, maxResults: req.GetMaxResults(), remaining: map[string]bool{}}
	for _, t := range ids {
		g.remaining[t] = true
	}
	r.gathers[id] = g
	g.timer = r.after(effectiveTimeout(req), func() { r.closeGather(g, uint32(len(g.remaining)), "deadline", true) })
	for n, target := range targets {
		if r.gathers[id] != g {
			return // every target so far failed and ended it
		}
		tr := clone(req)
		tr.Id, tr.Mode, tr.MaxResults = ids[n], hubpb.RequestMode_UNARY, 0
		r.pending[tr.Id] = &pending{sender: sender, handler: target, typ: req.GetType(), gather: g}
		if !r.deliverOrQueue(target, tr) {
			delete(r.pending, tr.Id)
			r.answered(g, tr.Id, target, nil, hubError("", hubpb.ErrorCode_RESOURCE_EXHAUSTED, "queue of "+target.instance+" is full"))
		}
	}
}

func clone(req *hubpb.Request) *hubpb.Request {
	return &hubpb.Request{
		Id: req.GetId(), Kind: req.GetKind(), Type: req.GetType(), RoutingKey: req.GetRoutingKey(), Payload: req.GetPayload(),
		Headers: req.GetHeaders(), TimeoutMs: req.GetTimeoutMs(), Mode: req.GetMode(), Priority: req.GetPriority(),
		InitialCredit: req.GetInitialCredit(), MaxResults: req.GetMaxResults(),
	}
}

// answered turns the answer of target id of g into a part, and ends g when it was the last one
// needed.
func (r *Router) answered(g *gather, id string, target *session, payload []byte, failure *hubpb.Error) {
	if r.gathers[g.id] != g || !g.remaining[id] {
		return
	}
	delete(g.remaining, id)
	part := &hubpb.ReplyPart{RequestId: g.id, ResponderService: target.service, ResponderInstance: target.instance, Seq: g.seq}
	g.seq++
	if failure != nil {
		part.Error = withID(failure, g.id)
		g.failed++
	} else {
		part.Payload = payload
		g.ok++
	}
	g.parts++
	g.sender.out.push(&hubpb.ServerMessage{Message: &hubpb.ServerMessage_Part{Part: part}})
	if len(g.remaining) == 0 || (g.maxResults > 0 && g.ok >= g.maxResults) {
		r.closeGather(g, 0, "max results", true)
	}
}

func (r *Router) closeGather(g *gather, timedOut uint32, reason string, tell bool) {
	if r.gathers[g.id] != g {
		return
	}
	delete(r.gathers, g.id)
	g.timer.Stop()
	for id := range g.remaining {
		p := r.pending[id]
		if p == nil {
			continue
		}
		delete(r.pending, id)
		if !p.handler.unqueue(id) {
			p.handler.cancel(id, reason)
		}
	}
	clear(g.remaining)
	if tell {
		g.sender.out.push(&hubpb.ServerMessage{Message: &hubpb.ServerMessage_End{End: &hubpb.ReplyEnd{
			RequestId: g.id, Parts: g.parts, Failed: g.failed, TimedOut: timedOut,
		}}})
	}
}

// --- streaming ---

type stream struct {
	id              string
	sender, handler *session
	credit          int64
	maxResults      uint32
	timeout         time.Duration
	parts           uint32
	forwarded       bool
	idle, duration  *time.Timer
}

func (st *stream) targetID() string { return st.id + "#1" }

func (st *stream) stopTimers() {
	if st.idle != nil {
		st.idle.Stop()
	}
	if st.duration != nil {
		st.duration.Stop()
	}
}

func credit(req *hubpb.Request) int64 {
	if c := req.GetInitialCredit(); c > 0 {
		return int64(c)
	}
	return 64
}

func (r *Router) startStream(sender *session, req *hubpb.Request) {
	id := req.GetId()
	forQueries := "invalid request: " + req.GetType() + " is a command; streaming is for queries"
	if req.GetKind() == hubpb.RequestKind_COMMAND {
		r.fail(sender, id, hubpb.ErrorCode_INVALID_REQUEST, forQueries)
		return
	}
	owners := r.owners(req.GetType())
	if len(owners) == 0 {
		r.fail(sender, id, hubpb.ErrorCode_NO_HANDLER, noHandler(req.GetType()))
		return
	}
	if slices.ContainsFunc(owners, func(o *session) bool { return o.commands[req.GetType()] }) {
		r.fail(sender, id, hubpb.ErrorCode_INVALID_REQUEST, forQueries)
		return
	}
	if r.refusedAsSubscriptionType(sender, req, owners, "streaming") {
		return
	}
	if r.inFlight(id, id+"#1") {
		r.fail(sender, id, hubpb.ErrorCode_INVALID_REQUEST, duplicateID)
		return
	}
	h := r.pick(req.GetType(), owners)
	st := &stream{id: id, sender: sender, handler: h, credit: credit(req), maxResults: req.GetMaxResults(), timeout: effectiveTimeout(req)}
	r.streams[id] = st
	st.duration = r.after(routerStreamDuration, func() {
		text := fmt.Sprintf("max stream duration (%v) exceeded", routerStreamDuration)
		r.closeStream(st, hubError(id, hubpb.ErrorCode_CANCELLED, text), text)
	})
	r.armIdle(st)
	target := clone(req)
	target.Id, target.InitialCredit, target.MaxResults = st.targetID(), uint32(st.credit), 0
	r.pending[target.Id] = &pending{sender: sender, handler: h, typ: req.GetType(), stream: st}
	if !r.deliverOrQueue(h, target) {
		r.closeStream(st, hubError(id, hubpb.ErrorCode_RESOURCE_EXHAUSTED, "queue of "+h.instance+" is full"), "")
	}
}

// armIdle (re)starts the idle timer of st: no part within its timeout ends it with TIMEOUT.
func (r *Router) armIdle(st *stream) {
	if st.idle != nil {
		st.idle.Stop()
	}
	st.idle = r.after(st.timeout, func() {
		r.closeStream(st, hubError(st.id, hubpb.ErrorCode_TIMEOUT, fmt.Sprintf("no part for %s within %d ms", st.id, st.timeout.Milliseconds())), "idle timeout")
	})
}

// closeStream ends st: the sender gets ReplyEnd{err} unless it cancelled or left (tell false),
// a forwarded target gets Cancel{cancel} when cancel is set.
func (r *Router) closeStream(st *stream, err *hubpb.Error, cancel string) {
	r.endStream(st, err, cancel, true)
}

func (r *Router) endStream(st *stream, err *hubpb.Error, cancel string, tell bool) {
	if r.streams[st.id] != st {
		return
	}
	delete(r.streams, st.id)
	st.stopTimers()
	delete(r.pending, st.targetID())
	st.handler.unqueue(st.targetID())
	if tell {
		st.sender.out.push(&hubpb.ServerMessage{Message: &hubpb.ServerMessage_End{End: &hubpb.ReplyEnd{RequestId: st.id, Parts: st.parts, Error: err}}})
	}
	if cancel != "" && st.forwarded {
		st.handler.cancel(st.targetID(), cancel)
	}
}

func (r *Router) streamOfTarget(id string, h *session) *stream {
	p := r.pending[id]
	if p == nil || p.stream == nil || p.stream.handler != h || r.streams[p.stream.id] != p.stream {
		return nil
	}
	return p.stream
}

func (r *Router) relayPart(h *session, part *hubpb.ReplyPart) {
	id := part.GetRequestId()
	st := r.streamOfTarget(id, h)
	if st == nil {
		if sub := r.subscriptionOfTarget(id, h); sub != nil {
			r.onSubscriptionPart(sub, id, h, part)
		}
		return
	}
	switch {
	case part.GetError() != nil:
		r.closeStream(st, withID(part.GetError(), st.id), "")
	case st.credit <= 0:
		r.closeStream(st, hubError(st.id, hubpb.ErrorCode_INVALID_REQUEST, "part without credit"), "part without credit")
	default:
		st.credit--
		st.parts++
		st.sender.out.push(&hubpb.ServerMessage{Message: &hubpb.ServerMessage_Part{Part: &hubpb.ReplyPart{
			RequestId: st.id, Payload: part.GetPayload(), ResponderService: h.service, ResponderInstance: h.instance, Seq: part.GetSeq(),
		}}})
		if st.credit > 0 {
			r.armIdle(st)
		} else if st.idle != nil { // nothing can flow until the sender grants more
			st.idle.Stop()
			st.idle = nil
		}
		if st.maxResults > 0 && st.parts >= st.maxResults {
			r.closeStream(st, nil, "max results")
		}
	}
}

func (r *Router) relayEnd(h *session, end *hubpb.ReplyEnd) {
	id := end.GetRequestId()
	st := r.streamOfTarget(id, h)
	if st == nil {
		if sub := r.subscriptionOfTarget(id, h); sub != nil {
			r.onSubscriptionEnd(sub, id, h, end)
		}
		return
	}
	var err *hubpb.Error
	if end.GetError() != nil {
		err = withID(end.GetError(), st.id)
	}
	r.closeStream(st, err, "")
}

func (r *Router) relayFlow(sender *session, flow *hubpb.Flow) {
	credits := int64(flow.GetCredits())
	if credits == 0 {
		return
	}
	if sub := r.subs[flow.GetRequestId()]; sub != nil && sub.sender == sender {
		sub.credit += credits // nothing is relayed to the targets
		if sub.initialDone && !r.drainSubscription(sub) {
			r.completeIfDone(sub)
		}
		return
	}
	st := r.streams[flow.GetRequestId()]
	if st == nil || st.sender != sender {
		return
	}
	if st.credit == 0 {
		r.armIdle(st) // the idle clock was paused while nothing could flow
	}
	st.credit += credits
	st.handler.out.push(Flow(st.targetID(), flow.GetCredits()))
}

func (r *Router) onCancel(sender *session, c *hubpb.Cancel) {
	if sub := r.subs[c.GetRequestId()]; sub != nil && sub.sender == sender {
		r.endSubscription(sub, nil, c.GetReason(), false)
		return
	}
	if st := r.streams[c.GetRequestId()]; st != nil && st.sender == sender {
		r.endStream(st, nil, c.GetReason(), false)
	}
}

// --- subscriptions ---

type subTarget struct {
	id string
	s  *session
}

type subscription struct {
	id               string
	sender           *session
	credit           int64
	maxResults       uint32
	initialHandler   *session
	initialForwarded bool
	initialDone      bool
	targets          []subTarget
	parts, updates   uint32
	buffer           []*hubpb.ReplyPart
}

func (sub *subscription) initialID() string { return sub.id + "#0" }

func (sub *subscription) target(id string) *session {
	for _, t := range sub.targets {
		if t.id == id {
			return t.s
		}
	}
	return nil
}

func (sub *subscription) drop(id string) {
	sub.targets = slices.DeleteFunc(sub.targets, func(t subTarget) bool { return t.id == id })
}

func (r *Router) startSubscription(sender *session, req *hubpb.Request) {
	id, typ := req.GetId(), req.GetType()
	forQueries := "invalid request: " + typ + " is a command; subscription is for queries"
	if req.GetKind() == hubpb.RequestKind_COMMAND {
		r.fail(sender, id, hubpb.ErrorCode_INVALID_REQUEST, forQueries)
		return
	}
	owners := r.owners(typ)
	if len(owners) == 0 {
		r.fail(sender, id, hubpb.ErrorCode_NO_HANDLER, noHandler(typ))
		return
	}
	if slices.ContainsFunc(owners, func(o *session) bool { return o.commands[typ] }) {
		r.fail(sender, id, hubpb.ErrorCode_INVALID_REQUEST, forQueries)
		return
	}
	if !slices.ContainsFunc(owners, func(o *session) bool { return o.subscriptions[typ] }) {
		r.fail(sender, id, hubpb.ErrorCode_INVALID_REQUEST, "invalid request: "+typ+
			" is not a subscription type (Register.subscription_query_types); subscription is for subscription types only")
		return
	}
	if r.inFlight(id, id+"#0") {
		r.fail(sender, id, hubpb.ErrorCode_INVALID_REQUEST, duplicateID)
		return
	}
	for _, o := range owners {
		if r.subscriptionTargetsOf(o) >= routerSubscriptions {
			r.fail(sender, id, hubpb.ErrorCode_RESOURCE_EXHAUSTED, fmt.Sprintf(
				"handler instance %s already serves %d subscriptions", o.instance, routerSubscriptions))
			return
		}
	}
	sub := &subscription{id: id, sender: sender, credit: credit(req), maxResults: req.GetMaxResults()}
	sub.initialHandler = r.pick(typ, owners)
	for n, t := range sortedTargets(owners) {
		sub.targets = append(sub.targets, subTarget{id: fmt.Sprintf("%s#%d", id, n+1), s: t})
	}
	r.subs[id] = sub
	// The update targets are written directly: no permit, no queue, before the initial request.
	for _, t := range sub.targets {
		tr := clone(req)
		tr.Id, tr.InitialCredit, tr.MaxResults = t.id, 0, 0
		t.s.out.push(Forward(tr))
	}
	initial := clone(req)
	initial.Id, initial.Mode, initial.InitialCredit, initial.MaxResults = sub.initialID(), hubpb.RequestMode_UNARY, 0, 0
	timeout := effectiveTimeout(req)
	h := sub.initialHandler
	p := &pending{sender: sender, handler: h, typ: typ, sub: sub}
	r.pending[initial.Id] = p
	p.timer = r.after(timeout, func() {
		if r.pending[initial.Id] != p {
			return
		}
		delete(r.pending, initial.Id)
		h.unqueue(initial.Id)
		r.closeSubscription(sub, hubError(id, hubpb.ErrorCode_TIMEOUT, fmt.Sprintf("no reply for %s within %d ms", typ, timeout.Milliseconds())), "initial result failed")
	})
	if !r.deliverOrQueue(h, initial) {
		delete(r.pending, initial.Id)
		p.stopTimer()
		r.closeSubscription(sub, hubError(id, hubpb.ErrorCode_RESOURCE_EXHAUSTED, "queue of "+h.instance+" is full"), "initial result failed")
	}
}

func (r *Router) subscriptionTargetsOf(s *session) int {
	n := 0
	for _, sub := range r.subs {
		for _, t := range sub.targets {
			if t.s == s {
				n++
			}
		}
	}
	return n
}

// subscriptionOfTarget is the open subscription whose update target id h serves, or nil.
func (r *Router) subscriptionOfTarget(id string, h *session) *subscription {
	i := strings.LastIndexByte(id, '#')
	if i < 0 {
		return nil
	}
	sub := r.subs[id[:i]]
	if sub == nil || sub.target(id) != h {
		return nil
	}
	return sub
}

func (r *Router) onSubscriptionInitial(sub *subscription, h *session, reply *hubpb.Reply) {
	if r.subs[sub.id] != sub {
		return
	}
	if e := reply.GetError(); e != nil {
		r.closeSubscription(sub, withID(e, sub.id), "initial result failed")
		return
	}
	sub.initialDone = true
	r.relaySubscriptionPart(sub, &hubpb.ReplyPart{RequestId: sub.id, Payload: reply.GetPayload(),
		ResponderService: h.service, ResponderInstance: h.instance}, false)
	if !r.drainSubscription(sub) {
		r.completeIfDone(sub)
	}
}

func (r *Router) onSubscriptionPart(sub *subscription, id string, h *session, part *hubpb.ReplyPart) {
	if e := part.GetError(); e != nil {
		sub.drop(id) // it failed by itself: no cancel for it
		r.closeSubscription(sub, withID(e, sub.id), "target "+h.instance+" failed")
		return
	}
	relayed := &hubpb.ReplyPart{RequestId: sub.id, Payload: part.GetPayload(), ResponderService: h.service, ResponderInstance: h.instance}
	switch {
	case sub.initialDone && sub.credit > 0:
		r.relaySubscriptionPart(sub, relayed, true)
		if sub.maxResults > 0 && sub.updates >= sub.maxResults {
			r.closeSubscription(sub, nil, "max results")
		}
	case len(sub.buffer) >= routerSubscriberBuffer:
		r.closeSubscription(sub, hubError(sub.id, hubpb.ErrorCode_RESOURCE_EXHAUSTED,
			fmt.Sprintf("subscriber buffer (%d) exceeded", routerSubscriberBuffer)), "subscriber buffer exceeded")
	default:
		sub.buffer = append(sub.buffer, relayed)
	}
}

func (r *Router) onSubscriptionEnd(sub *subscription, id string, h *session, end *hubpb.ReplyEnd) {
	sub.drop(id)
	if e := end.GetError(); e != nil {
		r.closeSubscription(sub, withID(e, sub.id), "target "+h.instance+" failed")
		return
	}
	r.completeIfDone(sub)
}

func (r *Router) relaySubscriptionPart(sub *subscription, part *hubpb.ReplyPart, update bool) {
	sub.credit--
	sub.parts++
	if update {
		sub.updates++
	}
	part.Seq = uint64(sub.parts)
	sub.sender.out.push(&hubpb.ServerMessage{Message: &hubpb.ServerMessage_Part{Part: part}})
}

// drainSubscription relays buffered updates while the credit allows; true when max_results ended
// the subscription.
func (r *Router) drainSubscription(sub *subscription) bool {
	for sub.credit > 0 && len(sub.buffer) > 0 {
		next := sub.buffer[0]
		sub.buffer = sub.buffer[1:]
		r.relaySubscriptionPart(sub, next, true)
		if sub.maxResults > 0 && sub.updates >= sub.maxResults {
			r.closeSubscription(sub, nil, "max results")
			return true
		}
	}
	return false
}

func (r *Router) completeIfDone(sub *subscription) {
	if len(sub.targets) == 0 && sub.initialDone && len(sub.buffer) == 0 {
		r.closeSubscription(sub, nil, "")
	}
}

func (r *Router) closeSubscription(sub *subscription, err *hubpb.Error, cancel string) {
	r.endSubscription(sub, err, cancel, true)
}

// endSubscription ends sub: a pending initial request leaves (cancelled when forwarded and
// cancel is set), the sender gets ReplyEnd{err} unless tell is false, and every remaining target
// gets Cancel{cancel} when cancel is set.
func (r *Router) endSubscription(sub *subscription, err *hubpb.Error, cancel string, tell bool) {
	if r.subs[sub.id] != sub {
		return
	}
	delete(r.subs, sub.id)
	if p := r.pending[sub.initialID()]; p != nil {
		delete(r.pending, sub.initialID())
		p.stopTimer()
		sub.initialHandler.unqueue(sub.initialID())
		if cancel != "" && sub.initialForwarded {
			sub.initialHandler.cancel(sub.initialID(), cancel)
		}
	}
	if tell {
		sub.sender.out.push(&hubpb.ServerMessage{Message: &hubpb.ServerMessage_End{End: &hubpb.ReplyEnd{RequestId: sub.id, Parts: sub.parts, Error: err}}})
	}
	if cancel != "" {
		for _, t := range sub.targets {
			t.s.cancel(t.id, cancel)
		}
	}
	sub.targets, sub.buffer = nil, nil
}

// --- a stream that ends ---

// leave forgets s: what it served fails, what it sent ends. Called with r.mu held; a second call
// does nothing.
func (r *Router) leave(s *session) {
	if s.gone {
		return
	}
	s.gone, s.registered = true, false
	r.sessions = slices.DeleteFunc(r.sessions, func(o *session) bool { return o == s })
	r.cat.strip(s)
	s.queue = nil
	s.out.close()
	disconnected := func(id string) *hubpb.Error {
		return hubError(id, hubpb.ErrorCode_HANDLER_DISCONNECTED, "handler "+s.instance+" disconnected")
	}
	for _, g := range r.gathers {
		if g.sender == s {
			r.closeGather(g, uint32(len(g.remaining)), "sender disconnected", false)
		}
	}
	for _, st := range r.streams {
		switch {
		case st.handler == s:
			r.closeStream(st, disconnected(st.id), "")
		case st.sender == s:
			r.endStream(st, nil, "sender disconnected", false)
		}
	}
	for _, sub := range r.subs {
		if sub.sender == s {
			r.endSubscription(sub, nil, "sender disconnected", false)
		}
	}
	for _, p := range r.pending {
		if p.sub != nil && p.handler == s {
			r.closeSubscription(p.sub, disconnected(p.sub.id), "initial result failed")
		}
	}
	for _, sub := range r.subs {
		n := len(sub.targets)
		sub.targets = slices.DeleteFunc(sub.targets, func(t subTarget) bool { return t.s == s })
		if n > 0 && len(sub.targets) == 0 {
			r.closeSubscription(sub, disconnected(sub.id), "target "+s.instance+" disconnected")
		}
	}
	for id, p := range r.pending {
		if p.handler != s && p.sender != s {
			continue
		}
		delete(r.pending, id)
		p.stopTimer()
		switch {
		case p.gather != nil:
			if p.handler == s {
				r.answered(p.gather, id, s, nil, disconnected(""))
			}
		case p.handler == s && p.sender != s:
			r.fail(p.sender, id, hubpb.ErrorCode_HANDLER_DISCONNECTED, "handler "+s.instance+" disconnected")
		}
	}
	for id, w := range r.controls {
		if w.s == s {
			delete(r.controls, id)
			close(w.left)
		}
	}
}
