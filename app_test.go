package snodra

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/snodra/snodra-messaging-go/internal/fakehub"
)

func TestRunReturnsNilOnCancel(t *testing.T) {
	hub := fakehub.Start(t)
	app := newApp(t, HubAddress(hub.Addr()))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- app.Run(ctx) }()
	s := hub.Next(t)
	s.RecvRegister(t)
	s.Ack(t, fakehub.Ack("hub-1"))
	is(t, app.Ready(ctxWithin(t, time.Second)), nil)
	cancel()
	r := s.RecvRegister(t)
	is(t, len(r.GetCommandTypes())+len(r.GetQueryTypes())+len(r.GetSharedQueryTypes()), 0)
	s.HalfClosed(t, time.Second)
	select {
	case err := <-done:
		is(t, err, nil)
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
	}
}

func TestNewRefusesBadSettings(t *testing.T) {
	const hub = "127.0.0.1:7000"
	refused := func(want string, opts ...Option) {
		t.Helper()
		_, err := New(opts...)
		if err == nil {
			t.Fatalf("New accepted settings that should fail with %q", want)
		}
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q does not mention %q", err, want)
		}
	}
	refused("SNODRA_SERVICE_NAME", HubAddress(hub))
	refused("MaxConcurrentHandlers", ServiceName("orders-service"), HubAddress(hub), MaxConcurrentHandlers(0))
	refused("ReconnectBackoff", ServiceName("orders-service"), HubAddress(hub), ReconnectBackoff(0, time.Second))
	refused("ReconnectBackoff", ServiceName("orders-service"), HubAddress(hub), ReconnectBackoff(2*s, time.Second))
	refused("SNODRA_SERVER_ADDRESS", ServiceName("orders-service"))
	refused("SNODRA_SERVER_ADDRESS", ServiceName("orders-service"), HubAddress(""))
	refused("SNODRA_SERVER_ADDRESS", ServiceName("orders-service"), HubAddress("no-port"))
	refused("Instance", ServiceName("orders-service"), HubAddress(hub), InstanceID(""))
}

// Any reconnect backoff with 0 < min <= max is accepted: a maximum above the specification's 5 s
// is not refused, and a refusal's wait is not floored at 1 s (SG-16).
func TestABackoffOutsideTheSpecificationIsAccepted(t *testing.T) {
	app, err := New(ServiceName("orders-service"), HubAddress("127.0.0.1:7000"), ReconnectBackoff(1*s, 60*s))
	is(t, err, nil)
	is(t, app.cfg.timings.backoffMax, 60*s)
	t.Setenv("SNODRA_SERVICE_NAME", "orders-service")
	t.Setenv("SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS", "50")
	t.Setenv("SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS", "100")
	app, err = New(FromEnv(), HubAddress("127.0.0.1:7000"))
	is(t, err, nil)
	is(t, app.cfg.timings.backoffMax, 100*ms)
}

func TestASecondShutdownReturnsTheFirstResult(t *testing.T) {
	hub := fakehub.Start(t)
	app := startApp(t, HubAddress(hub.Addr()))
	s := hub.Next(t)
	s.RecvRegister(t)
	s.Ack(t, fakehub.Ack("hub-1"))
	is(t, app.Ready(ctxWithin(t, time.Second)), nil)
	first := app.Shutdown(ctxWithin(t, 20*ms)) // shorter than the 100 ms deregister wait
	is(t, errors.Is(first, context.DeadlineExceeded), true)
	second := app.Shutdown(ctxWithin(t, 5*time.Second))
	is(t, errors.Is(second, context.DeadlineExceeded), true)
}

func TestRunReportsAFailedShutdown(t *testing.T) {
	hub := fakehub.Start(t)
	app := newApp(t, HubAddress(hub.Addr()))
	done := make(chan error, 1)
	go func() { done <- app.Run(context.Background()) }()
	s := hub.Next(t)
	s.RecvRegister(t)
	s.Ack(t, fakehub.Ack("hub-1"))
	is(t, app.Ready(ctxWithin(t, time.Second)), nil)
	is(t, errors.Is(app.Shutdown(ctxWithin(t, 20*ms)), context.DeadlineExceeded), true)
	select {
	case err := <-done:
		is(t, errors.Is(err, context.DeadlineExceeded), true) // not a clean stop
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
	}
}

func TestNewDefaults(t *testing.T) {
	app, err := New(ServiceName("orders-service"), HubAddress("static://hub-1:7000", "hub-2:7000", "hub-1:7000"))
	is(t, err, nil)
	is(t, len(app.cfg.instance), 36) // a fresh UUID
	is(t, strings.Join(app.cfg.hubs, ","), "hub-1:7000,hub-2:7000")
	is(t, app.cfg.maxConcurrent, 256)
	is(t, app.cfg.loadFactor, uint32(100))
	other, err := New(ServiceName("orders-service"), HubAddress("hub-1:7000"))
	is(t, err, nil)
	is(t, other.cfg.instance != app.cfg.instance, true)
}

func TestStartTwiceAndAfterShutdownIsRefused(t *testing.T) {
	hub := fakehub.Start(t)
	app := startApp(t, HubAddress(hub.Addr()))
	is(t, app.Start(context.Background()) != nil, true)
	is(t, app.Shutdown(ctxWithin(t, 5*time.Second)), nil)
	is(t, app.Shutdown(ctxWithin(t, 5*time.Second)), nil) // a second Shutdown is a no-op
	is(t, app.Start(context.Background()) != nil, true)
	is(t, app.Ready(ctxWithin(t, time.Second)) != nil, true) // never ready, and not waiting for it
}

func TestReadyWaitsForEveryHub(t *testing.T) {
	fast, slow := fakehub.Start(t), fakehub.Start(t)
	app := startApp(t, HubAddress(fast.Addr(), slow.Addr()))
	fs := fast.Next(t)
	fs.RecvRegister(t)
	fs.Ack(t, fakehub.Ack("hub-1"))
	ss := slow.Next(t)
	ss.RecvRegister(t)
	ready := make(chan error, 1)
	go func() { ready <- app.Ready(ctxWithin(t, 5*time.Second)) }()
	// One hub acknowledged is not ready yet.
	select {
	case err := <-ready:
		t.Fatalf("Ready returned %v with one hub of two acknowledged", err)
	case <-time.After(200 * ms):
	}
	ss.Ack(t, fakehub.Ack("hub-2"))
	is(t, receive(t, ready), nil)

	// A context that ends first is its error.
	alone := fakehub.Start(t)
	waiting := startApp(t, HubAddress(alone.Addr()))
	alone.Next(t).RecvRegister(t)
	ctx, cancel := context.WithTimeout(context.Background(), 100*ms)
	defer cancel()
	is(t, errors.Is(waiting.Ready(ctx), context.DeadlineExceeded), true)
}

func TestARefusalEndsTheWait(t *testing.T) {
	accepting, refusing := fakehub.Start(t), fakehub.Start(t)
	app := startApp(t, HubAddress(accepting.Addr(), refusing.Addr()))
	as := accepting.Next(t)
	as.RecvRegister(t)
	as.Ack(t, fakehub.Ack("hub-1"))
	rs := refusing.Next(t)
	rs.RecvRegister(t)
	ready := make(chan error, 1)
	start := time.Now()
	go func() { ready <- app.Ready(ctxWithin(t, 5*time.Second)) }()
	rs.Close(codes.AlreadyExists, "type orders.PlaceOrder is owned by billing-service")
	err := receive(t, ready)
	if time.Since(start) > 2*time.Second {
		t.Fatalf("the refusal ended the wait after %v", time.Since(start))
	}
	var rejected *RegistrationRejectedError
	if !errors.As(err, &rejected) {
		t.Fatalf("Ready returned %v, want a RegistrationRejectedError", err)
	}
	is(t, rejected.Rejection.Code, "ALREADY_EXISTS")
	is(t, rejected.Rejection.Hub, refusing.Addr()) // no hub id known yet
	is(t, rejected.Rejection.Message, "type orders.PlaceOrder is owned by billing-service")
	if !strings.Contains(err.Error(), "ALREADY_EXISTS") || !strings.Contains(err.Error(), refusing.Addr()) {
		t.Fatalf("the error says %q", err)
	}
	// Once the hub accepts it, the refusal no longer ends a wait.
	rs2 := refusing.Next(t)
	rs2.RecvRegister(t)
	rs2.Ack(t, fakehub.Ack("hub-2"))
	awaitHubs(t, app, 2)
	is(t, app.Ready(ctxWithin(t, time.Second)), nil)
}

// The error names the hub by its address, also once its id is known (Rejection.Hub is the id).
func TestTheWaitErrorNamesTheHubByItsAddress(t *testing.T) {
	hub := fakehub.Start(t)
	app := startApp(t, HubAddress(hub.Addr()))
	s := hub.Next(t)
	s.RecvRegister(t)
	s.Ack(t, fakehub.Ack("hub-7"))
	awaitHubs(t, app, 1)
	s.Close(codes.AlreadyExists, "type orders.PlaceOrder is owned by billing-service")
	var rejected *RegistrationRejectedError
	deadline := time.Now().Add(2 * time.Second)
	for {
		err := app.Ready(ctxWithin(t, 50*ms))
		if errors.As(err, &rejected) || time.Now().After(deadline) {
			break
		}
	}
	if rejected == nil {
		t.Fatal("Ready did not end with the refusal")
	}
	is(t, rejected.Rejection.Hub, "hub-7")
	is(t, rejected.Error(), "snodra: hub "+hub.Addr()+" rejected the registration of orders-service (i-1): "+
		"ALREADY_EXISTS (type orders.PlaceOrder is owned by billing-service)")
}

// A Ready after Shutdown is the shutdown's error, also when every hub had acknowledged.
func TestReadyAfterShutdownIsTheShutdownError(t *testing.T) {
	hub := fakehub.Start(t)
	app := startApp(t, HubAddress(hub.Addr()))
	s := hub.Next(t)
	s.RecvRegister(t)
	s.Ack(t, fakehub.Ack("hub-1"))
	is(t, app.Ready(ctxWithin(t, time.Second)), nil)
	done := make(chan error, 1)
	go func() { done <- app.Shutdown(ctxWithin(t, 5*time.Second)) }()
	s.RecvRegister(t) // the empty Register: the shutdown began
	is(t, errors.Is(app.Ready(ctxWithin(t, time.Second)), errShutDown), true)
	s.Close(codes.OK, "")
	is(t, <-done, nil)
	is(t, errors.Is(app.Ready(ctxWithin(t, time.Second)), errShutDown), true)
}

func TestHandlersInFlightAndTheIdleWait(t *testing.T) {
	hub := fakehub.Start(t)
	release := make(chan struct{})
	running := make(chan struct{}, 1)
	app, s := serving(t, hub, func(app *App) {
		is(t, CommandHandler(app, func(context.Context, PlaceOrder) (Empty, error) {
			running <- struct{}{}
			<-release
			return Empty{}, nil
		}), nil)
	})
	is(t, app.HandlersInFlight(), 0)
	is(t, app.AwaitHandlersIdle(ctxWithin(t, time.Second)), nil)
	s.Send(t, command("r-1", "orders.PlaceOrder", `{}`))
	receive(t, running)
	is(t, app.HandlersInFlight(), 1)
	ctx, cancel := context.WithTimeout(context.Background(), 100*ms)
	defer cancel()
	is(t, errors.Is(app.AwaitHandlersIdle(ctx), context.DeadlineExceeded), true)
	idle := make(chan error, 1)
	go func() { idle <- app.AwaitHandlersIdle(ctxWithin(t, 5*time.Second)) }()
	close(release)
	is(t, receive(t, idle), nil)
	is(t, app.HandlersInFlight(), 0)
	nextReply(t, s)
}
