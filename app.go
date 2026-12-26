package snodra

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/snodra/snodra-messaging-go/internal/hubpb"
)

// runShutdownBudget bounds the Shutdown that Run does when its context ends.
const runShutdownBudget = 15 * time.Second

// killGrace bounds the wait for the connections' goroutines after they were stopped hard.
const killGrace = 50 * time.Millisecond

// eventsStopBudget bounds the shutdown's wait for the relay, the consumers and the store's
// background work before the hub's own steps begin.
const eventsStopBudget = 5 * time.Second

var (
	errShutDown       = errors.New("snodra: the app is shut down")
	errAlreadyStarted = errors.New("snodra: the app is already started")
)

// App is one instance of a service on the hubs: it registers with every configured hub,
// keeps the streams alive and reconnects them until [App.Shutdown].
type App struct {
	cfg config
	log *slog.Logger

	// skipped remembers the (processor, type, version) whose first skip was logged at info.
	skipped skippedVersions
	// ingressSkipped limits the log of the events from outside skipped for their version.
	ingressSkipped skipLimiter
	// sourcesStopped are the external sources a panic stopped (StoppedSources).
	sourcesMu      sync.Mutex
	sourcesStopped map[string]struct{}

	stopped  chan struct{} // closed when Shutdown begins
	closed   chan struct{} // closed when Shutdown has finished
	killed   chan struct{} // closed to stop every connection at once
	killOnce sync.Once

	// handlerCtx is the base context of every handler; cancelled at the hard stop.
	handlerCtx     context.Context
	cancelHandlers context.CancelFunc
	slots          chan struct{} // MaxConcurrentHandlers handlers at once
	inflight       *inflight     // requests being served
	// handlers by type, written before Start only; commandTypes, queryTypes,
	// sharedQueryTypes and subscriptionTypes are their names, sorted, fixed by Start.
	handlers                                   map[string]*handler
	commandTypes, queryTypes, sharedQueryTypes []string
	subscriptionTypes                          []string // of query_types or shared_query_types
	// contracts and eventContracts are the contract of each handled type and of each consumed
	// event type, sorted by type, fixed by Start (see contracts.go).
	contracts      []*hubpb.MessageContract
	eventContracts []*hubpb.EventContract
	// eventHandlers are the event handlers by processor and event type, processors are their
	// processors with their subscriptions, and resetHandlers are the reset handlers by
	// processor, all fixed by Start.
	eventHandlers map[string]map[string][]*eventHandler
	processors    []*processor
	resetHandlers map[string][]*resetHandler
	// sagas are the registered saga types by name, fixed by Start; sagaRuntime is their stage 2.
	sagaTypes   []*sagaTypeRuntime
	sagaByName  map[string]*sagaTypeRuntime
	sagaRuntime *sagaRuntime
	// now is the application's clock: what the library stamps the times it sets itself with,
	// and what a store implementing StoreLifecycle gets.
	now       func() time.Time
	outboxSeq atomic.Int64
	// externalLease is an idempotent call's lease (ExternalCallsLease), which also bounds each of
	// its record's writes; a test shortens it.
	externalLease time.Duration
	// deadLetterKick asks the dead-letter sampler to look before its next tick.
	deadLetterKick chan struct{}
	// adminLocks are the dead letters and saga failures being retried or discarded on this
	// instance, by the hub's control or the service's own code; hubLockWait is the most the hub's
	// control waits for one (hubLetterLockWait; a test shortens it).
	adminLocks  keyLocks
	hubLockWait time.Duration
	// control answers the hub's processor controls, one at a time per processor, off the read
	// loop.
	control *controlPlane
	// Background work: the relay, the consumers and the message store's own work. bgDone is
	// closed once every one of them returned; nil before Start.
	bgCtx       context.Context
	bgCancel    context.CancelFunc
	bgDone      chan struct{}
	bgWait      sync.WaitGroup
	calls       *pendingCalls    // the sent requests awaiting their answer
	running     *runningRequests // the forwarded requests being served, for the hub's Cancel
	subs        *servedSubscriptions
	identity    *identityResolver
	tokens      *tokenProvider // the access tokens towards the hubs; nil without JWT
	tel         *telemetry     // what the library reports; never nil
	notices     *noticeLane    // the hub notices' callbacks
	gaugesEnded atomic.Bool    // Shutdown finished: the gauges read zeros
	certMu      sync.Mutex
	certSeen    map[string]struct{} // the client certificates any hub presented, for the rotation count
	certCurrent *clientIdentity     // the newest client certificate presented (at first, the one New read)
	// certRotations and refreshesSent count the rotations and the credentials refreshes written
	// since New, for AuthStatus.
	certRotations atomic.Uint64
	refreshesSent atomic.Uint64

	// outboxCount is the relay's last count of the outbox, and processorGauges the processors'
	// last sample, for the gauges (only with an Instrumentation).
	outboxCount     outboxCount
	processorGauges atomic.Pointer[[]ProcessorGauges]
	// sagaCount is the sagas' last count in the store, for the saga gauges (only for a
	// SagaCounter asking for them).
	sagaCount sagaCount

	drainMu    sync.Mutex
	drainUntil time.Time // when the shutdown's handler drain ends; zero before it

	mu        sync.Mutex
	started   bool
	stopping  bool
	stopErr   error // the first Shutdown's result, returned by every later one
	pool      *pool
	rejection *Rejection
	regErrs   []error // every registration error, returned by Start
}

// Rejection is a hub's refusal of the instance's Register: the hub closed the stream with
// ALREADY_EXISTS (a type another service owns), INVALID_ARGUMENT, FAILED_PRECONDITION (a
// contract that is live with a different schema), UNAUTHENTICATED or PERMISSION_DENIED instead
// of acknowledging it. The instance keeps running and retries at its backoff cap. A refusal is
// not cleared when a hub accepts the Register later. With [JWT], a failure to get an access token
// is not a hub's refusal: [App.Ready] returns it for the connection that could open no stream
// (Code UNAUTHENTICATED, a Message that names the access token), [App.AuthStatus] shows it, and
// [App.Rejection] does not keep it.
type Rejection struct {
	// Hub is the hub's id (RegisterAck.hub_id) once that hub acknowledged a registration of this
	// connection, else its address (host:port): a refused Register carries no hub id.
	Hub string
	// Code is the gRPC status in upper snake case: "ALREADY_EXISTS", "INVALID_ARGUMENT",
	// "FAILED_PRECONDITION", "UNAUTHENTICATED" or "PERMISSION_DENIED".
	Code string
	// Message is the hub's reason, for example "type orders.PlaceOrder is owned by billing-service".
	Message string
	// At is when the refusal arrived.
	At time.Time
}

// New builds an App from opts; it connects to nothing before [App.Start]. It fails on missing
// or invalid settings (no service name, no hub, ...).
func New(opts ...Option) (*App, error) {
	cfg := defaultConfig()
	for _, o := range opts {
		if o == nil {
			continue
		}
		if err := o(&cfg); err != nil {
			return nil, err
		}
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	hctx, cancel := context.WithCancel(context.Background())
	log := cfg.logger.With("service", cfg.service, "instance", cfg.instance)
	var tokens *tokenProvider
	if cfg.tokenSource != nil {
		tokens = newTokenProvider(cfg.tokenSource, log, cfg.timings.tokenFetchWait)
	}
	tel := newTelemetry(cfg.telemetry, log)
	if cc, ok := cfg.tokenSource.(*clientCredentials); ok {
		cc.observe = tel.tokenFetched // the copy the options made for this App
	}
	app := &App{
		tel:            tel,
		cfg:            cfg,
		log:            log,
		stopped:        make(chan struct{}),
		closed:         make(chan struct{}),
		killed:         make(chan struct{}),
		handlerCtx:     hctx,
		cancelHandlers: cancel,
		slots:          make(chan struct{}, cfg.maxConcurrent),
		inflight:       newInflight(),
		handlers:       map[string]*handler{},
		eventHandlers:  map[string]map[string][]*eventHandler{},
		resetHandlers:  map[string][]*resetHandler{},
		sagaByName:     map[string]*sagaTypeRuntime{},
		now:            time.Now,
		externalLease:  cfg.events.externalLease,
		hubLockWait:    hubLetterLockWait,
		calls:          newPendingCalls(),
		running:        newRunningRequests(),
		subs:           newServedSubscriptions(cfg.maxSubscriptions, log),
		identity:       newIdentityResolver(cfg, log),
		tokens:         tokens,
		deadLetterKick: make(chan struct{}, 1),
		certCurrent:    cfg.certAtNew,
		notices:        newNoticeLane(cfg.noticeCallbacks, log),
	}
	app.control = newControlPlane(app)
	return app, nil
}

// Start opens a connection to every hub and returns at once; each connection registers and
// reconnects on its own until [App.Shutdown]. Handlers can no longer be registered after it.
// [App.Ready] waits until every hub acknowledged the registration. When a registration failed,
// Start returns every registration error, joined, and starts nothing. With HubEnabled(false) it opens
// no connection.
//
// ctx is checked on entry and bounds the message store's schema preparation when the store
// implements [StoreLifecycle]; it does not bound the app, and cancelling it later stops nothing.
// [App.Shutdown] stops the app; [App.Run] serves until its own context ends.
func (a *App) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := a.start(ctx); err != nil {
		return err
	}
	a.tel.observeGauges(a.gauges) // no lock held: the implementation may read at once
	return nil
}

// start is Start's work under the app's lock.
func (a *App) start(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	switch {
	case a.stopping:
		return errShutDown
	case a.started:
		return errAlreadyStarted
	}
	if err := a.registrationError(); err != nil {
		return err
	}
	if err := a.checkEventStartup(); err != nil {
		return err
	}
	a.freezeTypes()
	if len(a.sagaTypes) > 0 {
		a.sagaRuntime = newSagaRuntime(a)
	}
	if err := a.prepareStore(ctx); err != nil {
		return err
	}
	if err := a.probeProcessorPorts(ctx); err != nil {
		return err
	}
	if len(a.sagaTypes) > 0 {
		// The read probe comes after the schema is prepared or checked: SQL and MongoDB
		// initialize their saga tables there, and a query before that would fail for the wrong
		// reason.
		if err := a.probeSagaPorts(ctx); err != nil {
			return err
		}
	}
	if idempotent := a.firstIdempotentHandler(); idempotent != "" {
		if err := a.probeExternalCalls(ctx, idempotent); err != nil {
			return err
		}
	}
	a.started = true
	a.warnPlainTextCredential()
	a.warnMemoryStores()
	if !a.cfg.withoutHubs {
		a.pool = newPool(a)
		a.pool.start(a)
	}
	a.startBackground()
	return nil
}

// warnMemoryStores says once, at startup, that the in-memory stores lose everything when the
// process ends: they are for tests and local runs, not production.
func (a *App) warnMemoryStores() {
	if _, ok := a.cfg.store.(*MemoryMessageStore); ok {
		a.log.Warn("the in-memory message store is not durable: everything it holds is gone when the process ends; use a database add-on in production")
	}
	if _, ok := a.cfg.eventStore.(*MemoryEventStore); ok {
		a.log.Warn("the in-memory event store is not durable: everything it holds is gone when the process ends; use an event-store add-on in production")
	}
}

// checkEventStartup refuses event handlers, sagas and idempotent handlers without the stores they
// need, naming the missing add-on and the first handler in a stable order. Plain commands, queries
// and subscription queries need neither store. A service that only publishes is not visible here (a
// builder cannot know that a service publishes): its first [Publish] fails naming the missing
// add-on.
func (a *App) checkEventStartup() error {
	if err := a.checkResetStartup(); err != nil {
		return err
	}
	idempotent := a.firstIdempotentHandler()
	if len(a.eventHandlers) == 0 && len(a.sagaTypes) == 0 && idempotent == "" {
		return nil
	}
	names := make([]string, 0, len(a.eventHandlers))
	for name := range a.eventHandlers {
		names = append(names, name)
	}
	slices.Sort(names)
	first := ""
	for _, name := range names {
		for typ := range a.eventHandlers[name] {
			if first == "" || typ < first {
				first = typ
			}
		}
	}
	if a.cfg.store == nil {
		what := "the saga"
		switch {
		case first != "":
			what = "the event handler for " + first
		case idempotent != "":
			what = "the idempotent " + idempotent
		}
		return fmt.Errorf("snodra: %s needs a message store: set one with WithStore "+
			"(WithStore(snodra.NewMemoryMessageStore()) runs the in-memory one, not durable: tests and local runs)", what)
	}
	if (len(a.eventHandlers) > 0 || len(a.sagaTypes) > 0) && a.cfg.eventStore == nil {
		what := "the event handler for " + first
		if len(a.eventHandlers) == 0 {
			what = "the saga"
		}
		return fmt.Errorf("snodra: %s needs an event store: set one with WithEventStore "+
			"(WithEventStore(snodra.NewMemoryEventStore()) runs the in-memory one, not durable: tests and local runs)", what)
	}
	if idempotent != "" {
		if err := a.checkExternalCallPort(idempotent); err != nil {
			return err
		}
	}
	if len(a.sagaTypes) > 0 {
		if err := a.checkSagaPorts(); err != nil {
			return err
		}
	}
	return nil
}

// checkExternalCallPort refuses a message store without the external-call port, naming it; it
// touches no table, so it can run before the schema is prepared.
func (a *App) checkExternalCallPort(handler string) error {
	if isNilValue(a.cfg.store.ExternalCalls()) {
		return fmt.Errorf("snodra: the idempotent %s needs the message store's external calls port, and %s does not provide it",
			handler, a.cfg.store.Name())
	}
	return nil
}

// probeExternalCalls is the read probe after the schema is ready: a store whose port answers
// ErrUnsupported is refused at startup, naming the port, instead of at the first command. The read
// only proves the port exists and is readable; the official add-ons' L4 store kit exercises every
// ExternalCallStore operation, so Start does not write a probe record.
func (a *App) probeExternalCalls(ctx context.Context, handler string) error {
	calls := a.cfg.store.ExternalCalls()
	if isNilValue(calls) {
		return fmt.Errorf("snodra: the idempotent %s needs the message store's external calls port, and %s does not provide it",
			handler, a.cfg.store.Name())
	}
	if _, err := calls.Find(ctx, "snodra:startup-probe"); err != nil {
		if errors.Is(err, ErrUnsupported) {
			return fmt.Errorf("snodra: the idempotent %s needs the message store's external calls port, and %s does not provide it: %w",
				handler, a.cfg.store.Name(), err)
		}
		return fmt.Errorf("snodra: the idempotent %s could not probe the message store's external calls: %w",
			handler, err)
	}
	return nil
}

// isNilValue reports v == nil or an interface holding a typed nil pointer/map/slice/func/channel,
// so a store that returns a typed nil port is refused at startup instead of panicking at the first
// command.
func isNilValue(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	}
	return false
}

// checkSagaPorts refuses a message store that does not provide one of the saga ports, naming the
// port; it touches no table, so it can run before the schema is prepared.
func (a *App) checkSagaPorts() error {
	sagas := a.cfg.store.Sagas()
	for _, port := range []struct {
		name string
		ok   bool
	}{
		{"saga repository", !isNilValue(sagas.Sagas)},
		{"saga dispatch", !isNilValue(sagas.Dispatch)},
		{"saga deadlines", !isNilValue(sagas.Deadlines)},
		{"saga failures", !isNilValue(sagas.Failures)},
		{"saga markers", !isNilValue(sagas.Markers)},
	} {
		if !port.ok {
			return fmt.Errorf("snodra: the saga needs the message store's %s port, and %s does not provide it",
				port.name, a.cfg.store.Name())
		}
	}
	return nil
}

// startupProbe is the processor name the startup's port probes read: no processor has it (its
// name is not valid), so a probe never stands in for a processor's own read.
const startupProbe = "snodra:startup-probe"

// probeProcessorPorts refuses, at startup, a message store that lacks a port the processors need:
// the processor control always, and the dead letters in dead-letter mode collection. A missing
// port (nil) or one that answers ErrUnsupported fails the startup naming the port and the store;
// the library never falls back to running unpaused or to logging what it should park. See
// https://snodra.damoreira.com/docs/library-authors/writing-a-library/#processor-rules-at-startup.
func (a *App) probeProcessorPorts(ctx context.Context) error {
	if len(a.processors) == 0 || a.cfg.store == nil {
		return nil
	}
	missing := func(port, why string, err error) error {
		message := fmt.Sprintf("snodra: the message store %s has no %s port; %s: use a store that has it",
			a.cfg.store.Name(), port, why)
		if err != nil {
			return fmt.Errorf("%s: %w", message, err)
		}
		return errors.New(message)
	}
	const controlWhy = "the event processors' pause, resume and reset need it"
	control := a.cfg.store.Control()
	if isNilValue(control) {
		return missing("processor-control", controlWhy, nil)
	}
	if _, err := control.Get(ctx, startupProbe); errors.Is(err, ErrUnsupported) {
		return missing("processor-control", controlWhy, err)
	}
	if a.cfg.events.deadLetterMode != DeadLetterModeCollection {
		return nil
	}
	const deadWhy = "dead-letter mode collection parks what a processor cannot handle in it"
	letters := a.cfg.store.DeadLetters()
	if isNilValue(letters) {
		return missing("dead-letter", deadWhy, nil)
	}
	if _, err := letters.Count(ctx, startupProbe); errors.Is(err, ErrUnsupported) {
		return missing("dead-letter", deadWhy, err)
	}
	return nil
}

// probeSagaPorts checks the saga ports once the schema is ready: a store whose methods answer
// ErrUnsupported reports the missing port here, naming it, instead of failing in the consumer.
func (a *App) probeSagaPorts(ctx context.Context) error {
	if err := a.checkSagaPorts(); err != nil {
		return err
	}
	if _, err := a.cfg.store.Sagas().Markers.Exists(ctx, "saga:startup-probe"); err != nil {
		if errors.Is(err, ErrUnsupported) {
			return fmt.Errorf("snodra: the saga needs the message store's saga markers port, and %s does not provide it: %w",
				a.cfg.store.Name(), err)
		}
		return fmt.Errorf("snodra: the saga stage could not probe the message store's saga markers: %w", err)
	}
	return nil
}

// prepareStore hands the message store the application's clock and prepares or checks its schema,
// when it implements StoreLifecycle.
func (a *App) prepareStore(ctx context.Context) error {
	if a.cfg.store == nil {
		return nil
	}
	lifecycle, ok := a.cfg.store.(StoreLifecycle)
	if !ok {
		return nil
	}
	lifecycle.UseClock(a.now)
	var err error
	if a.cfg.events.storeInitSchema {
		err = lifecycle.InitSchema(ctx, &Config{Service: a.cfg.service, EventsSource: a.cfg.events.source})
	} else {
		err = lifecycle.CheckSchema(ctx)
	}
	if err != nil {
		what := "prepare its schema"
		if !a.cfg.events.storeInitSchema {
			what = "check its schema"
		}
		return fmt.Errorf("snodra: the message store %s could not %s: %w", a.cfg.store.Name(), what, err)
	}
	return nil
}

// startBackground starts what runs beside the hub connections until Shutdown: the message store's
// own work, one outbox relay, one consumer per processor with event handlers, and one reader per
// external source (which needs no event store).
func (a *App) startBackground() {
	if a.cfg.store == nil {
		return
	}
	settings := a.cfg.events
	a.bgCtx, a.bgCancel = context.WithCancel(context.Background())
	a.bgDone = make(chan struct{})
	if lifecycle, ok := a.cfg.store.(StoreLifecycle); ok {
		a.background("the message store's background work", func(ctx context.Context) error {
			return lifecycle.Background(ctx)
		})
	}
	a.startSources()
	if a.cfg.eventStore != nil {
		if settings.consumerEnabled {
			// The control poller reads first: a persisted pause must reach the consumer before it
			// subscribes, and the consumers wait for the first read.
			a.control.start(a.bgCtx)
			a.background("the processor control poller", a.pollProcessorControl)
			a.background("the dead-letter sampler", a.deadLetterSampler)
			if a.tel.enabled() {
				a.background("the processor gauges sampler", a.processorGaugesSampler)
			}
		}
		if settings.outboxEnabled {
			relay := newOutboxRelay(a)
			a.background("the outbox relay", func(ctx context.Context) error {
				relay.run(ctx)
				return nil
			})
		}
		if len(a.sagaTypes) > 0 {
			relay := newSagaRelay(a)
			a.background("the saga dispatch relay", func(ctx context.Context) error {
				relay.run(ctx)
				return nil
			})
			scheduler := newDeadlineScheduler(a)
			a.background("the saga deadline scheduler", func(ctx context.Context) error {
				scheduler.run(ctx)
				return nil
			})
			if a.tel.wantsSagaCount() {
				a.background("the saga gauges sampler", a.sagaGaugesSampler)
			}
		}
		if settings.consumerEnabled {
			for _, processor := range a.processors {
				p := processor
				a.background("the consumer of processor "+p.name, func(ctx context.Context) error {
					a.consumeProcessor(ctx, p)
					return nil
				})
			}
		}
	}
	done := a.bgDone
	go func() {
		a.bgWait.Wait()
		close(done)
	}()
}

// background runs fn in its own goroutine until the app's background context ends, logging its
// error while the app still runs.
func (a *App) background(what string, fn func(context.Context) error) {
	a.bgWait.Add(1)
	go func() {
		defer a.bgWait.Done()
		if err := fn(a.bgCtx); err != nil && a.bgCtx.Err() == nil {
			a.log.Error(what+" failed", "error", err)
		}
	}()
}

// stopBackground stops the relay, the consumers and the store's background work, and waits for
// them at most backgroundStopBudget and at most until ctx ends.
func (a *App) stopBackground(ctx context.Context) {
	a.mu.Lock()
	cancel, done := a.bgCancel, a.bgDone
	a.mu.Unlock()
	if cancel == nil {
		return
	}
	cancel()
	if done == nil {
		return
	}
	budget := backgroundStopBudget(ctx)
	if budget <= 0 {
		return
	}
	_ = waitAll(ctx, budget, []<-chan struct{}{done})
}

// backgroundStopBudget is how long the shutdown may wait for the background work: at most
// eventsStopBudget, and never more than what is left of ctx's deadline, so a clean stop with a
// slow store cannot spend the whole shutdown budget on it.
func backgroundStopBudget(ctx context.Context) time.Duration {
	budget := eventsStopBudget
	if deadline, ok := ctx.Deadline(); ok {
		if left := time.Until(deadline); left < budget {
			budget = left
		}
	}
	return budget
}

// certPresented notes that a stream went live presenting the client certificate id: one
// rotation is counted when no hub presented this certificate before and another one was
// presented already. One renewal is one rotation, however many hubs roll over to it, and a hub
// reconnecting with an older pair (or acks arriving in reverse order) counts nothing. A
// certificate no hub presented before becomes the current one of AuthStatus.
func (a *App) certPresented(id *clientIdentity) {
	a.certMu.Lock()
	_, seen := a.certSeen[id.fingerprint]
	first := len(a.certSeen) == 0
	if !seen {
		if a.certSeen == nil {
			a.certSeen = map[string]struct{}{}
		}
		a.certSeen[id.fingerprint] = struct{}{}
		a.certCurrent = id
	}
	a.certMu.Unlock()
	if !seen && !first {
		a.certRotations.Add(1)
		a.tel.certificateRotated()
	}
}

// credentialsRefreshSent counts a credentials refresh written to a registered stream.
func (a *App) credentialsRefreshSent() {
	a.refreshesSent.Add(1)
	a.tel.credentialsRefreshSent()
}

// gauges are the library's gauges now, read from memory.
func (a *App) gauges() Gauges {
	if a.gaugesEnded.Load() {
		return Gauges{}
	}
	g := Gauges{HandlersInFlight: int64(a.inflight.count())}
	a.mu.Lock()
	p := a.pool
	a.mu.Unlock()
	if p != nil {
		g.ConnectedHubs = int64(len(p.live()))
	}
	a.outboxCount.gauges(&g, a.now())
	if processors := a.processorGauges.Load(); processors != nil {
		g.Processors = *processors
	}
	a.sagaCount.gauges(&g)
	return g
}

// readyPoll is how often Ready looks again at the hubs between their changes: a refusal does not
// change the live hubs.
const readyPoll = 20 * time.Millisecond

// Ready waits until every hub acknowledged the registration (its RegisterAck arrived): one hub
// being enough to serve is not enough here, so while a configured hub is down Ready waits,
// although the instance is reachable through the others ([App.HubIDs] tells that). A second
// address of one hub, closed as a duplicate, and an address that left the DNS answer are not
// waited for. When a hub that has not acknowledged the registration refuses it, Ready returns at
// once a [*RegistrationRejectedError] with that refusal; so does a connection that could get no
// access token ([JWT]). It returns ctx's error when ctx ends first, and an error when the app
// shuts down first. An app that is not started yet is waited for; one with HubEnabled(false) has no
// hub and is never ready (Ready returns when ctx ends or the app shuts down).
func (a *App) Ready(ctx context.Context) error {
	ticker := time.NewTicker(readyPoll)
	defer ticker.Stop()
	for {
		select {
		case <-a.stopped:
			return errShutDown
		default:
		}
		a.mu.Lock()
		p := a.pool
		a.mu.Unlock()
		var changed <-chan struct{}
		if p != nil {
			changed = p.liveChange() // before the look: a change during it wakes the wait
			if done, err := p.registered(); err != nil {
				return err
			} else if done {
				return nil
			}
		}
		select {
		case <-changed:
		case <-ticker.C:
		case <-a.stopped:
			return errShutDown
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// RegistrationRejectedError is what [App.Ready] returns when a hub refused the registration
// while it waited: the refusal, as [App.Rejection] keeps it too.
type RegistrationRejectedError struct {
	// Rejection is the hub's refusal.
	Rejection Rejection
	noToken   bool // no access token could be had: the hub was not asked
	// address names the hub in the error text (Rejection.Hub is its id once known); service and
	// instance are the app's.
	address, service, instance string
}

// Error names the hub by its address, and the service and instance refused.
func (e *RegistrationRejectedError) Error() string {
	r := e.Rejection
	if e.noToken {
		return fmt.Sprintf("snodra: %s, not connecting to hub %s", r.Message, e.address)
	}
	return fmt.Sprintf("snodra: hub %s rejected the registration of %s (%s): %s (%s)",
		e.address, e.service, e.instance, r.Code, r.Message)
}

// HandlersInFlight is the number of requests forwarded by the hubs that this instance's
// handlers are serving now.
func (a *App) HandlersInFlight() int { return a.inflight.count() }

// AwaitHandlersIdle waits until no request forwarded by a hub is being served; it returns ctx's
// error when ctx ends first. New requests keep arriving while the instance is registered: take
// it out of the routing first (shutting down does) to wait for the last one.
func (a *App) AwaitHandlersIdle(ctx context.Context) error {
	for {
		select {
		case <-a.inflight.drained():
			if a.inflight.count() == 0 {
				return nil
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Run starts the app, waits for ctx to end, then shuts down within 15 s. It returns nil on a
// clean stop.
func (a *App) Run(ctx context.Context) error {
	if err := a.Start(ctx); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
	case <-a.stopped:
	}
	sctx, cancel := context.WithTimeout(context.Background(), runShutdownBudget)
	defer cancel()
	return a.Shutdown(sctx)
}

// Shutdown leaves the hubs in order: a Register with no types to every acknowledged hub (so it
// routes elsewhere at once), waiting at most 1 s for its acks; then every subscription served here
// completes with a ReplyEnd; then the handlers in flight finish (at most 5 s), the ends written
// meanwhile (waited for at most 2 s more); then each stream is half-closed and the hub gets at most
// 2 s to finish its side; then the relay, the event processors and the message store's background
// work stop (at most 5 s, and at most what is left of ctx's budget).
// Every wait is also bounded by ctx: when ctx ends first, the streams are dropped and ctx's
// error is returned, at most 50 ms after ctx's deadline (the time given to the dropped streams'
// goroutines to end). A second call waits for the first and returns its result.
// See https://snodra.damoreira.com/docs/library-authors/protocol/ (Shutting down).
func (a *App) Shutdown(ctx context.Context) error {
	a.mu.Lock()
	if a.stopping {
		a.mu.Unlock()
		select {
		case <-a.closed:
			a.mu.Lock()
			defer a.mu.Unlock()
			return a.stopErr
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	a.stopping = true
	close(a.stopped)
	p, started := a.pool, a.started
	a.mu.Unlock()
	defer close(a.closed)
	if p == nil {
		a.stopBackground(ctx)
		if started {
			// An app without hubs: its event side stopped, its handlers' context ends.
			a.kill()
			a.gaugesEnded.Store(true)
			a.tel.stopGauges()
		}
		return nil
	}
	defer func() { // before closed is closed
		a.gaugesEnded.Store(true)
		a.tel.stopGauges()
	}()
	conns := p.closeMembership()
	err := a.leave(ctx, conns)
	// The relay and the consumers run through the hub's own steps, so what a drained handler
	// appended to the outbox still goes out; they stop last, within what is left of the budget.
	a.stopBackground(ctx)
	a.kill()
	// Every wait of a connection also watches killed, so they end at once; the grace only
	// keeps a defect there from holding Shutdown past its deadline.
	_ = waitAll(context.Background(), killGrace, dones(conns))
	// The streams are gone: no notice comes any more.
	a.notices.close(ctx, noticeDrainTimeout)
	a.mu.Lock()
	a.stopErr = err
	a.mu.Unlock()
	return err
}

// kill stops every connection and ends the handlers' context.
func (a *App) kill() {
	a.killOnce.Do(func() {
		close(a.killed)
		a.cancelHandlers()
		if a.tokens != nil {
			a.tokens.close()
		}
	})
}

// leave runs the shutdown's steps; the error is ctx's when it ended first.
func (a *App) leave(ctx context.Context, conns []*hubConn) error {
	for _, c := range conns {
		c.stop()
	}
	if err := waitAll(ctx, a.cfg.timings.deregisterWait, deregistered(conns)); err != nil {
		return err
	}
	// Every served subscription completes at once: its subscribers
	// are told now, not after a slow handler, and its end is written before the half-close.
	refs := a.subs.endAll()
	// The handlers in flight finish; their replies still go out. Requests the hubs forward
	// meanwhile are served too, also those arriving until each stream's half-close (which waits
	// for them until the same deadline).
	a.setDrainDeadline(time.Now().Add(a.cfg.timings.handlerDrain))
	if err := waitAll(ctx, a.cfg.timings.handlerDrain, []<-chan struct{}{a.inflight.drained()}); err != nil {
		return err
	}
	if n := a.inflight.count(); n > 0 {
		a.log.Warn("handlers still running after the drain; closing the hub streams anyway",
			"handlers", n, "waited", DurationText(a.cfg.timings.handlerDrain))
	}
	if len(refs) > 0 {
		flushed := make([]<-chan struct{}, len(refs))
		for i, ref := range refs {
			flushed[i] = ref.flushed()
		}
		if err := waitAll(ctx, a.cfg.timings.subscriptionEnd, flushed); err != nil {
			return err
		}
	}
	for _, c := range conns {
		c.close()
	}
	return waitAll(ctx, 0, dones(conns)) // each connection bounds its own close wait
}

// setDrainDeadline sets when the handler drain of the shutdown ends.
func (a *App) setDrainDeadline(t time.Time) {
	a.drainMu.Lock()
	a.drainUntil = t
	a.drainMu.Unlock()
}

// drainDeadline is when the handler drain of the shutdown ends; zero before the drain.
func (a *App) drainDeadline() time.Time {
	a.drainMu.Lock()
	defer a.drainMu.Unlock()
	return a.drainUntil
}

// waitAll waits until every channel is closed, at most bound (0: no bound) and at most until
// ctx ends; only the end of ctx is an error.
func waitAll(ctx context.Context, bound time.Duration, chans []<-chan struct{}) error {
	var expired <-chan time.Time
	if bound > 0 {
		timer := time.NewTimer(bound)
		defer timer.Stop()
		expired = timer.C
	}
	for _, ch := range chans {
		select {
		case <-ch:
		case <-expired:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// HubIDs are the RegisterAck.hub_id of every hub whose stream is acknowledged now, sorted (a
// second address of one hub, closed as a duplicate, is not among them; an empty hub_id reads
// as the hub's host:port).
func (a *App) HubIDs() []string {
	a.mu.Lock()
	p := a.pool
	a.mu.Unlock()
	if p == nil {
		return nil
	}
	var ids []string
	for _, h := range p.live() {
		ids = append(ids, h.id)
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}

// Rejection is the latest refusal of the Register by any hub, and false while none ever
// refused it. A later acceptance does not clear it.
func (a *App) Rejection() (Rejection, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.rejection == nil {
		return Rejection{}, false
	}
	return *a.rejection, true
}

func (a *App) recordRejection(r Rejection) {
	a.mu.Lock()
	a.rejection = &r
	a.mu.Unlock()
}

// registerMsg is the Register every stream opens with, identical for every hub.
func (a *App) registerMsg() *hubpb.Register {
	return &hubpb.Register{
		ServiceName:      a.cfg.service,
		InstanceId:       a.cfg.instance,
		CommandTypes:     slices.Clone(a.commandTypes),
		QueryTypes:       slices.Clone(a.queryTypes),
		SharedQueryTypes: slices.Clone(a.sharedQueryTypes),
		// The types served by subscription handlers, also in one of the query lists: the hub
		// serves them in mode SUBSCRIPTION only.
		SubscriptionQueryTypes: slices.Clone(a.subscriptionTypes),
		Contracts:              slices.Clone(a.contracts),
		EventContracts:         slices.Clone(a.eventContracts),
		InitialPermits:         uint32(a.cfg.maxConcurrent),
		LoadFactor:             a.cfg.loadFactor,
		Tags:                   maps.Clone(a.cfg.tags),
		ClientVersion:          clientVersion(),
	}
}

// emptyRegisterMsg is the Register with no types of a shutdown: the hub takes the instance out
// of its routing. It carries no contracts and no event contracts either.
func (a *App) emptyRegisterMsg() *hubpb.Register {
	r := a.registerMsg()
	r.CommandTypes, r.QueryTypes, r.SharedQueryTypes, r.SubscriptionQueryTypes = nil, nil, nil, nil
	r.Contracts, r.EventContracts = nil, nil
	return r
}

// pausedByLocal is who a pause made from the service's own code is kept as (PausedBy).
const pausedByLocal = "local"

// ProcessorControl pauses and resumes the service's event processors from code. Get it with
// [App.ProcessorControl].
type ProcessorControl struct{ app *App }

// ProcessorControl is the app's processor control.
func (a *App) ProcessorControl() ProcessorControl { return ProcessorControl{app: a} }

// Pause pauses the event processor named processor on every instance of the service:
// the pause is kept in the message store (by "local"), this instance stops consuming at once
// without leaving the processor's subscription, and the others follow at their next control poll.
// The status reports the processor paused. The records it would have read wait; the reset lock is
// not touched. It fails with an error wrapping [ErrInvalid] that names the processor when this
// instance does not run it (or has not started), and with the store's error when the message store
// cannot keep the pause; the store write is bounded (5 s).
// See https://snodra.damoreira.com/docs/library-authors/protocol/ (Processor control).
func (p ProcessorControl) Pause(ctx context.Context, processor string) error {
	return p.app.pauseLocally(ctx, processor, true)
}

// Resume resumes the event processor named processor on every instance of the service:
// it consumes again from where the pause stopped it, and its status reports it running. It fails
// as [ProcessorControl.Pause] does.
func (p ProcessorControl) Resume(ctx context.Context, processor string) error {
	return p.app.pauseLocally(ctx, processor, false)
}

// pauseLocally is ProcessorControl.Pause and ProcessorControl.Resume.
func (a *App) pauseLocally(ctx context.Context, name string, paused bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p, err := a.runningProcessor(name)
	if err != nil {
		return err
	}
	return a.setProcessorPaused(ctx, p, paused, pausedByLocal)
}
