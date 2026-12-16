package snodra

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
)

// handlerConfig is what the [HandlerOption]s of a registration set.
type handlerConfig struct {
	// guards must all accept the caller and the decoded message (an anonymous caller of a
	// guarded handler is refused before the decoding); none: any caller. guardTypes are the
	// message types the RequireMessage guards were written for.
	guards     []func(Caller, any) bool
	guardTypes []reflect.Type
	// shared registers a query in Register.shared_query_types ([Shared]).
	shared bool
	// externalIdempotent says the partner of an idempotent command de-duplicates by the key
	// ([ExternalIdempotent]); it applies to IdempotentCommandHandler only.
	externalIdempotent bool
	// idempotencyKey derives an idempotent command's key from the message ([IdempotencyKey]),
	// and keyType is the message type it was written for; IdempotentCommandHandler only.
	idempotencyKey func(any, MessageInfo) string
	keyType        reflect.Type
	// err is an option's error, returned by the registration.
	err error
}

// A HandlerOption configures one handler in [CommandHandler], [QueryHandler], [StreamingQueryHandler] or
// [SubscriptionQueryHandler]: its guards ([RequireAuthenticated], [RequireRole], [RequireCaller],
// [RequireMessage]) and,
// for a query, a streaming query or a subscription query, [Shared]; [ExternalIdempotent] and
// [IdempotencyKey] apply to an idempotent command.
type HandlerOption func(*handlerConfig)

// Shared registers a query type as shared (Register.shared_query_types): many services may own
// it, each answering point queries on it like any query, and a [ScatterGather] asks every instance of
// every owner. Every owner must register it shared: the hub refuses a type one registrant
// lists as exclusive and another as shared. A streaming query ([StreamingQueryHandler]) may be shared
// too, and so may a subscription query ([SubscriptionQueryHandler]): a subscription then reaches every
// instance of every owner. Commands are never shared: [CommandHandler] with Shared returns an
// error.
// See https://snodra.damoreira.com/docs/library-authors/protocol/ (Shared query types).
func Shared() HandlerOption { return func(c *handlerConfig) { c.shared = true } }

// handlerKind is the request kind a handler serves.
type handlerKind int

const (
	kindCommand handlerKind = iota
	kindQuery
	kindStream       // a streaming query: Register.query_types, served in mode STREAMING
	kindSubscription // a subscription query: Register.query_types, served in mode SUBSCRIPTION
)

func (k handlerKind) String() string {
	return [...]string{"command", "query", "streaming query", "subscription query"}[k]
}

// mode is the request mode h serves, as the protocol names it.
func (h *handler) mode() string {
	switch h.kind {
	case kindStream:
		return "STREAMING"
	case kindSubscription:
		return "SUBSCRIPTION"
	}
	return "UNARY"
}

// invoker runs a handler on a payload: decoded with the codec, then admit (when not nil) decides
// whether the handler runs (its error is the answer), then the handler's answer is encoded. A
// payload that does not decode is a *decodeError.
type invoker func(ctx context.Context, codec PayloadCodec, payload []byte, admit func(message any) error) ([]byte, error)

// streamInvoker runs a streaming handler on a payload, its items written to out, after admit as
// for an invoker. A payload that does not decode is a *decodeError.
type streamInvoker func(ctx context.Context, codec PayloadCodec, payload []byte, admit func(message any) error, out *streamOut) error

// queryDecoder decodes a subscription query's payload into the registered type, for the
// matches of [Updates]. A payload that does not decode is a *decodeError.
type queryDecoder func(codec PayloadCodec, payload []byte) (any, error)

// handler is a registered handler of one type.
type handler struct {
	kind handlerKind
	name string
	// idempotent is set by IdempotentCommandHandler: the external-call adapter wraps its invoke.
	idempotent bool
	invoke     invoker       // a command, a query, or a subscription query's initial result
	stream     streamInvoker // a streaming query
	decode     queryDecoder  // a subscription query
	cfg        handlerConfig
	// payload and response are the documents of the handler's contract, built when it is
	// registered (see contracts.go).
	payload, response document
}

// decodeError is a payload the codec could not decode into the handler's message type.
type decodeError struct{ err error }

func (e *decodeError) Error() string { return "cannot decode payload: " + e.err.Error() }
func (e *decodeError) Unwrap() error { return e.err }

// CommandHandler registers h as the handler of the command type C, by C's MessageType. C may be
// a struct type or a pointer to one ([Message] may have a pointer receiver); the payload is
// decoded into a fresh C. R is the answer: [Empty] (or a nil pointer) answers {}.
//
// Handlers are registered before [App.Start]. A registration error (after Start:
// [ErrRegistrationClosed]; a type registered twice, as a command and a query, an empty type name,
// an interface type parameter, a nil handler, a [RequireCaller] without a function, a guard without
// [JWKS], a command with [Shared]) is returned, and also kept: Start returns every one of them,
// joined, and does not start. See https://snodra.damoreira.com/docs/library-authors/protocol/ (Handling
// a request).
func CommandHandler[C Message, R any](app *App, h func(context.Context, C) (R, error), opts ...HandlerOption) error {
	return register(app, kindCommand, h, opts)
}

// QueryHandler registers h as the handler of the query type Q, by Q's MessageType, as
// [CommandHandler] does for a command.
func QueryHandler[Q Message, R any](app *App, h func(context.Context, Q) (R, error), opts ...HandlerOption) error {
	return register(app, kindQuery, h, opts)
}

func register[M Message, R any](app *App, kind handlerKind, h func(context.Context, M) (R, error), opts []HandlerOption) error {
	if app == nil {
		return errors.New("snodra: registration on a nil App")
	}
	name, cfg, err := handlerSetup[M](kind, h == nil, opts)
	if err == nil {
		err = idempotentOnly(cfg, name)
	}
	registered := &handler{kind: kind, name: name, invoke: invokerOf(h), cfg: cfg}
	if err == nil {
		registered.payload, registered.response, err = handlerDocuments[M, R](kind, name)
	}
	return app.addHandler(registered, err)
}

// handlerSetup is the type name and the configuration of a handler of M of kind, or why it
// cannot be registered.
func handlerSetup[M Message](kind handlerKind, nilHandler bool, opts []HandlerOption) (string, handlerConfig, error) {
	name, err := messageTypeOf[M]()
	if err == nil && nilHandler {
		err = fmt.Errorf("snodra: nil handler for %s", name)
	}
	var cfg handlerConfig
	for _, o := range opts {
		if o != nil {
			o(&cfg)
		}
	}
	if err == nil && cfg.err != nil {
		err = fmt.Errorf("%w (%s)", cfg.err, name)
	}
	if err == nil {
		for _, typ := range cfg.guardTypes {
			if want := reflect.TypeFor[M](); typ != want {
				err = fmt.Errorf("snodra: RequireMessage of %v guards a handler of %v (%s): write the rule for the handler's message type", typ, want, name)
				break
			}
		}
	}
	if err == nil && cfg.shared && kind == kindCommand {
		err = fmt.Errorf("snodra: commands are never shared: Shared applies to a query (%s)", name)
	}
	return name, cfg, err
}

// messageTypeOf is the wire name of M, or why M cannot be registered.
func messageTypeOf[M Message]() (name string, err error) {
	t := reflect.TypeFor[M]()
	if t.Kind() == reflect.Interface {
		return "", fmt.Errorf("snodra: %v is an interface type: register a concrete message type", t)
	}
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("snodra: %v.MessageType panicked: %v", t, r)
		}
	}()
	name = typeName[M]()
	if name == "" {
		return "", fmt.Errorf("snodra: %v has an empty type name (MessageType returned \"\")", t)
	}
	return name, nil
}

// invokerOf adapts h to the dispatcher: decode a fresh M, run h, encode its answer.
func invokerOf[M Message, R any](h func(context.Context, M) (R, error)) invoker {
	return func(ctx context.Context, codec PayloadCodec, payload []byte, admit func(message any) error) ([]byte, error) {
		msg, err := decodeMessage[M](codec, payload)
		if err != nil {
			return nil, err
		}
		if admit != nil {
			if err := admit(msg); err != nil {
				return nil, err
			}
		}
		result, err := h(ctx, msg)
		if err != nil {
			return nil, err
		}
		return encodeResult(codec, result)
	}
}

// decodeMessage decodes payload into a fresh M (into what a fresh pointer points to, for a
// pointer type); a payload that does not decode is a *decodeError.
func decodeMessage[M Message](codec PayloadCodec, payload []byte) (M, error) {
	msg := newValue[M]()
	var target any = &msg
	if t := reflect.TypeFor[M](); t.Kind() == reflect.Pointer {
		target = msg // already a fresh pointer: decode into what it points to
	}
	if err := codec.Unmarshal(payload, target); err != nil {
		var zero M
		return zero, &decodeError{err}
	}
	return msg, nil
}

// encodeResult encodes a handler's answer; Empty, a nil pointer and a nil interface are {}.
func encodeResult[R any](codec PayloadCodec, r R) ([]byte, error) {
	switch v := reflect.ValueOf(&r).Elem(); {
	case v.Kind() == reflect.Interface && v.IsNil(), v.Kind() == reflect.Pointer && v.IsNil():
		return []byte("{}"), nil
	}
	if _, ok := any(r).(Empty); ok {
		return []byte("{}"), nil
	}
	b, err := codec.Marshal(r)
	if err != nil {
		return nil, fmt.Errorf("cannot encode the answer: %w", err)
	}
	return b, nil
}

// addHandler records h, or the registration error err (or the one h makes).
func (a *App) addHandler(h *handler, err error) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err == nil {
		err = a.checkHandler(h)
	}
	if err != nil {
		a.regErrs = append(a.regErrs, err)
		return err
	}
	a.handlers[h.name] = h
	return nil
}

func (a *App) checkHandler(h *handler) error {
	if a.started || a.stopping {
		return fmt.Errorf("%w: %s %s registered after Start", ErrRegistrationClosed, h.kind, h.name)
	}
	if len(h.cfg.guards) > 0 && a.cfg.jwksURL == "" {
		// Without the issuer's keys no caller can be verified, so no guard could ever pass on
		// anything but a forgeable claim.
		return fmt.Errorf("snodra: %s %s has a guard (RequireAuthenticated, RequireRole, RequireCaller or RequireMessage), which needs a JWKS to verify its callers: configure JWKS (or SNODRA_JWKS_URL and SNODRA_ISSUER)", h.kind, h.name)
	}
	if prev, ok := a.handlers[h.name]; ok {
		if prev.kind != h.kind {
			return fmt.Errorf("snodra: %s is registered both as a %s and as a %s", h.name, prev.kind, h.kind)
		}
		return fmt.Errorf("snodra: %s %s is already registered", h.kind, h.name)
	}
	return nil
}

// firstIdempotentHandler names the first idempotent handler, "command handler for <type>" (the
// first command type in sorted order) or else "event handler for <type>" (the first event type in
// sorted order), or is empty. It names the handler in the startup store checks. Called with a.mu
// held.
func (a *App) firstIdempotentHandler() string {
	names := make([]string, 0)
	for name, h := range a.handlers {
		if h.kind == kindCommand && h.idempotent {
			names = append(names, name)
		}
	}
	if len(names) > 0 {
		slices.Sort(names)
		return "command handler for " + names[0]
	}
	for _, byType := range a.eventHandlers {
		for typ, handlers := range byType {
			for _, h := range handlers {
				if h.idempotent {
					names = append(names, typ)
				}
			}
		}
	}
	if len(names) == 0 {
		return ""
	}
	slices.Sort(names)
	return "event handler for " + names[0]
}

// registrationError is every registration error so far, joined; nil when none. Called with
// a.mu held.
func (a *App) registrationError() error {
	_, conflicts := a.buildEventContracts()
	return errors.Join(append(slices.Clone(a.regErrs), conflicts)...)
}

// freezeTypes lists the registered types for the Register, sorted, and builds the event
// processors with their subscriptions. Called by Start with a.mu held; the handlers do not change
// afterwards.
func (a *App) freezeTypes() {
	a.commandTypes, a.queryTypes, a.sharedQueryTypes, a.subscriptionTypes = nil, nil, nil, nil
	for name, h := range a.handlers {
		if h.kind == kindSubscription {
			a.subscriptionTypes = append(a.subscriptionTypes, name)
		}
		switch {
		case h.kind == kindCommand:
			a.commandTypes = append(a.commandTypes, name)
		case h.cfg.shared: // a query or a streaming query
			a.sharedQueryTypes = append(a.sharedQueryTypes, name)
		default:
			a.queryTypes = append(a.queryTypes, name)
		}
	}
	slices.Sort(a.commandTypes)
	slices.Sort(a.queryTypes)
	slices.Sort(a.sharedQueryTypes)
	slices.Sort(a.subscriptionTypes)
	a.contracts = a.messageContracts()
	a.eventContracts, _ = a.buildEventContracts() // the conflicts were reported by registrationError
	a.freezeProcessors()
}

// freezeProcessors builds the processors of the registered event handlers: the default processor
// first, then the named ones sorted.
func (a *App) freezeProcessors() {
	a.processors = nil
	names := make([]string, 0, len(a.eventHandlers))
	for name := range a.eventHandlers {
		names = append(names, name)
	}
	if len(a.sagaTypes) > 0 && !slices.Contains(names, DefaultProcessor) {
		names = append(names, DefaultProcessor)
	}
	slices.Sort(names)
	if slices.Contains(names, DefaultProcessor) {
		names = append([]string{DefaultProcessor}, slices.DeleteFunc(names, func(name string) bool {
			return name == DefaultProcessor
		})...)
	}
	for _, name := range names {
		p := newProcessor(a.cfg.subscriptionPrefix(), name, a.cfg.events.source, a.eventHandlers[name])
		if name == DefaultProcessor {
			p.addEventTypes(a.sagaEventTypes())
		}
		a.processors = append(a.processors, p)
	}
}
