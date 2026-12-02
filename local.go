package snodra

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"

	"github.com/snodra/snodra-messaging-go/internal/hubpb"
	"github.com/snodra/snodra-messaging-go/internal/uuid"
)

// localHandler is the handler of this instance that answers a call of kind (a [Send] or a [Query])
// of m in-process, and m's type; nil when the call goes through a hub: with
// [AlwaysRouteThroughHub] (which a service without a hub ignores), for a type this instance does not handle in that kind, and for a
// [Shared] query type (the hub spreads it over every owner, this instance included) unless the
// service has no hub ([HubDisabled]). The handler of a query type may be a streaming or a
// subscription query's: it answers INVALID_REQUEST, as through the hub.
func (a *App) localHandler(kind hubpb.RequestKind, m Message) (*handler, string) {
	if a == nil || a.cfg.alwaysRouteThroughHub && !a.cfg.withoutHubs || m == nil {
		return nil, ""
	}
	typ, err := messageName(m)
	if err != nil {
		return nil, "" // the call through the hub reports it
	}
	a.mu.Lock() // the handlers change before Start only, under the lock
	h := a.handlers[typ]
	a.mu.Unlock()
	switch {
	case h == nil:
		return nil, ""
	case kind == hubpb.RequestKind_COMMAND:
		if h.kind != kindCommand {
			return nil, ""
		}
	// TODO(spec-gap): SG-55 (a shared query type is answered in-process without a hub).
	case h.kind == kindCommand || h.cfg.shared && !a.cfg.withoutHubs:
		return nil, ""
	}
	return h, typ
}

// local is a call of m, of type typ, answered by this instance's handler h on the caller's
// goroutine, the way a request for a type its instance handles is answered: no
// hub, no permit, no handler slot, no retry, no timeout of its own (the handler runs under ctx),
// nothing to the telemetry. The handler sees a request with a fresh id, the caller's [Header]s
// and the correlation id; it acts for the caller the hub path would carry: that of the request
// ctx is handling when [ForwardJWT] is on (anonymous outside a handler, or with it off), whose
// token and trace go on with the requests it sends. Its guards, its
// errors, a panic and an answer that does not decode fail the call as they would through a hub.
func local[R any](ctx context.Context, app *App, h *handler, kind hubpb.RequestKind, typ string, m Message, opts []SendOption) (R, error) {
	var zero R
	cfg, _, err := sendSettings(app, typ, opts)
	if err != nil {
		return zero, err
	}
	versions, err := versionsOf(m, typ, reflect.TypeFor[R]())
	if err != nil {
		return zero, err
	}
	payload, err := app.cfg.codec.Marshal(m)
	if err != nil {
		return zero, fmt.Errorf("snodra: cannot encode %s: %w", typ, err)
	}
	if err := ctx.Err(); err != nil {
		return zero, fmt.Errorf("%w: %w", ErrNeverSent, err)
	}
	answer, werr := app.serveLocally(ctx, h, kind, typ, payload, cfg.headers, versions)
	if werr != nil {
		if err := ctx.Err(); err != nil {
			// The caller gave up while the handler ran: as for a written request, the context's
			// error with an unknown outcome, and the handler's own failure with them.
			return zero, errors.Join(fmt.Errorf("%w: %w", ErrOutcomeUnknown, err), errorFromWire(typ, werr))
		}
		return zero, errorFromWire(typ, werr)
	}
	r, err := decodeAnswer[R](app.cfg.codec, answer)
	if err != nil {
		return zero, &undecodableReply{typ: typ, err: err}
	}
	return r, nil
}

// serveLocally runs h on payload, a request of kind and typ with the caller's own headers and the
// two version headers of versions, under ctx: its answer, or the error a hub request would have
// been answered with.
func (a *App) serveLocally(ctx context.Context, h *handler, kind hubpb.RequestKind, typ string, payload []byte, own map[string]string, versions requestVersions) ([]byte, *hubpb.Error) {
	id := uuid.New()
	fail := func(code hubpb.ErrorCode, msg string) *hubpb.Error {
		return &hubpb.Error{RequestId: id, Code: code, Message: msg}
	}
	switch h.kind {
	case kindStream:
		return nil, fail(hubpb.ErrorCode_INVALID_REQUEST, streamingQueryText(typ))
	case kindSubscription:
		return nil, fail(hubpb.ErrorCode_INVALID_REQUEST, subscriptionQueryText(typ))
	}
	parent := handlingFrom(ctx)
	correlation := ""
	if parent != nil {
		correlation = parent.info.CorrelationID
	}
	if correlation == "" {
		correlation = uuid.New()
	}
	headers := make(map[string]string, len(own)+3)
	maps.Copy(headers, own)
	headers[correlationIDHeader] = correlation
	versions.set(headers)
	scope := &handling{info: MessageInfo{ID: id, Type: typ, CorrelationID: correlation, Headers: headers}}
	if parent != nil { // the caller of the request being handled calls on
		scope.traceparent = parent.traceparent
		// The caller the hub path would carry: the handled request's, when its token is forwarded.
		if a.cfg.forwardJWT {
			scope.authorization, scope.caller = parent.authorization, parent.caller
		}
	}
	if code, msg, refused := anonymousRefusal(h.cfg, scope.caller); refused {
		return nil, fail(hubpb.ErrorCode(code), msg)
	}
	req := &hubpb.Request{Id: id, Kind: kind, Type: typ, Payload: payload, Headers: maps.Clone(headers)}
	return a.invoke(ctx, h, req, scope)
}
