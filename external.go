package snodra

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime/debug"
	"strings"
	"time"

	"github.com/snodra/snodra-messaging-go/internal/uuid"
)

const (
	// idempotencyKeyHeader is the header a saga's command carries and an idempotent adapter uses
	// by default: the caller's key for one external call.
	idempotencyKeyHeader = "idempotency-key"
	// externalCallLease is the default of an adapter call's lease ([ExternalCallsLease],
	// SNODRA_EXTERNAL_CALLS_LEASE_MS): a record still IN_PROGRESS past it belongs to a call that
	// crashed, and its outcome is unknown. The lease also bounds the record's writes: the writes
	// before the body together (boundedBegin), and the settlement after it (runIdempotentCall).
	externalCallLease = 5 * time.Minute
	// externalFollowUpBound bounds the one write after a settlement that could not be made (the
	// record marked UNKNOWN), as the saga relay bounds its lease release: best effort, and the
	// record's lease decides when it fails too.
	externalFollowUpBound = 5 * time.Second
	// externalRetryableMarker and externalUnknownOutcomeMarker are the two reserved
	// Error.details values; the bytes are part of the protocol.
	externalRetryableMarker      = `{"snodra":"retryable"}`
	externalUnknownOutcomeMarker = `{"snodra":"unknown-outcome"}`
)

var (
	externalRetryableJSON      = json.RawMessage(externalRetryableMarker)
	externalUnknownOutcomeJSON = json.RawMessage(externalUnknownOutcomeMarker)
)

// externalMarkerError is a handler failure that forces HANDLER_ERROR with one of the two
// reserved details values, whatever it wraps.
type externalMarkerError struct {
	msg     string
	details json.RawMessage
	cause   error
}

func (e *externalMarkerError) Error() string { return e.msg }
func (e *externalMarkerError) Unwrap() error { return e.cause }

// Retryable marks err as a failure a later attempt may cure: the answer is HANDLER_ERROR with
// details exactly `{"snodra":"retryable"}`. Use it in an idempotent adapter (or any handler whose
// failure the saga relay should retry) and do not retry inside the handler: the relay owns the
// backoff. A nil err still produces the marker with a generic message.
func Retryable(err error) error {
	msg := "the external call failed and may be retried"
	if err != nil {
		msg = err.Error()
	}
	return &externalMarkerError{msg: msg, details: externalRetryableJSON, cause: err}
}

// UnknownOutcome marks err as an external call whose outcome cannot be known: the answer is
// HANDLER_ERROR with details exactly `{"snodra":"unknown-outcome"}`, and a saga reports it as
// UNKNOWN_OUTCOME instead of retrying automatically. Use it when the request may or may not have
// reached the external system. A nil err still produces the marker with a generic message.
func UnknownOutcome(err error) error {
	msg := "the outcome of the external call is unknown"
	if err != nil {
		msg = err.Error()
	}
	return &externalMarkerError{msg: msg, details: externalUnknownOutcomeJSON, cause: err}
}

// IsRetryable reports whether err carries the retryable marker, locally (Retryable, a handler
// error whose details are the marker) or from a hub (an *Error's Details).
func IsRetryable(err error) bool { return hasExternalMarker(err, externalRetryableMarker) }

// IsUnknownOutcome reports whether err carries the unknown-outcome marker, locally or from a hub.
func IsUnknownOutcome(err error) bool { return hasExternalMarker(err, externalUnknownOutcomeMarker) }

// hasExternalMarker reads the marker from the nearest marker error, a handler error's details or a
// hub Error's details, trimming surrounding whitespace as the relay does.
func hasExternalMarker(err error, marker string) bool {
	if err == nil {
		return false
	}
	var marked *externalMarkerError
	if errors.As(err, &marked) {
		return strings.TrimSpace(string(marked.details)) == marker
	}
	var handler *handlerError
	if errors.As(err, &handler) && handler.details != nil {
		return strings.TrimSpace(string(handler.details)) == marker
	}
	var protocol *Error
	if errors.As(err, &protocol) && protocol.Details != nil {
		return strings.TrimSpace(string(protocol.Details)) == marker
	}
	return false
}

// ExternalIdempotent says the external partner de-duplicates by the idempotency key. A lapsed
// IN_PROGRESS call (its lease ran out) is then taken over and its body retried; without it, the
// outcome is unknown and the body is not run again. It applies to [IdempotentCommandHandler]; an
// idempotent event handler takes [ExternalIdempotentEvent].
func ExternalIdempotent() HandlerOption {
	return func(c *handlerConfig) { c.externalIdempotent = true }
}

// ExternalIdempotentEvent is [ExternalIdempotent] for an idempotent event handler
// ([IdempotentEventHandler]): the partner de-duplicates by the key, so a lapsed call is taken over
// and its body run again. [EventHandler] refuses it.
func ExternalIdempotentEvent() EventOption {
	return func(c *eventConfig) { c.externalIdempotent = true }
}

// IdempotencyKey derives the idempotency key of an idempotent command ([IdempotentCommandHandler])
// from the decoded message and its [MessageInfo] (its id, type, correlation id and headers),
// instead of the `idempotency-key` header. M must be the command's type. The key names one
// external call: an adapter that polls puts the attempt in it ("poll:" + jobID + ":" + attempt),
// and an adapter passes it on to the external system when that accepts one. A blank key, or a
// key function that panics, fails the call with HANDLER_ERROR naming the command, before any
// record or body. Every other registration refuses it.
func IdempotencyKey[M Message](key func(M, MessageInfo) string) HandlerOption {
	return func(c *handlerConfig) {
		c.keyType = reflect.TypeFor[M]()
		if key == nil {
			c.err = errors.New("IdempotencyKey needs a key function")
			return
		}
		c.idempotencyKey = func(m any, info MessageInfo) string { return key(m.(M), info) }
	}
}

// idempotentOnly refuses the options of an idempotent command on any other registration.
func idempotentOnly(cfg handlerConfig, name string) error {
	switch {
	case cfg.externalIdempotent:
		return fmt.Errorf("snodra: ExternalIdempotent applies to IdempotentCommandHandler (%s)", name)
	case cfg.keyType != nil:
		return fmt.Errorf("snodra: IdempotencyKey applies to IdempotentCommandHandler (%s)", name)
	}
	return nil
}

// IdempotentCommandHandler registers h as the idempotent handler of the command type C, by C's
// MessageType. Each call is recorded in the message store's external calls under its key: the
// `idempotency-key` header (which a saga's relay sets to `<sagaId>:<seq>`), or what
// [IdempotencyKey] derives from the message. The first insert wins, a repeat after success
// returns the first reply without running h, a repeat after a permanent failure returns the stored
// error, and a repeat after an unknown outcome reports it again.
//
// A body that fails with [Retryable] resets the record so the next call runs it again (the saga
// relay owns the backoff); [UnknownOutcome] leaves the record UNKNOWN, so no later call runs the
// body automatically. Any other failure is stored FAILED with HANDLER_ERROR and its message, and
// replayed. A body that fails because its context was cancelled (it returns the context's error,
// or wraps it, after the context ended) may have reached the external system: its record stays
// IN_PROGRESS and its lease decides. A call still IN_PROGRESS within its lease asks the caller to
// come back ([Retryable]); past the lease it is given up as UNKNOWN unless [ExternalIdempotent] was
// given, in which case it is taken over and the body runs again. Every write matches the record the
// call owns or read, so a call whose lease ran out never overwrites the record of the call that
// took it over.
//
// The records are written in short writes of their own, outside the caller's transaction and
// after the body even when the caller's context was cancelled meanwhile: a rolled-back or
// cancelled caller never forgets a call that happened. The writes wait at most the lease
// (5 minutes): the ones before the body together, then the settlement. When the writes before the
// body cannot be made in time, nothing ran and the call fails with [Retryable]; when the
// settlement cannot, the call is an unrecorded success.
//
// The handler needs a message store (Start refuses one without) and is registered like
// [CommandHandler] (guards apply, Shared is refused).
func IdempotentCommandHandler[C Message, R any](app *App, h func(context.Context, C) (R, error), opts ...HandlerOption) error {
	if app == nil {
		return errors.New("snodra: registration on a nil App")
	}
	name, cfg, err := handlerSetup[C](kindCommand, h == nil, opts)
	if err == nil && cfg.keyType != nil && cfg.keyType != reflect.TypeFor[C]() {
		err = fmt.Errorf("snodra: IdempotencyKey is written for %v, not for the command %v (%s)",
			cfg.keyType, reflect.TypeFor[C](), name)
	}
	handler := &handler{kind: kindCommand, name: name, idempotent: true, cfg: cfg}
	if err == nil {
		handler.invoke = idempotentInvoker(app, name, h, cfg.idempotencyKey, cfg.externalIdempotent)
		handler.payload, handler.response, err = handlerDocuments[C, R](kindCommand, name)
	}
	return app.addHandler(handler, err)
}

// IdempotentEventHandler registers h as an idempotent handler of the event type E, an adapter to an
// external system: it is registered as [EventHandler] registers a handler (its processor, replay
// and contract), and its body runs under an external-call record, so a redelivery of the event, or
// another event with the same key, never reaches the external system twice. key derives the key
// from the decoded event and its [MessageInfo], for example "ship:" + e.OrderID; a nil key reads
// the event's `idempotency-key` header, which an event seldom carries. Give two handlers different
// keys: one key is one external call, whichever handler makes it.
//
// The record follows the rules of [IdempotentCommandHandler]. An event whose call succeeded runs
// nothing again and is handled; a stored permanent failure, an unknown outcome, a call in flight
// and a blank key fail the attempt like any handler error, so the record is tried again and parked
// as a dead letter after its attempts. [ExternalIdempotentEvent] says the partner de-duplicates by
// the key. The record's writes are their own, outside the processor's transaction; the body runs
// inside it, so a slow external call holds that transaction open, and an event in flight holds two
// store connections (size a connection pool above the number of processors plus the concurrent
// [AcceptExternal] calls). A record write that cannot be made within the lease fails the attempt,
// which is tried again. The handler needs the message
// store's external calls port: [App.Start] refuses a store without it.
func IdempotentEventHandler[E Message](app *App, key func(E, MessageInfo) string, h func(context.Context, E) error, opts ...EventOption) error {
	return registerEvent[E](app, h == nil, true, opts, func(name string, cfg eventConfig) eventInvoker {
		return idempotentEventInvoker(app, name, key, h, cfg.externalIdempotent)
	}, funcName(h))
}

// idempotentAdapter names an idempotent handler in its errors and logs: kind is "command" or
// "event", name the message type.
type idempotentAdapter struct{ kind, name string }

func (d idempotentAdapter) String() string { return d.kind + " " + d.name }

// idempotentInvoker decodes the command, admits the caller, reads the key and runs the body under
// the external-call record.
func idempotentInvoker[C Message, R any](app *App, name string, h func(context.Context, C) (R, error),
	key func(any, MessageInfo) string, partnerIdempotent bool) invoker {
	adapter := idempotentAdapter{kind: "command", name: name}
	return func(ctx context.Context, codec PayloadCodec, payload []byte, admit func(message any) error) ([]byte, error) {
		msg, err := decodeMessage[C](codec, payload)
		if err != nil {
			return nil, err
		}
		if admit != nil {
			if err := admit(msg); err != nil {
				return nil, err
			}
		}
		info, ok := MessageFrom(ctx)
		if !ok {
			return nil, fmt.Errorf("snodra: the idempotent %s runs outside a handler", adapter)
		}
		callKey, err := idempotencyKeyOf(adapter, key, msg, info)
		if err != nil {
			return nil, err
		}
		return runIdempotentCall(app, ctx, adapter, callKey, partnerIdempotent, func() (R, error) {
			return h(ctx, msg)
		})
	}
}

// idempotentEventInvoker decodes the event, reads the key and runs the body under the
// external-call record; a replayed success is a handled event.
func idempotentEventInvoker[E Message](app *App, name string, key func(E, MessageInfo) string,
	h func(context.Context, E) error, partnerIdempotent bool) eventInvoker {
	adapter := idempotentAdapter{kind: "event", name: name}
	var derive func(any, MessageInfo) string
	if key != nil {
		derive = func(m any, info MessageInfo) string { return key(m.(E), info) }
	}
	return func(ctx context.Context, codec PayloadCodec, payload []byte) error {
		event, err := decodeMessage[E](codec, payload)
		if err != nil {
			return err
		}
		info, ok := MessageFrom(ctx)
		if !ok {
			return fmt.Errorf("snodra: the idempotent %s runs outside a handler", adapter)
		}
		callKey, err := idempotencyKeyOf(adapter, derive, event, info)
		if err != nil {
			return err
		}
		_, err = runIdempotentCall(app, ctx, adapter, callKey, partnerIdempotent, func() (Empty, error) {
			return Empty{}, h(ctx, event)
		})
		return err
	}
}

// idempotencyKeyOf is the key of one call: what key derives from the message and its info, else
// (no key function) the idempotency-key header. A blank key, or a key function that panics, is an
// error naming the adapter.
func idempotencyKeyOf(adapter idempotentAdapter, key func(any, MessageInfo) string, msg any, info MessageInfo) (callKey string, err error) {
	if key == nil {
		callKey = info.Headers[idempotencyKeyHeader]
		if strings.TrimSpace(callKey) == "" {
			return "", fmt.Errorf("snodra: the idempotent %s needs an %s header", adapter, idempotencyKeyHeader)
		}
		return callKey, nil
	}
	defer func() {
		if r := recover(); r != nil {
			callKey, err = "", fmt.Errorf("snodra: the idempotent %s could not derive its idempotency key: %v", adapter, r)
		}
	}()
	callKey = key(msg, info)
	if strings.TrimSpace(callKey) == "" {
		return "", fmt.Errorf("snodra: the idempotent %s derived a blank idempotency key from this message", adapter)
	}
	return callKey, nil
}

// runIdempotentCall runs one call under its record: a replay from the record, or the body and its
// settlement. The writes are the store's own (the external-call port never joins a transaction).
func runIdempotentCall[R any](a *App, ctx context.Context, adapter idempotentAdapter, key string, partnerIdempotent bool, body func() (R, error)) ([]byte, error) {
	if a.cfg.store == nil {
		return nil, fmt.Errorf("snodra: the idempotent %s needs the message store's external calls port", adapter)
	}
	calls := a.cfg.store.ExternalCalls()
	if calls == nil {
		return nil, fmt.Errorf("snodra: the idempotent %s needs the message store's external calls port", adapter)
	}
	owner, replay, err := a.boundedBegin(ctx, calls, adapter, key, partnerIdempotent)
	if err != nil {
		return nil, err
	}
	if replay != nil {
		a.tel.externalCall(adapter.name, externalReplayed)
		return replay, nil
	}
	result, err := callIdempotentBody(a, adapter, body)
	// The settlement says what the body did: the caller's cancellation does not cut it short, but
	// it waits at most the lease (past it the record may be another call's, and every settling
	// write matches the owner, so a late one changes nothing).
	settle, cancel := context.WithTimeout(context.WithoutCancel(ctx), a.externalLease)
	defer cancel()
	if err != nil {
		if cancelledBody(ctx, err) {
			// Whether the external system was reached is unknown: the record stays IN_PROGRESS
			// and its lease decides (UNKNOWN, or a take-over for a de-duplicating partner).
			a.log.Warn("an idempotent call was cancelled while its body ran; its record stays IN_PROGRESS until its lease runs out",
				adapter.kind, adapter.name, "key", key, "error", err)
			return nil, err
		}
		a.settleExternalFailure(settle, calls, adapter, key, owner, err)
		return nil, err
	}
	reply, err := encodeResult(a.cfg.codec, result)
	if err != nil {
		return nil, a.unrecordedExternalCall(settle, calls, adapter, key, owner, partnerIdempotent, err)
	}
	ok, err := calls.Succeed(settle, key, owner, string(reply), a.now())
	if err != nil || !ok {
		cause := err
		if cause == nil {
			cause = errors.New("the record is no longer owned by this call")
		}
		return nil, a.unrecordedExternalCall(settle, calls, adapter, key, owner, partnerIdempotent, cause)
	}
	a.tel.externalCall(adapter.name, externalSucceeded)
	return reply, nil
}

// boundedBegin is beginExternalCall with its writes bounded by the lease: a store that cannot
// answer (a pool whose every connection is held by a transaction waiting for this write, for
// example) fails the attempt instead of holding it until the caller's context ends. A record
// inserted after a longer wait would have lapsed already. The body did not run, so the call fails
// with [Retryable] (a saga relay tries again rather than compensating; an event's attempt is
// retried in any case). Only the bound's own expiry is retryable: a store error before it, or the
// caller's context ending, is returned as it is.
func (a *App) boundedBegin(ctx context.Context, calls ExternalCallStore, adapter idempotentAdapter, key string, partnerIdempotent bool) (string, []byte, error) {
	bounded, cancel := context.WithTimeout(ctx, a.externalLease)
	defer cancel()
	owner, replay, err := a.beginExternalCall(bounded, calls, adapter, key, partnerIdempotent)
	if err != nil && ctx.Err() == nil && errors.Is(bounded.Err(), context.DeadlineExceeded) {
		return "", nil, Retryable(fmt.Errorf("snodra: the idempotent %s could not write the record of the call with key %q within %v: %w",
			adapter, key, a.externalLease, err))
	}
	return owner, replay, err
}

// cancelledBody reports a body that failed because its context ended: the context is done and the
// error is (or wraps) context.Canceled or context.DeadlineExceeded. A marker the adapter returned
// ([Retryable], [UnknownOutcome]) is its own word on the outcome and is settled as such.
func cancelledBody(ctx context.Context, err error) bool {
	if ctx.Err() == nil || IsRetryable(err) || IsUnknownOutcome(err) {
		return false
	}
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// callIdempotentBody runs the adapter body, turning a panic into the unknown-outcome marker:
// the external call may have happened before the panic, so settling it FAILED (as a Kotlin
// Throwable is) could make a caller think a retry is safe when it is not.
//
// TODO(spec-gap): SG-54 (Kotlin settles a panic/Throwable as FAILED; this library settles it
// UNKNOWN because the external call may have happened).
func callIdempotentBody[R any](a *App, adapter idempotentAdapter, body func() (R, error)) (result R, err error) {
	defer func() {
		if r := recover(); r != nil {
			a.log.Error("an idempotent adapter panicked", adapter.kind, adapter.name,
				"panic", fmt.Sprint(r), "stack", string(debug.Stack()))
			err = UnknownOutcome(fmt.Errorf("the idempotent %s panicked: %v", adapter, r))
		}
	}()
	return body()
}

// beginExternalCall inserts or follows a record until this call owns it or the record answers.
//
// It returns the owner token for the body's settlement, or a stored reply to return without
// running the body. A record that changes under the call is read again, at most three rounds.
func (a *App) beginExternalCall(ctx context.Context, calls ExternalCallStore, adapter idempotentAdapter, key string, partnerIdempotent bool) (string, []byte, error) {
	for round := 0; round < 3; round++ {
		now := a.now()
		owner := uuid.New()
		leaseUntil := now.Add(a.externalLease)
		inserted, err := calls.Insert(ctx, ExternalCall{
			Key: key, Status: ExternalCallInProgress, Attempts: 1,
			UpdatedAt: now, LeaseUntil: leaseUntil, Owner: owner,
		})
		if err != nil {
			return "", nil, err
		}
		if inserted {
			return owner, nil, nil
		}
		record, err := calls.Find(ctx, key)
		if err != nil {
			return "", nil, err
		}
		if record == nil {
			continue // reset or expired meanwhile: insert again
		}
		switch record.Status {
		case ExternalCallSucceeded:
			reply := record.Reply
			if reply == "" {
				reply = "{}"
			}
			return "", []byte(reply), nil
		case ExternalCallFailed:
			a.tel.externalCall(adapter.name, externalFailed)
			return "", nil, errors.New(externalStoredMessage(record))
		case ExternalCallUnknown:
			a.tel.externalCall(adapter.name, externalUnknown)
			return "", nil, UnknownOutcome(fmt.Errorf(
				"the outcome of the call with key %q is unknown: an earlier call of the %s did not finish and the external system may have acted", key, adapter))
		case ExternalCallInProgress:
			if record.LeaseUntil.After(now) {
				a.tel.externalCall(adapter.name, externalRetryable)
				return "", nil, Retryable(fmt.Errorf("the call with key %q is already in progress (%s)", key, adapter))
			}
			if partnerIdempotent {
				taken, err := calls.TakeOver(ctx, *record, owner, leaseUntil, now)
				if err != nil {
					return "", nil, err
				}
				if taken != nil {
					return owner, nil, nil
				}
				continue // another call changed the record: read it again
			}
			expired, err := calls.Expire(ctx, *record, now)
			if err != nil {
				return "", nil, err
			}
			if expired {
				a.tel.externalCall(adapter.name, externalUnknown)
				return "", nil, UnknownOutcome(fmt.Errorf(
					"the outcome of the call with key %q is unknown: an earlier call of the %s did not finish and the external system may have acted", key, adapter))
			}
			continue // another call changed the record: read it again
		default:
			return "", nil, fmt.Errorf("snodra: the external call record %q has status %q", key, record.Status)
		}
	}
	return "", nil, Retryable(fmt.Errorf("the call with key %q kept changing under this call (%s)", key, adapter))
}

// settleExternalFailure records a body's failure: reset for a retryable one, UNKNOWN for an
// unknown outcome, FAILED for anything else. Its own errors are logged and never mask the body's.
// The call is counted retryable or failed once its write was made (whether or not the record was
// still this call's), and unknown in any case.
func (a *App) settleExternalFailure(ctx context.Context, calls ExternalCallStore, adapter idempotentAdapter, key, owner string, bodyErr error) {
	now := a.now()
	switch {
	case IsRetryable(bodyErr):
		ok, err := calls.Reset(ctx, key, owner)
		if err != nil || !ok {
			a.log.Warn("could not reset the external call after a retryable failure",
				adapter.kind, adapter.name, "key", key, "reset", ok, "error", err)
		}
		if err == nil {
			a.tel.externalCall(adapter.name, externalRetryable)
		}
	case IsUnknownOutcome(bodyErr):
		ok, err := calls.MarkUnknown(ctx, key, owner, now)
		if err != nil || !ok {
			a.log.Warn("could not mark the external call unknown",
				adapter.kind, adapter.name, "key", key, "marked", ok, "error", err)
		}
		a.tel.externalCall(adapter.name, externalUnknown)
	default:
		// The stored message is the handler's own text. Unlike Kotlin's `describe`, Go does not
		// prefix an exception class name; the replay returns the text unchanged.
		raw, _ := json.Marshal(struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		}{Code: "HANDLER_ERROR", Message: bodyErr.Error()})
		ok, err := calls.Fail(ctx, key, owner, string(raw), now)
		if err != nil || !ok {
			a.log.Warn("could not record the external call's failure",
				adapter.kind, adapter.name, "key", key, "failed", ok, "error", err)
		}
		if err == nil {
			a.tel.externalCall(adapter.name, externalFailed)
		}
	}
}

// unrecordedExternalCall is a body that returned (or a reply that could not be encoded) whose
// record cannot say so. With a de-duplicating partner the next attempt is safe and transient;
// otherwise the outcome is unknown and the body is not run again automatically.
func (a *App) unrecordedExternalCall(ctx context.Context, calls ExternalCallStore, adapter idempotentAdapter, key, owner string, partnerIdempotent bool, cause error) error {
	a.log.Error("the external call ran but its outcome could not be recorded",
		adapter.kind, adapter.name, "key", key, "error", cause)
	if partnerIdempotent {
		a.tel.externalCall(adapter.name, externalRetryable)
		return Retryable(fmt.Errorf(
			"the call with key %q (%s) ran but its outcome could not be recorded; a repeat is safe because the partner de-duplicates by the key: %w",
			key, adapter, cause))
	}
	// The settlement's bound may be used up already (the success write waited it out): the
	// follow-up gets a short bound of its own, detached from the caller's cancellation too.
	followUp, cancel := context.WithTimeout(context.WithoutCancel(ctx), externalFollowUpBound)
	defer cancel()
	if ok, err := calls.MarkUnknown(followUp, key, owner, a.now()); err != nil || !ok {
		a.log.Warn("could not mark the unrecorded external call unknown",
			adapter.kind, adapter.name, "key", key, "marked", ok, "error", err)
	}
	a.tel.externalCall(adapter.name, externalUnknown)
	return UnknownOutcome(fmt.Errorf(
		"the call with key %q (%s) ran but its outcome could not be recorded", key, adapter))
}

// externalStoredMessage is the message of a stored FAILED record, else a fallback naming the key.
func externalStoredMessage(record *ExternalCall) string {
	var stored struct {
		Message string `json:"message"`
	}
	if err := json.Unmarshal([]byte(record.Error), &stored); err == nil && stored.Message != "" {
		return stored.Message
	}
	return fmt.Sprintf("the call with key %q failed earlier", record.Key)
}
