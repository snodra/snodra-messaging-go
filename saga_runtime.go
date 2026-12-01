package snodra

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/snodra/snodra-messaging-go/internal/traceparent"
	"github.com/snodra/snodra-messaging-go/internal/uuid"
)

// sagaEventHandler is one event handler of a saga type, with its payload erased to any.
type sagaEventHandler struct {
	eventType string
	keyName   string
	start     bool
	forceNew  bool
	end       bool
	byID      bool
	value     func(any) (string, bool)
	decode    func(PayloadCodec, []byte) (any, error)
	invoke    func(context.Context, *SagaContext, any, any) error
	err       error
	// doc is the document of the event type the handler decodes to, and label names the handler
	// in the errors about its contract (see contracts.go).
	doc   document
	label string
}

// sagaTypeRuntime is one registered saga type, specialized to its state type.
type sagaTypeRuntime struct {
	name        string
	handlers    map[string][]*sagaEventHandler
	start       []*sagaEventHandler
	deadlines   map[string]*sagaDeadlineHandler
	decodeState func(string) (any, error)
	encodeState func(any) (string, error)
	newState    func() any
}

// sagaRuntime is stage 2: the saga types by event type, and the base context of their work.
type sagaRuntime struct {
	app     *App
	byEvent map[string][]*sagaTypeRuntime
	byName  map[string]*sagaTypeRuntime
}

// newSagaRuntime builds the stage from the registered types, in registration order.
func newSagaRuntime(app *App) *sagaRuntime {
	r := &sagaRuntime{app: app, byEvent: map[string][]*sagaTypeRuntime{}, byName: map[string]*sagaTypeRuntime{}}
	for _, typ := range app.sagaTypes {
		r.byName[typ.name] = typ
		for eventType := range typ.handlers {
			r.byEvent[eventType] = append(r.byEvent[eventType], typ)
		}
	}
	for eventType := range r.byEvent {
		sort.SliceStable(r.byEvent[eventType], func(i, j int) bool {
			return r.byEvent[eventType][i].name < r.byEvent[eventType][j].name
		})
	}
	return r
}

// addSaga records a saga type or the registration error. The App's lock must be held by the
// caller (registration takes it).
func (a *App) addSaga(typ *sagaTypeRuntime, err error) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err == nil && (a.started || a.stopping) {
		err = fmt.Errorf("%w: the saga %s registered after Start", ErrRegistrationClosed, typ.name)
	}
	if err == nil {
		if _, exists := a.sagaByName[typ.name]; exists {
			err = fmt.Errorf("snodra: saga %s is already registered", typ.name)
		}
	}
	if err != nil {
		a.regErrs = append(a.regErrs, err)
		return err
	}
	if a.cfg.events.sagasDisabled {
		// SagasEnabled(false): the saga is not recorded, so nothing of it runs or needs a store.
		return nil
	}
	a.sagaByName[typ.name] = typ
	a.sagaTypes = append(a.sagaTypes, typ)
	return nil
}

// sagaEventTypes is every event type any registered saga handles, sorted.
func (a *App) sagaEventTypes() []string {
	seen := map[string]struct{}{}
	for _, typ := range a.sagaTypes {
		for eventType := range typ.handlers {
			seen[eventType] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for eventType := range seen {
		out = append(out, eventType)
	}
	sort.Strings(out)
	return out
}

// interested reports whether a saga type reacts to eventType.
func (r *sagaRuntime) interested(eventType string) bool {
	return r != nil && len(r.byEvent[eventType]) > 0
}

// eventVersion is the version of the event type eventType as the sagas consume it: the version their
// handlers declare, which every consumer of the type shares; ok is false when no saga handles it.
func (r *sagaRuntime) eventVersion(eventType string) (version uint32, ok bool) {
	if r == nil {
		return 0, false
	}
	for _, typ := range r.byEvent[eventType] {
		if handlers := typ.handlers[eventType]; len(handlers) > 0 {
			return max(handlers[0].doc.version, 1), true
		}
	}
	return 0, false
}

// sagaMessage is what stage 2 knows of the delivered message: its identity, correlation, trace
// and headers. The payload is passed separately, as stored.
type sagaMessage struct {
	id            string
	typeName      string
	correlationID string
	traceparent   string
	headers       map[string]string
}

// process applies one event to every interested saga type, each in its own transaction. reached
// reports that the event reached at least one saga type's stage (applied, skipped as a duplicate,
// or parked); the error is a store failure, which makes the consumer redeliver the record.
func (r *sagaRuntime) process(ctx context.Context, msg sagaMessage, payload []byte) (reached bool, err error) {
	if r == nil {
		return false, nil
	}
	for _, typ := range r.byEvent[msg.typeName] {
		kind, err := r.deliver(ctx, typ, msg, payload)
		if err != nil {
			return reached, err
		}
		if kind != sagaNoMatch {
			reached = true
		}
	}
	return reached, nil
}

type sagaKind int

const (
	sagaHandled sagaKind = iota
	sagaNoMatch
	sagaDuplicate
	// sagaGone: a re-applied failure was gone when its transaction came to delete it (retried or
	// discarded meanwhile): nothing was applied.
	sagaGone
	// sagaParkedAgain: a re-applied failure failed all its attempts again and stays parked.
	sagaParkedAgain
)

// sagaApplied is what one committed handling did: its kind, and the instances it started and
// ended (for the telemetry).
type sagaApplied struct {
	kind           sagaKind
	started, ended int
}

// deliver runs one saga type with the conflict and handler retries, parking the event when it
// cannot be applied. Conflicts are the transient kind a wait can resolve; a handler failure gets
// two quick attempts and is then parked. The telemetry hears of every lost attempt, and of the
// handling once it committed.
func (r *sagaRuntime) deliver(ctx context.Context, typ *sagaTypeRuntime, msg sagaMessage, payload []byte) (sagaKind, error) {
	return r.attempts(ctx, typ, msg, payload, "", func(cause error, made int) (sagaKind, error) {
		return r.park(ctx, typ, msg, payload, cause, made)
	})
}

// attempts runs the attempts of one saga type's handling of msg (retryOf names the parked failure
// a re-apply deletes in each attempt's transaction, "" for a delivery) and hands the last failure
// and the attempts made to giveUp when they are exhausted. Conflicts are the transient kind a
// wait can resolve; a handler failure gets two quick attempts. The telemetry hears of every lost
// attempt, and of the handling once it committed.
func (r *sagaRuntime) attempts(ctx context.Context, typ *sagaTypeRuntime, msg sagaMessage, payload []byte,
	retryOf string, giveUp func(cause error, made int) (sagaKind, error)) (sagaKind, error) {
	settings := r.app.cfg.events
	tel := r.app.tel
	made, conflicts, failures := 0, 0, 0
	for {
		made++
		applied, err := r.applyOnce(ctx, typ, msg, payload, retryOf)
		if err == nil {
			switch applied.kind {
			case sagaHandled:
				for range applied.started {
					tel.sagaStarted(typ.name)
				}
				for range applied.ended {
					tel.sagaEnded(typ.name)
				}
				tel.sagaEvent(typ.name, sagaEventHandled)
			case sagaNoMatch:
				tel.sagaEvent(typ.name, sagaEventNoMatch)
			}
			return applied.kind, nil
		}
		if errors.Is(err, ErrConflict) {
			tel.sagaEvent(typ.name, sagaEventConflict)
			conflicts++
			if made >= settings.sagaAttempts {
				return giveUp(err, made)
			}
			r.app.log.Debug("a saga event conflicted; trying again",
				"saga", typ.name, "event", msg.id, "attempt", made, "error", err)
			if !settings.sleep(ctx, settings.sagaBackoff(conflicts+1)) {
				return sagaNoMatch, ctx.Err()
			}
			continue
		}
		failures++
		if failures >= min(settings.sagaHandlerAttempts, settings.sagaAttempts) {
			return giveUp(err, made)
		}
		r.app.log.Debug("a saga handler failed; trying again",
			"saga", typ.name, "event", msg.id, "attempt", made, "error", err)
		if !settings.sleep(ctx, settings.sagaHandlerPause) {
			return sagaNoMatch, ctx.Err()
		}
	}
}

// applyOnce is one transaction: the marker (or, for a re-apply, the parked failure's deletion),
// every matching instance, their state, dispatch and deadline changes. A marker recorded even
// when nothing matched keeps a redelivery from applying the event later, as the references do.
func (r *sagaRuntime) applyOnce(ctx context.Context, typ *sagaTypeRuntime, msg sagaMessage, payload []byte, retryOf string) (sagaApplied, error) {
	var started, ended int
	kind, err := r.applyTx(ctx, typ, msg, payload, retryOf, &started, &ended)
	if err != nil || kind != sagaHandled {
		return sagaApplied{kind: kind}, err
	}
	return sagaApplied{kind: kind, started: started, ended: ended}, nil
}

// applyTx is applyOnce's transaction; it adds the instances it starts and ends to started and
// ended. retryOf, when set, is the parked failure being re-applied: it is deleted in the
// transaction instead of the marker being recorded (parking left the marker), so of two re-applies
// one applies the event and the other finds it gone.
func (r *sagaRuntime) applyTx(ctx context.Context, typ *sagaTypeRuntime, msg sagaMessage, payload []byte, retryOf string, started, ended *int) (kind sagaKind, err error) {
	store := r.app.cfg.store
	if store == nil {
		return sagaNoMatch, errors.New("snodra: sagas need a message store")
	}
	txctx, tx, err := store.Begin(ctx)
	if err != nil {
		return sagaNoMatch, fmt.Errorf("begin the saga's transaction: %w", err)
	}
	defer func() {
		if rec := recover(); rec != nil {
			// A user association or a codec panicked: roll the attempt back like any failure,
			// so the marker's reservation never outlives it.
			_ = tx.Rollback(txctx)
			kind = sagaNoMatch
			err = fmt.Errorf("snodra: a saga handling of %s panicked: %v", typ.name, rec)
		}
	}()
	now := r.app.now()
	if retryOf != "" {
		deleted, err := store.Sagas().Failures.Delete(txctx, retryOf)
		if err != nil {
			_ = tx.Rollback(txctx)
			// Another re-apply may be deleting it: a conflict is retried.
			return sagaNoMatch, fmt.Errorf("delete the parked saga event: %w", err)
		}
		if !deleted {
			_ = tx.Rollback(txctx)
			return sagaGone, nil
		}
	} else {
		marker := "saga:" + typ.name + ":" + msg.id
		exists, err := store.Sagas().Markers.Exists(txctx, marker)
		if err != nil {
			_ = tx.Rollback(txctx)
			return sagaNoMatch, err
		}
		if exists {
			_ = tx.Rollback(txctx)
			return sagaDuplicate, nil
		}
		if err := store.Sagas().Markers.Insert(txctx, marker, msg.typeName, now); err != nil {
			_ = tx.Rollback(txctx)
			// The marker may be in flight in another transaction: a conflict is retried, not a
			// duplicate acknowledged (the other attempt may still roll back).
			return sagaNoMatch, fmt.Errorf("record the saga marker: %w", err)
		}
	}
	handlers := typ.handlers[msg.typeName]
	if len(handlers) == 0 {
		_ = tx.Rollback(txctx)
		if retryOf != "" {
			// The saga type no longer handles the event's type: the failure stays, with why.
			return sagaNoMatch, fmt.Errorf("snodra: saga type %s has no handler for %s", typ.name, msg.typeName)
		}
		return sagaNoMatch, nil
	}
	event, err := handlers[0].decode(r.app.cfg.codec, payload)
	if err != nil {
		_ = tx.Rollback(txctx)
		return sagaNoMatch, err
	}
	// The matched instances in a fixed order: by the handlers in registration order, then each
	// one's live instances in the store's order (oldest first), each instance where it first
	// appears; the owner of a SagaCommandFailed last when no association matched it.
	matched := map[string]*Saga{}
	var matchOrder []string
	match := func(doc *Saga) {
		if _, seen := matched[doc.ID]; !seen {
			matchOrder = append(matchOrder, doc.ID)
			matched[doc.ID] = doc
		}
	}
	handledBy := map[string]map[*sagaEventHandler]bool{}
	for _, handler := range handlers {
		if handler.byID || handler.value == nil {
			continue
		}
		value, ok := handler.value(event)
		if !ok {
			continue
		}
		live, err := store.Sagas().Sagas.FindLive(txctx, typ.name, handler.keyName, value)
		if err != nil {
			_ = tx.Rollback(txctx)
			return sagaNoMatch, err
		}
		for i := range live {
			doc := &live[i]
			match(doc)
			if handledBy[doc.ID] == nil {
				handledBy[doc.ID] = map[*sagaEventHandler]bool{}
			}
			handledBy[doc.ID][handler] = true
		}
	}
	if msg.typeName == commandFailedTypeName {
		failed, ok := event.(SagaCommandFailed)
		if !ok {
			_ = tx.Rollback(txctx)
			return sagaNoMatch, errors.New("snodra: a SagaCommandFailed event did not decode as one")
		}
		doc, err := store.Sagas().Sagas.FindByID(txctx, failed.SagaID)
		if err != nil {
			_ = tx.Rollback(txctx)
			return sagaNoMatch, err
		}
		if doc != nil && doc.Type == typ.name && !doc.Ended {
			match(doc)
			if handledBy[doc.ID] == nil {
				handledBy[doc.ID] = map[*sagaEventHandler]bool{}
			}
			for _, handler := range handlers {
				handledBy[doc.ID][handler] = true
			}
		}
	}
	planned := 0
	for _, id := range matchOrder {
		doc := matched[id]
		selected := selectedHandlers(handlers, handledBy[doc.ID])
		end, err := r.runInstance(txctx, typ, doc, nil, selected, event, msg, now)
		if err != nil {
			_ = tx.Rollback(txctx)
			return sagaNoMatch, err
		}
		if end {
			*ended++
		}
		planned++
	}
	// A forceNew start handler starts one instance per matching association, even when live
	// instances matched; it keeps no start key.
	for _, handler := range typ.start {
		if !handler.forceNew || handler.value == nil || handler.eventType != msg.typeName {
			continue
		}
		value, ok := handler.value(event)
		if !ok {
			continue
		}
		own := handlersFor(handlers, handler.keyName, value, event)
		end, err := r.runInstance(txctx, typ, nil, &sagaStart{key: handler.keyName, value: value, keyless: true},
			own, event, msg, now)
		if err != nil {
			_ = tx.Rollback(txctx)
			return sagaNoMatch, err
		}
		*started++
		if end {
			*ended++
		}
		planned++
	}
	if len(matched) == 0 {
		for _, handler := range typ.start {
			if handler.forceNew || handler.value == nil || handler.eventType != msg.typeName {
				continue
			}
			value, ok := handler.value(event)
			if !ok {
				continue
			}
			own := handlersFor(handlers, handler.keyName, value, event)
			end, err := r.runInstance(txctx, typ, nil, &sagaStart{key: handler.keyName, value: value},
				own, event, msg, now)
			if err != nil {
				_ = tx.Rollback(txctx)
				return sagaNoMatch, err
			}
			*started++
			if end {
				*ended++
			}
			planned++
			break
		}
	}
	if err := tx.Commit(txctx); err != nil {
		_ = tx.Rollback(txctx)
		return sagaNoMatch, fmt.Errorf("commit the saga's transaction: %w", err)
	}
	if planned == 0 {
		return sagaNoMatch, nil
	}
	return sagaHandled, nil
}

// sagaStart is the association a start handler used to create an instance. A keyless start
// (ForceNew) keeps no start key.
type sagaStart struct {
	key, value string
	keyless    bool
}

// selectedHandlers picks the handlers of one instance in registration order.
func selectedHandlers(handlers []*sagaEventHandler, selected map[*sagaEventHandler]bool) []*sagaEventHandler {
	out := make([]*sagaEventHandler, 0, len(selected))
	for _, handler := range handlers {
		if selected[handler] {
			out = append(out, handler)
		}
	}
	return out
}

// handlersFor is every handler of the event associated with key = value, in registration order.
func handlersFor(handlers []*sagaEventHandler, key, value string, event any) []*sagaEventHandler {
	out := make([]*sagaEventHandler, 0, len(handlers))
	for _, handler := range handlers {
		if handler.byID || handler.value == nil || handler.keyName != key {
			continue
		}
		if own, ok := handler.value(event); ok && own == value {
			out = append(out, handler)
		}
	}
	return out
}

// runInstance runs selected handlers on one instance (a new one when doc is nil), then writes its
// state, its dispatch entries and its deadline changes in ctx's transaction. ended is true when
// the handling ended the instance.
func (r *sagaRuntime) runInstance(ctx context.Context, typ *sagaTypeRuntime, doc *Saga, start *sagaStart,
	handlers []*sagaEventHandler, event any, msg sagaMessage, now time.Time) (ended bool, err error) {
	var state any
	version := int64(0)
	associations := []SagaAssociation{}
	created := now
	startKey := ""
	if doc != nil {
		state, err = typ.decodeState(doc.State)
		if err != nil {
			return false, fmt.Errorf("decode the state of saga %s: %w", doc.ID, err)
		}
		version = doc.Version + 1
		associations = append(associations, doc.Associations...)
		created = doc.CreatedAt
		if doc.StartKey != nil {
			startKey = *doc.StartKey
		}
	} else {
		state = typ.newState()
		if start != nil {
			associations = append(associations, SagaAssociation{Key: start.key, Value: start.value})
			if !start.keyless {
				startKey = sagaStartKey(typ.name, start.key, start.value)
			}
		}
	}
	id := ""
	if doc != nil {
		id = doc.ID
	} else {
		id = uuid.New()
	}
	saga := &SagaContext{app: r.app, sagaType: typ.name, id: id, version: version,
		correlationID: msg.correlationID, traceparent: msg.traceparent, now: now,
		associations: append([]SagaAssociation(nil), associations...)}
	handlerCtx := withHandling(ctx, sagaHandling(msg))
	for _, handler := range handlers {
		if err := callSagaHandler("event", msg.typeName, func() error {
			return handler.invoke(handlerCtx, saga, state, event)
		}); err != nil {
			return false, err
		}
		if handler.end {
			saga.end = true
		}
		if saga.end {
			break
		}
	}
	encoded, err := typ.encodeState(state)
	if err != nil {
		return false, fmt.Errorf("encode the state of saga %s: %w", id, err)
	}
	keptStart := ""
	if startKey != "" {
		for _, association := range saga.associations {
			if sagaStartKey(typ.name, association.Key, association.Value) == startKey {
				keptStart = startKey
				break
			}
		}
	}
	next := &Saga{ID: id, Type: typ.name, State: encoded, Associations: saga.associations,
		Version: version, CreatedAt: created, UpdatedAt: now, Ended: saga.end}
	if keptStart != "" {
		next.StartKey = &keptStart
	}
	if saga.end {
		next.EndedAt = now
	}
	store := r.app.cfg.store
	if doc == nil {
		if err := store.Sagas().Sagas.Insert(ctx, *next); err != nil {
			return false, err
		}
	} else {
		if ok, err := store.Sagas().Sagas.Update(ctx, *next, doc.Version); err != nil {
			return false, err
		} else if !ok {
			return false, fmt.Errorf("%w: saga %s changed while handling", ErrConflict, id)
		}
	}
	for _, op := range saga.deadlineOps {
		switch {
		case op.schedule != nil:
			if err := store.Sagas().Deadlines.Insert(ctx, *op.schedule); err != nil {
				return false, err
			}
		case op.cancelID != "":
			if err := store.Sagas().Deadlines.Cancel(ctx, id, op.cancelID, now); err != nil {
				return false, err
			}
		case op.cancelName != "":
			if err := store.Sagas().Deadlines.CancelByName(ctx, id, op.cancelName, now); err != nil {
				return false, err
			}
		}
	}
	if len(saga.entries) > 0 {
		if err := store.Sagas().Dispatch.Record(ctx, saga.entries); err != nil {
			return false, err
		}
	}
	if saga.end {
		if err := store.Sagas().Deadlines.CancelAll(ctx, id, now); err != nil {
			return false, err
		}
	}
	return saga.end, nil
}

// callSagaHandler runs one handler, turning a panic into an error so the event is retried and
// parked (or the deadline's claim lapses) instead of taking the process down.
func callSagaHandler(kind, name string, invoke func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("snodra: a saga %s handler for %s panicked: %v", kind, name, r)
		}
	}()
	return invoke()
}

// sagaHandling is the context a saga handler sees: the delivered message, its correlation and
// its valid trace (none for a deadline's handling), and no caller identity.
func sagaHandling(msg sagaMessage) *handling {
	scope := &handling{saga: true, event: true, info: MessageInfo{
		ID: msg.id, Type: msg.typeName, CorrelationID: msg.correlationID, Headers: copyStringMap(msg.headers),
	}}
	if msg.traceparent != "" && traceparent.Valid(msg.traceparent) {
		scope.traceparent = msg.traceparent
	}
	return scope
}

// park records the event as a saga failure with its marker, unless the marker exists already.
func (r *sagaRuntime) park(ctx context.Context, typ *sagaTypeRuntime, msg sagaMessage, payload []byte, cause error, attempts int) (sagaKind, error) {
	store := r.app.cfg.store
	txctx, tx, err := store.Begin(ctx)
	if err != nil {
		return sagaNoMatch, err
	}
	now := r.app.now()
	marker := "saga:" + typ.name + ":" + msg.id
	exists, err := store.Sagas().Markers.Exists(txctx, marker)
	if err != nil {
		_ = tx.Rollback(txctx)
		return sagaNoMatch, err
	}
	if exists {
		_ = tx.Rollback(txctx)
		return sagaDuplicate, nil
	}
	if err := store.Sagas().Markers.Insert(txctx, marker, msg.typeName, now); err != nil {
		_ = tx.Rollback(txctx)
		return sagaNoMatch, fmt.Errorf("record the saga's failure marker: %w", err)
	}
	headers := copyStringMap(msg.headers)
	if headers == nil {
		headers = map[string]string{}
	}
	if headers[HeaderCorrelationID] == "" {
		headers[HeaderCorrelationID] = msg.correlationID
	}
	failure := SagaFailure{ID: typ.name + ":" + msg.id, SagaType: typ.name, EventID: msg.id,
		EventType: msg.typeName, Payload: string(payload), Headers: headers,
		Error: cutSagaError(cause), Attempts: attempts, FirstFailedAt: now, LastFailedAt: now}
	if err := store.Sagas().Failures.Save(txctx, failure); err != nil {
		_ = tx.Rollback(txctx)
		return sagaNoMatch, err
	}
	if err := tx.Commit(txctx); err != nil {
		_ = tx.Rollback(txctx)
		return sagaNoMatch, err
	}
	r.app.tel.sagaEvent(typ.name, sagaEventParked)
	r.app.log.Error("a saga event could not be applied and was parked",
		"saga", typ.name, "event", msg.id, "type", msg.typeName, "attempts", attempts, "error", cause)
	return sagaHandled, nil
}

// reapply re-delivers the parked failure to its saga type, which this service runs (the caller
// checked): the type's handlers run again with the delivery's retries, chosen as a delivery
// chooses them; each attempt deletes the failure in the transaction that applies the event and
// ignores the marker parking left. applied is true when the event was applied (or matched no
// instance and started none); false when the failure was gone meanwhile or failed again, in which
// case it stays with its attempts increased and the new error. The telemetry counts the handling
// as a delivery's: the instances started and ended, the handled or no-match outcome, each lost
// conflict; failing again is not a second parking. The error is a store failure, or ctx ending
// (then nothing about the failure was recorded).
func (r *sagaRuntime) reapply(ctx context.Context, typ *sagaTypeRuntime, failure SagaFailure) (applied bool, err error) {
	correlation := failure.Headers[HeaderCorrelationID]
	if correlation == "" {
		correlation = failure.EventID
	}
	msg := sagaMessage{id: failure.EventID, typeName: failure.EventType, correlationID: correlation,
		traceparent: validTraceparent(failure.Headers), headers: failure.Headers}
	kind, err := r.attempts(ctx, typ, msg, []byte(failure.Payload), failure.ID, func(cause error, made int) (sagaKind, error) {
		if err := ctx.Err(); err != nil {
			return sagaGone, err
		}
		return r.parkAgain(ctx, failure, cause, made)
	})
	if err != nil {
		return false, err
	}
	switch kind {
	case sagaHandled, sagaNoMatch:
		r.app.log.Info("re-applied a parked saga event", "saga", typ.name, "event", failure.EventID, "failure", failure.ID)
		return true, nil
	}
	return false, nil
}

// parkAgain records that a re-applied failure failed all its attempts again: its attempts grow by
// attempts, its error and last failure are replaced. A failure discarded or retried meanwhile is
// not brought back.
func (r *sagaRuntime) parkAgain(ctx context.Context, failure SagaFailure, cause error, attempts int) (sagaKind, error) {
	store := r.app.cfg.store
	write, cancel := r.app.storeCall(ctx)
	defer cancel()
	txctx, tx, err := store.Begin(write)
	if err != nil {
		return sagaParkedAgain, err
	}
	still, err := store.Sagas().Failures.FailedAgain(txctx, failure.ID, cutSagaError(cause), attempts, r.app.now())
	if err != nil {
		_ = tx.Rollback(txctx)
		return sagaParkedAgain, err
	}
	if err := tx.Commit(txctx); err != nil {
		_ = tx.Rollback(txctx)
		return sagaParkedAgain, err
	}
	if still {
		r.app.log.Error("a parked saga event failed again", "saga", failure.SagaType, "event", failure.EventID,
			"attempts", attempts, "error", cause)
	} else {
		r.app.log.Warn("a parked saga event failed again, and was discarded or retried meanwhile",
			"saga", failure.SagaType, "event", failure.EventID, "error", cause)
	}
	return sagaParkedAgain, nil
}

func cutSagaError(err error) string {
	return cutChars(err.Error(), 2000)
}

// sagaStartKey builds "<type>|<key>=<value>" with %, | and = escaped in every part.
func sagaStartKey(typeName, key, value string) string {
	escape := func(part string) string {
		part = strings.ReplaceAll(part, "%", "%25")
		part = strings.ReplaceAll(part, "|", "%7C")
		return strings.ReplaceAll(part, "=", "%3D")
	}
	return escape(typeName) + "|" + escape(key) + "=" + escape(value)
}

// validTraceparent is the delivered event's traceparent when it is valid, else "".
func validTraceparent(headers map[string]string) string {
	if tp := headers[HeaderTraceparent]; tp != "" && traceparent.Valid(tp) {
		return tp
	}
	return ""
}

// sagaCount is the sagas' last count in the message store, read by the gauges: the live instances
// per saga type and the pending dispatch entries (the saga gauges sampler), and the overdue
// deadlines per name (the deadline scheduler, after each poll). Each map is replaced whole, never
// changed once stored.
type sagaCount struct {
	sampled atomic.Bool // active and pending were counted once at least
	active  atomic.Pointer[map[string]int64]
	pending atomic.Int64
	due     atomic.Pointer[map[string]int64]
}

// gauges writes the last count into g; nothing before the first one.
func (c *sagaCount) gauges(g *Gauges) {
	if c.sampled.Load() {
		g.SagasSampled = true
		if active := c.active.Load(); active != nil {
			g.SagasActive = *active
		}
		g.SagaDispatchPending = c.pending.Load()
	}
	if due := c.due.Load(); due != nil {
		g.DeadlinesDue = *due
	}
}

// withSeen is counts with every key of seen that it lacks at 0, and adds counts' keys to seen: a
// saga type or deadline name counted once keeps its gauge, at 0 when it has nothing any more.
func withSeen(counts map[string]int64, seen map[string]struct{}) map[string]int64 {
	out := make(map[string]int64, len(seen)+len(counts))
	for key := range seen {
		out[key] = 0
	}
	maps.Copy(out, counts)
	for key := range counts {
		seen[key] = struct{}{}
	}
	return out
}

// sagaGaugesSampler counts the live saga instances per type and the pending dispatch entries in
// the message store, at once and then every sagaGaugesSample, for the saga gauges. It runs only in
// an instance with saga types, for an Instrumentation that asked for the count. A failed count is
// logged and keeps the last values.
func (a *App) sagaGaugesSampler(ctx context.Context) error {
	interval := max(a.cfg.timings.sagaGaugesSample, time.Millisecond)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	// The saga types of this service have their gauge from the first count, at 0 when they have
	// no live instance.
	seen := map[string]struct{}{}
	for _, typ := range a.sagaTypes {
		seen[typ.name] = struct{}{}
	}
	for {
		a.sampleSagaGauges(ctx, seen)
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// sampleSagaGauges is one count of the live instances and the pending dispatch entries.
func (a *App) sampleSagaGauges(ctx context.Context, seen map[string]struct{}) {
	sagas := a.cfg.store.Sagas()
	live, err := sagas.Sagas.CountLiveByType(ctx)
	if err != nil {
		if ctx.Err() == nil {
			a.log.Warn("counting the live sagas failed, keeping the last values", "error", err)
		}
		return
	}
	active := withSeen(live, seen)
	a.sagaCount.active.Store(&active)
	pending, err := sagas.Dispatch.Pending(ctx)
	if err != nil {
		if ctx.Err() == nil {
			a.log.Warn("counting the pending saga dispatch entries failed, keeping the last value", "error", err)
		}
		return
	}
	a.sagaCount.pending.Store(pending)
	a.sagaCount.sampled.Store(true)
}
