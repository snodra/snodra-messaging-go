package snodra

import (
	"context"
	"errors"
	"fmt"
)

// SagaCommandFailedReason says why a command a saga sent was given up on.
type SagaCommandFailedReason string

const (
	// SagaCommandFailedNoHandler: nobody handles the command type (a service without a hub).
	SagaCommandFailedNoHandler SagaCommandFailedReason = "NO_HANDLER"
	// SagaCommandFailedDenied: the handler requires an authenticated caller, and a saga command
	// has none.
	SagaCommandFailedDenied SagaCommandFailedReason = "DENIED"
	// SagaCommandFailedInvalid: the handler could not read the payload.
	SagaCommandFailedInvalid SagaCommandFailedReason = "INVALID"
	// SagaCommandFailedFailed: the handler failed (any other error).
	SagaCommandFailedFailed SagaCommandFailedReason = "FAILED"
	// SagaCommandFailedUnknownOutcome: an idempotent adapter cannot tell whether its external
	// call happened.
	SagaCommandFailedUnknownOutcome SagaCommandFailedReason = "UNKNOWN_OUTCOME"
	// SagaCommandFailedExhausted: a transient failure lasted through all the relay's attempts.
	SagaCommandFailedExhausted SagaCommandFailedReason = "EXHAUSTED"
)

// String returns the stored reason.
func (r SagaCommandFailedReason) String() string { return string(r) }

const commandFailedTypeName = "snodra.SagaCommandFailed"

// SagaCommandFailed is the local event a saga receives when a command it recorded was given up
// on. It is never published to the event store. Its message id is "failed:<sagaId>:<seq>", from
// which its processed-event markers are built; it reaches the instance that sent the command by
// SagaID, without an association.
type SagaCommandFailed struct {
	// SagaID is the id of the saga that sent the command.
	SagaID string `json:"sagaId"`
	// CommandType is the command's wire type name.
	CommandType string `json:"commandType"`
	// IdempotencyKey is the failed command's entry id, "<sagaId>:<seq>".
	IdempotencyKey string `json:"idempotencyKey"`
	// Reason is why the command was given up.
	Reason SagaCommandFailedReason `json:"reason"`
	// Message is why, for people.
	Message string `json:"message"`
}

// MessageType is the event's wire type name.
func (SagaCommandFailed) MessageType() string { return commandFailedTypeName }

// deliverNotice delivers the pending failure notice of a claimed dispatch entry, or clears the
// claim when the entry has none. A notice that cannot be delivered is retried with the command's
// backoff and attempts; after the last attempt it is logged and dropped. A notice nothing handled
// (no saga took it, no ordinary handler handles it) and one dropped are counted.
func (r *sagaRelay) deliverNotice(ctx context.Context, entry SagaDispatch) {
	if entry.Kind != DispatchCommand || entry.FailureReason == "" || !entry.NoticePending {
		_ = r.app.cfg.store.Sagas().Dispatch.ClearNotice(ctx, entry.ID)
		return
	}
	app := r.app
	failed := SagaCommandFailed{SagaID: entry.SagaID, CommandType: entry.Type,
		IdempotencyKey: entry.ID, Reason: SagaCommandFailedReason(entry.FailureReason),
		Message: entry.FailureMessage}
	payload, err := app.cfg.codec.Marshal(failed)
	if err != nil {
		_ = app.cfg.store.Sagas().Dispatch.ClearNotice(ctx, entry.ID)
		return
	}
	messageID := "failed:" + entry.ID
	correlation, present := entry.Headers[sagaCorrelationHeader]
	if !present {
		correlation = entry.ID
	}
	headers := map[string]string{HeaderID: messageID, HeaderType: commandFailedTypeName, HeaderCorrelationID: correlation,
		HeaderSchemaVersion: "1"}
	outcome, err := app.dispatchLocalEvent(ctx, commandFailedTypeName, payload, messageID, correlation, "", headers)
	if err != nil {
		attempts := entry.NoticeAttempts + 1
		if attempts >= app.cfg.events.sagaDispatchTries {
			app.log.Error("gave up delivering a saga command failure notice", "saga", entry.SagaID,
				"entry", entry.ID, "attempts", attempts, "error", err)
			app.tel.sagaCommandFailure(entry.Type, entry.FailureReason)
			_ = app.cfg.store.Sagas().Dispatch.ClearNotice(ctx, entry.ID)
			return
		}
		next := app.now().Add(sagaDispatchWait(app.cfg.events, attempts))
		_ = app.cfg.store.Sagas().Dispatch.ScheduleNoticeRetry(ctx, entry.ID, attempts, next)
		app.log.Warn("delivering a saga command failure notice failed; trying again",
			"saga", entry.SagaID, "entry", entry.ID, "attempt", attempts, "next", next, "error", err)
		return
	}
	if outcome == localNoInterest || outcome == localUnclaimed {
		app.tel.sagaCommandFailure(entry.Type, entry.FailureReason)
		app.log.Error("a saga command failure notice reached no handler", "type", commandFailedTypeName,
			"message", messageID)
	}
	_ = app.cfg.store.Sagas().Dispatch.ClearNotice(ctx, entry.ID)
}

// localOutcome is what [App.dispatchLocalEvent] did with an event.
type localOutcome int

const (
	// localHandled: an ordinary handler ran now, or the saga stage ran.
	localHandled localOutcome = iota
	// localDuplicate: every ordinary handler had run for this id already and no saga is
	// interested: nothing was done.
	localDuplicate
	// localNoInterest: no ordinary handler and no saga wants the type: nothing was done and no
	// marker written.
	localNoInterest
	// localUnclaimed: no ordinary handler, and the sagas interested in the type applied it to no
	// instance.
	localUnclaimed
	// localSkipped: the event names another version of its type than every interested handler and
	// saga consumes: nothing was done and no marker written.
	localSkipped
)

// dispatchLocalEvent runs an event inside this service, never publishing it: the ordinary event
// handlers of every processor (default first, each in its own transaction under its marker
// processor:<name>:<messageID>), then the saga stage. It is how a saga command's failure notice
// and an event from outside ([AcceptExternal]) reach the service.
//
// The event's version is its headers' [HeaderSchemaVersion] (absent reads as 1; a malformed one
// is an error): the processors and the sagas that consume another version of the type are left
// out, and when that leaves nothing of what wanted the type the outcome is localSkipped.
//
// A stage-1 failure does not hide the event from the other processors or from the sagas: it is
// held until they ran and then returned (with any later failure joined to it). A repeat applies
// nothing twice because the markers decide.
func (a *App) dispatchLocalEvent(ctx context.Context, typeName string, payload []byte, messageID, correlation, trace string, headers map[string]string) (localOutcome, error) {
	version, ok := headerVersion(headers, HeaderSchemaVersion)
	if !ok {
		return localNoInterest, fmt.Errorf("%w: the %s header %q of the event %s is not a version",
			ErrInvalid, HeaderSchemaVersion, headers[HeaderSchemaVersion], messageID)
	}
	var stage1 []*processor
	wanting := false
	for _, p := range a.processors {
		if len(p.handlers[typeName]) == 0 {
			continue
		}
		wanting = true
		if consumed, _ := a.registeredEventVersion(p, typeName); consumed == version {
			stage1 = append(stage1, p)
		}
	}
	sagaInterested := a.sagaRuntime != nil && a.sagaRuntime.interested(typeName)
	saga := sagaInterested
	if consumed, known := a.sagaRuntime.eventVersion(typeName); saga && known && consumed != version {
		saga = false
	}
	if len(stage1) == 0 && !saga {
		if wanting || sagaInterested {
			return localSkipped, nil
		}
		return localNoInterest, nil
	}
	ran := false
	var failures []error
	for _, p := range stage1 {
		recorded, err := a.localStage1(ctx, p, typeName, payload, messageID, trace, headers)
		if err != nil {
			// Held until the other processors and the sagas ran.
			failures = append(failures, err)
			continue
		}
		ran = ran || recorded
	}
	reached := false
	if saga {
		msg := sagaMessage{id: messageID, typeName: typeName, correlationID: correlation,
			traceparent: trace, headers: headers}
		var err error
		if reached, err = a.sagaRuntime.process(ctx, msg, payload); err != nil {
			failures = append(failures, err)
		}
	}
	switch {
	case len(failures) == 1:
		return localHandled, failures[0]
	case len(failures) > 1:
		return localHandled, errors.Join(failures...)
	case len(stage1) > 0 && !ran && !saga:
		return localDuplicate, nil
	case len(stage1) == 0 && !reached:
		return localUnclaimed, nil
	}
	return localHandled, nil
}

// localStage1 runs processor p's handlers of the event in one transaction under its marker;
// recorded is false when the marker existed already (nothing ran).
func (a *App) localStage1(ctx context.Context, p *processor, typeName string, payload []byte, messageID, trace string, headers map[string]string) (recorded bool, err error) {
	txctx, tx, err := a.cfg.store.Begin(ctx)
	if err != nil {
		return false, err
	}
	marker := ProcessorMarker(p.name, messageID)
	recorded, err = a.cfg.store.Processed().Record(txctx, ProcessedMarker{ID: marker, Type: typeName,
		ProcessedAt: a.now(), Processor: p.name})
	if err != nil || !recorded {
		_ = tx.Rollback(txctx)
		return false, err
	}
	scope := eventHandling(messageID, typeName, headers)
	scope.traceparent = trace
	handlerCtx := withHandling(txctx, scope)
	for _, handler := range p.handlers[typeName] {
		if err := handler.call(handlerCtx, a.cfg.codec, payload); err != nil {
			_ = tx.Rollback(txctx)
			return false, err
		}
	}
	if err := tx.Commit(txctx); err != nil {
		_ = tx.Rollback(txctx)
		return false, err
	}
	return true, nil
}
