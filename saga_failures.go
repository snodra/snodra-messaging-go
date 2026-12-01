package snodra

import (
	"context"
	"errors"
	"fmt"
)

// SagaFailures administers the parked saga events (saga_failures) from the service's own code: an
// event whose saga handler failed all its attempts waits there until the cause is fixed, then is
// retried (re-delivered to the saga type that failed, applied once) or discarded. Get it from
// [App.SagaFailures].
//
// A retry runs the type's handlers again with the delivery's retries, choosing them as a delivery
// does; it ignores the type's marker (which parking left by design) and deletes the failure in
// the same transaction that applies the event, so two retries apply it once (on one instance the
// retries of one failure also wait for each other). A failure that fails again stays, with its
// attempts increased and the new error. A discarded event keeps its marker: redelivering its
// record does not apply it either. A retry of a saga type this service does not run (or before
// the app started) fails with an error wrapping [ErrInvalid] that names it, and writes nothing:
// the parked event keeps its error. Any other error is the store's or the context's.
//
// Every call takes the caller's context and honours its cancellation; each store call outside a
// retry's transaction is also bounded (5 s). A retry runs the saga's handlers on the calling
// goroutine, in transactions that also end when the app's hard stop ends the handlers; a retry
// ended so (or by its context) leaves the failure as it was. The per-failure wait is not
// re-entrant: a saga handler must not retry or discard the failure being re-applied, which would
// wait for itself until its context ends.
type SagaFailures struct {
	app *App
}

// SagaFailures is the administration of the service's parked saga events.
func (a *App) SagaFailures() *SagaFailures { return &SagaFailures{app: a} }

// List returns the parked events of saga type sagaType ("" for every type), the longest waiting
// first.
func (f *SagaFailures) List(ctx context.Context, sagaType string) ([]SagaFailure, error) {
	store, err := f.app.sagaFailureStore(ctx)
	if err != nil {
		return nil, err
	}
	read, cancel := f.app.storeCall(ctx)
	defer cancel()
	return store.List(read, sagaType)
}

// Retry re-delivers the parked event id ("<sagaType>:<eventId>"); true when it was applied, false
// when there is no such failure or it failed again.
func (f *SagaFailures) Retry(ctx context.Context, id string) (bool, error) {
	store, err := f.app.sagaFailureStore(ctx)
	if err != nil {
		return false, err
	}
	return f.app.retrySagaFailure(ctx, store, id)
}

// RetryAll retries every parked event of saga type sagaType and returns how many were applied. It
// fails, touching none, when sagaType does not run in this service and has parked events. When
// the context ends part-way, the count so far comes with its error.
func (f *SagaFailures) RetryAll(ctx context.Context, sagaType string) (int, error) {
	a := f.app
	store, err := a.sagaFailureStore(ctx)
	if err != nil {
		return 0, err
	}
	if sagaType == "" {
		return 0, fmt.Errorf("%w: RetryAll needs a saga type", ErrInvalid)
	}
	read, cancel := a.storeCall(ctx)
	parked, err := store.List(read, sagaType)
	cancel()
	if err != nil {
		return 0, err
	}
	if len(parked) == 0 {
		return 0, nil
	}
	if _, err := a.runningSagaType(sagaType, fmt.Sprintf("its parked events (%d) are left as they were", len(parked))); err != nil {
		return 0, err
	}
	applied := 0
	for _, failure := range parked {
		ok, err := a.retrySagaFailure(ctx, store, failure.ID)
		if err != nil {
			return applied, err
		}
		if ok {
			applied++
		}
	}
	return applied, nil
}

// Discard drops the parked event id without applying it; false when there was none.
func (f *SagaFailures) Discard(ctx context.Context, id string) (bool, error) {
	a := f.app
	store, err := a.sagaFailureStore(ctx)
	if err != nil {
		return false, err
	}
	unlock, err := a.adminLocks.lock(ctx, sagaFailureLockKey(id), 0)
	if err != nil {
		return false, err
	}
	defer unlock()
	write, cancel := a.storeCall(ctx)
	defer cancel()
	deleted, err := store.Delete(write, id)
	if err != nil || !deleted {
		return false, err
	}
	a.log.Info("discarded a parked saga event", "failure", id)
	return true, nil
}

// retrySagaFailure re-applies the failure id when it is still parked; it reads the failure again
// once the retries of id on this instance let it.
func (a *App) retrySagaFailure(ctx context.Context, store SagaFailureStore, id string) (bool, error) {
	unlock, err := a.adminLocks.lock(ctx, sagaFailureLockKey(id), 0)
	if err != nil {
		return false, err
	}
	defer unlock()
	read, cancel := a.storeCall(ctx)
	failure, err := store.Find(read, id)
	cancel()
	if err != nil || failure == nil {
		return false, err
	}
	typ, err := a.runningSagaType(failure.SagaType, "parked event "+id+" is left as it was")
	if err != nil {
		return false, err
	}
	// The saga's handlers run on the caller's context, ended also by the app's hard stop.
	running, stop := a.untilHardStop(ctx)
	defer stop()
	return a.sagaRuntime.reapply(running, typ, *failure)
}

// sagaFailureStore is the message store's saga failures, refusing a context that ended.
func (a *App) sagaFailureStore(ctx context.Context) (SagaFailureStore, error) {
	if a.cfg.store == nil {
		return nil, errors.New("snodra: the parked saga events need a message store")
	}
	store := a.cfg.store.Sagas().Failures
	if store == nil {
		return nil, fmt.Errorf("snodra: the message store has no saga failures port: %w", ErrUnsupported)
	}
	return store, ctx.Err()
}

// runningSagaType is the saga type name when this service runs it; an error naming it and what
// was left (left) otherwise.
func (a *App) runningSagaType(name, left string) (*sagaTypeRuntime, error) {
	a.mu.Lock()
	started := a.started
	a.mu.Unlock()
	if started && a.sagaRuntime != nil {
		if typ := a.sagaRuntime.byName[name]; typ != nil {
			return typ, nil
		}
	}
	return nil, fmt.Errorf("%w: saga type %q does not run in this service (or the app has not started): %s",
		ErrInvalid, name, left)
}
