package snodra

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrDeadLettersNotKept is the error of every [DeadLetters] call when the instance keeps no dead
// letters: its dead-letter mode is not [DeadLetterModeCollection] (in the modes event-store and
// log there is nothing to list, retry or discard), or it has no message store.
var ErrDeadLettersNotKept = errors.New("snodra: dead letters are not kept")

// DeadLetters administers the dead letters from the service's own code (its admin endpoints, a
// tool): the operations the hub's processor controls offer, run by the same code. Get it from
// [App.DeadLetters].
//
// It works on any instance of the service, but only for the processors this instance runs (one
// with an event handler in it, and the default processor when sagas run) once the app started:
// a call naming another processor, or a letter of one, fails with an error wrapping [ErrInvalid]
// that names it, and changes nothing. Outside mode collection (or without a message store) every
// call fails with [ErrDeadLettersNotKept]. Any other error is the store's or the context's.
//
// Every call takes the caller's context and honours its cancellation; each store call outside a
// retry's transaction is also bounded (5 s). A retry runs the letter's handlers on the calling
// goroutine, in a transaction that also ends when the app's hard stop ends the handlers.
//
//   - [DeadLetters.Retry] runs the letter's processor's stage 1 (all its handlers for the type,
//     under the processor's marker) once, in one transaction with the letter's deletion: handled
//     and deleted commit together or not at all. Stage 2 (the sagas) does not run again: it ran
//     when the record was consumed. An idempotent event handler runs through its record, as on a
//     delivery: a body that succeeded before is not run again.
//   - [DeadLetters.RetryAll] retries a processor's letters per key in position order, stopping a
//     key at its first failure; then the keyless ones.
//   - [DeadLetters.Discard] deletes a letter; discarding a key's head lets the next letter of the
//     key be retried.
//
// A key stays blocked for new records while any of its letters is parked (retry or discard them
// all to drain it); a letter whose retention passes unblocks its key.
//
// A letter is applied at most once: the marker and the letter's deletion commit together, so of
// two retries (two callers, or this one and the hub's control) one applies it and the other finds
// it gone or handled; on one instance the retries and discards of one letter also wait for each
// other. That wait is not re-entrant: a handler must not retry or discard the letter it is
// handling, which would wait for itself until its context ends.
// See https://snodra.damoreira.com/docs/library-authors/protocol/ (Processor control).
type DeadLetters struct {
	app *App
}

// DeadLetters is the administration of the instance's dead letters.
func (a *App) DeadLetters() *DeadLetters { return &DeadLetters{app: a} }

// RetryOutcome is what [DeadLetters.Retry] did with a letter. Its zero value is none of them: the
// RetryResult returned with an error.
type RetryOutcome int

const (
	// RetryRetried: stage 1 ran and committed together with the letter's deletion.
	RetryRetried RetryOutcome = iota + 1
	// RetryDuplicate: the processor's marker existed already (stage 1 had run): the letter was
	// deleted.
	RetryDuplicate
	// RetryFailed: stage 1 failed again; the letter stays with Attempts + 1, the new error, the
	// new last attempt and reason HANDLER_FAILED. RetryResult.Message says why.
	RetryFailed
	// RetryBlocked: an earlier letter of its key (RetryResult.HeadID, the earliest position) is
	// still parked: retry or discard that one first. Nothing changed.
	RetryBlocked
	// RetrySkipped: the letter's snodra-schema-version names another version than the one its
	// processor consumes for the type (the consumer skips such a record): the letter was deleted
	// and the handlers did not run. RetryResult.LetterVersion and ConsumedVersion say which.
	RetrySkipped
	// RetryNotRetriable: an INVALID letter (or one whose version header is not a version) cannot
	// be retried, only discarded.
	RetryNotRetriable
	// RetryNotFound: no such letter (never parked, discarded, retried or expired).
	RetryNotFound
)

// String names the outcome as the protocol's DeadLetterRetryOutcome.result does.
func (o RetryOutcome) String() string {
	switch o {
	case RetryRetried:
		return retryRetried
	case RetryDuplicate:
		return retryDuplicate
	case RetryFailed:
		return retryFailed
	case RetryBlocked:
		return retryBlocked
	case RetrySkipped:
		return retrySkipped
	case RetryNotRetriable:
		return retryNotRetriable
	case RetryNotFound:
		return retryNotFound
	}
	return fmt.Sprintf("RetryOutcome(%d)", int(o))
}

// RetryResult is what [DeadLetters.Retry] did with a letter: its outcome and that outcome's
// details.
type RetryResult struct {
	Outcome RetryOutcome
	// Message is why the retry failed (RetryFailed), or why a letter is not retriable when there
	// is more to say than its reason.
	Message string
	// HeadID is the earlier letter of the key that blocks this one (RetryBlocked).
	HeadID string
	// LetterVersion is the version the letter names and ConsumedVersion the one its processor
	// consumes for the type (RetrySkipped).
	LetterVersion   uint32
	ConsumedVersion uint32
}

// RetryAllResult is what [DeadLetters.RetryAll] did: letters retried (or duplicates), failed,
// blocked behind a failure of their key, and skipped (INVALID, gone meanwhile, or of another
// version).
type RetryAllResult struct{ Retried, Failed, Blocked, Skipped int }

// defaultDeadLetterList is how many letters List returns when its limit is 0.
const defaultDeadLetterList = 100

// List returns the letters of processor ("" for every processor's) oldest first: by the time
// they were parked, then id; at most limit (0 for 100).
func (d *DeadLetters) List(ctx context.Context, processor string, limit int) ([]DeadLetter, error) {
	a := d.app
	if err := a.deadLettersKept(ctx); err != nil {
		return nil, err
	}
	if limit < 0 {
		return nil, fmt.Errorf("%w: limit must be 0 (for %d) or more, was %d", ErrInvalid, defaultDeadLetterList, limit)
	}
	if limit == 0 {
		limit = defaultDeadLetterList
	}
	if processor != "" {
		if _, err := a.runningProcessor(processor); err != nil {
			return nil, err
		}
	}
	bounded, cancel := a.storeCall(ctx)
	defer cancel()
	return a.cfg.store.DeadLetters().List(bounded, processor, limit)
}

// Get returns the letter id; ok is false when there is none.
func (d *DeadLetters) Get(ctx context.Context, id string) (DeadLetter, bool, error) {
	letter, err := d.app.ownLetter(ctx, id)
	if err != nil || letter == nil {
		return DeadLetter{}, false, err
	}
	return *letter, true, nil
}

// Count is how many letters processor ("" for every processor) has.
func (d *DeadLetters) Count(ctx context.Context, processor string) (int64, error) {
	a := d.app
	if err := a.deadLettersKept(ctx); err != nil {
		return 0, err
	}
	if processor != "" {
		if _, err := a.runningProcessor(processor); err != nil {
			return 0, err
		}
	}
	bounded, cancel := a.storeCall(ctx)
	defer cancel()
	return a.cfg.store.DeadLetters().Count(bounded, processor)
}

// Retry retries the letter id once; see [RetryOutcome] and [DeadLetters]. The error is a store
// failure, the caller's context (or the app's hard stop) ending, or a letter of a processor this
// instance does not run ([ErrInvalid]); with an error the result is the zero RetryResult.
func (d *DeadLetters) Retry(ctx context.Context, id string) (RetryResult, error) {
	a := d.app
	letter, err := a.ownLetter(ctx, id)
	if err != nil {
		return RetryResult{}, err
	}
	if letter == nil {
		return RetryResult{Outcome: RetryNotFound}, nil
	}
	p, err := a.runningProcessor(letter.Processor)
	if err != nil {
		return RetryResult{}, err
	}
	txBase, stop := a.untilHardStop(ctx)
	defer stop()
	return a.retryDeadLetter(ctx, adminRun{txBase: txBase}, p, id)
}

// RetryAll retries every letter of processor: per key in position order (the keys in the order
// of their head's parking time, then id), a key stopping at its first failure (its later letters
// count as blocked); then the keyless letters by parking time, then id. When the context ends
// part-way, the counts so far come with its error.
func (d *DeadLetters) RetryAll(ctx context.Context, processor string) (RetryAllResult, error) {
	a := d.app
	if err := a.deadLettersKept(ctx); err != nil {
		return RetryAllResult{}, err
	}
	p, err := a.runningProcessor(processor)
	if err != nil {
		return RetryAllResult{}, err
	}
	txBase, stop := a.untilHardStop(ctx)
	defer stop()
	return a.retryAllDeadLetters(ctx, adminRun{txBase: txBase}, p)
}

// Discard deletes the letter id without running anything; false when there was none.
func (d *DeadLetters) Discard(ctx context.Context, id string) (bool, error) {
	a := d.app
	letter, err := a.ownLetter(ctx, id)
	if err != nil || letter == nil {
		return false, err
	}
	return a.discardDeadLetter(ctx, adminRun{}, letter.Processor, id)
}

// deadLettersKept refuses every dead-letter call outside mode collection or without a message
// store, then a context that ended.
func (a *App) deadLettersKept(ctx context.Context) error {
	if mode := a.cfg.events.deadLetterMode; mode != DeadLetterModeCollection {
		return fmt.Errorf("%w in mode %s: there is nothing to list, retry or discard", ErrDeadLettersNotKept, mode)
	}
	if a.cfg.store == nil {
		return fmt.Errorf("%w: the instance has no message store", ErrDeadLettersNotKept)
	}
	return ctx.Err()
}

// ownLetter is the letter id, nil when there is none; an error when it belongs to a processor
// this instance does not run.
func (a *App) ownLetter(ctx context.Context, id string) (*DeadLetter, error) {
	if err := a.deadLettersKept(ctx); err != nil {
		return nil, err
	}
	bounded, cancel := a.storeCall(ctx)
	defer cancel()
	letter, err := a.cfg.store.DeadLetters().Get(bounded, id)
	if err != nil || letter == nil {
		return nil, err
	}
	if _, err := a.runningProcessor(letter.Processor); err != nil {
		return nil, fmt.Errorf("the dead letter %s: %w", id, err)
	}
	return letter, nil
}

// runningProcessor is the processor name this instance runs; an error naming it when the app has
// not started or does not run it.
func (a *App) runningProcessor(name string) (*processor, error) {
	a.mu.Lock()
	started := a.started
	a.mu.Unlock()
	if started {
		if p := a.processorByName(name); p != nil {
			return p, nil
		}
	}
	return nil, fmt.Errorf("%w: processor %q does not run in this instance (no event handler in it, or the app has not started): use an instance that runs it",
		ErrInvalid, name)
}

// adminStoreBound bounds each store call of the dead-letter, saga-failure and pause
// administration made outside a handler's transaction: the bound of the library's other store
// calls outside a transaction (a follow-up write, a lease release, closing a subscription), and
// well inside the hub's 10 s for a control request, which a list and a count must fit together.
const adminStoreBound = 5 * time.Second

// hubLetterLockWait is the most a hub's control waits for a letter (or the letters of a
// retry-all) that a retry on this instance holds; then it answers LOCKED, well inside the hub's
// 10 s for the request.
const hubLetterLockWait = 2 * time.Second

// storeCall bounds one store call made outside a handler's transaction: by the caller's context
// and at most adminStoreBound.
func (a *App) storeCall(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, adminStoreBound)
}

// adminRun is how one administration call runs: txBase is the base of a retry's transaction
// (the hub's control: the handlers' base context; the service's code: its context, ended by the
// hard stop too), and lockWait the most it waits for a letter another retry holds (0: until its
// context ends; the hub's control: a short bound, then errAdminBusy).
type adminRun struct {
	txBase   context.Context
	lockWait time.Duration
}

// errAdminBusy is a hub control's wait for a letter that another retry on this instance holds,
// given up after its bound.
var errAdminBusy = errors.New("snodra: the dead letter is being retried on this instance")

// untilHardStop is ctx, ended also by the app's hard stop (which ends the handlers' context):
// what a retry started by the service's code runs its transaction and handlers in.
func (a *App) untilHardStop(ctx context.Context) (context.Context, context.CancelFunc) {
	merged, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(a.handlerCtx, func() { cancel(context.Cause(a.handlerCtx)) })
	return merged, func() {
		stop()
		cancel(nil)
	}
}

// keyLocks are in-process locks by key: the dead letters and the saga failures being retried or
// discarded, so two callers on one instance (or a caller and the hub's control) take turns on
// one of them. The zero value is ready.
type keyLocks struct {
	mu   sync.Mutex
	held map[string]chan struct{}
}

// lock takes key, waiting while another holds it, until ctx ends or, when wait > 0, at most wait
// (then errAdminBusy); unlock lets it go.
func (l *keyLocks) lock(ctx context.Context, key string, wait time.Duration) (unlock func(), err error) {
	var expired <-chan time.Time
	if wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		expired = timer.C
	}
	for {
		l.mu.Lock()
		if l.held == nil {
			l.held = map[string]chan struct{}{}
		}
		busy, held := l.held[key]
		if !held {
			done := make(chan struct{})
			l.held[key] = done
			l.mu.Unlock()
			return func() {
				l.mu.Lock()
				delete(l.held, key)
				l.mu.Unlock()
				close(done)
			}, nil
		}
		l.mu.Unlock()
		select {
		case <-busy:
		case <-expired:
			return nil, errAdminBusy
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// letterLockKey and sagaFailureLockKey keep the two kinds of key apart in one keyLocks.
func letterLockKey(id string) string      { return "dead-letter\x00" + id }
func sagaFailureLockKey(id string) string { return "saga-failure\x00" + id }

// discardDeadLetter deletes the letter id of processor; false when it was gone. It waits for a
// retry of the letter on this instance as run says.
func (a *App) discardDeadLetter(ctx context.Context, run adminRun, processor, id string) (bool, error) {
	unlock, err := a.adminLocks.lock(ctx, letterLockKey(id), run.lockWait)
	if err != nil {
		return false, err
	}
	defer unlock()
	bounded, cancel := a.storeCall(ctx)
	defer cancel()
	deleted, err := a.cfg.store.DeadLetters().Delete(bounded, id)
	if err != nil || !deleted {
		return false, err
	}
	a.log.Info("discarded a dead letter", "processor", processor, "letter", id)
	return true, nil
}

// retryResultWire is the protocol's DeadLetterRetryOutcome result and detail of r.
func retryResultWire(r RetryResult) (result, detail string) {
	switch r.Outcome {
	case RetryFailed:
		return retryFailed, r.Message
	case RetryBlocked:
		return retryBlocked, r.HeadID
	case RetrySkipped:
		return retrySkipped, fmt.Sprintf("letter is version %d, the processor consumes version %d",
			r.LetterVersion, r.ConsumedVersion)
	case RetryNotRetriable:
		return retryNotRetriable, r.Message
	}
	return r.Outcome.String(), ""
}
