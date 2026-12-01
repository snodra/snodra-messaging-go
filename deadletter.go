package snodra

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"
)

// Where a record that exhausts its attempts goes (ProcessorStatus.dead_letter_mode).
const (
	// DeadLetterModeCollection parks it in the message store's dead letters, the default: an
	// operator lists, retries and discards it through the hub.
	DeadLetterModeCollection = "collection"
	// DeadLetterModeEventStore publishes it to the event store's dead-letter source
	// (<source>.dlt); the event store must declare CapabilityNativeDeadLetter (the in-memory one
	// does not, as the reference memory stores do not).
	DeadLetterModeEventStore = "event-store"
	// DeadLetterModeLog logs it and skips it; nothing is parked or published.
	DeadLetterModeLog = "log"
)

// newDeadLetter builds the letter of a delivered record, ready for DeadLetterStore.Park: the id
// "<processor>:<source>:<segment>:<position>", the record's key and headers, its id and type
// headers as EventID and EventType (a blank one is none), its value byte for byte, and ExpireAt
// at the configured retention from now.
func (a *App) newDeadLetter(p *processor, d Delivery, reason DeadLetterReason, failure DeadLetterError, attempts int, blockedBy string, replay bool) DeadLetter {
	now := a.now()
	headers := copyStringMap(d.Headers)
	eventID := ""
	if value := headers[HeaderID]; strings.TrimSpace(value) != "" {
		eventID = value
	}
	eventType := ""
	if value := headers[HeaderType]; strings.TrimSpace(value) != "" {
		eventType = value
	}
	return DeadLetter{
		ID:            LetterID(p.name, p.subscription.Source, d.Segment, d.Position),
		Processor:     p.name,
		Source:        p.subscription.Source,
		Segment:       d.Segment,
		Position:      d.Position,
		Key:           copyStringPointer(d.Key),
		EventID:       eventID,
		EventType:     eventType,
		Headers:       headers,
		Payload:       append([]byte(nil), d.Payload...),
		Reason:        reason,
		Error:         failure,
		BlockedBy:     blockedBy,
		Attempts:      attempts,
		ParkedAt:      now,
		LastAttemptAt: now,
		ExpireAt:      now.Add(a.cfg.events.deadLetterRetention),
		Replay:        replay,
	}
}

// deadLetterErrorOf is a handler failure's DeadLetterError: the Go concrete type's simple name
// (the analogue of the reference's exception class name) and the error's text. A payload its
// handler cannot decode is "InvalidMessage", as the references name it.
func deadLetterErrorOf(err error) DeadLetterError {
	typeName := "Error"
	var undecodable *decodeError
	if errors.As(err, &undecodable) {
		typeName = "InvalidMessage"
	} else if concrete := reflect.TypeOf(err); concrete != nil {
		for concrete.Kind() == reflect.Pointer {
			concrete = concrete.Elem()
		}
		if name := concrete.Name(); name != "" {
			typeName = name
		}
	}
	return NewDeadLetterError(typeName, err.Error())
}

// The six headers a record gains when it is published to the event store's dead-letter source.
const (
	headerDLTProcessor       = "snodra-dlt-processor"
	headerDLTReason          = "snodra-dlt-reason"
	headerDLTError           = "snodra-dlt-error"
	headerDLTOriginalSource  = "snodra-dlt-original-topic"
	headerDLTOriginalSegment = "snodra-dlt-original-partition"
	headerDLTOriginalOffset  = "snodra-dlt-original-offset"
)

// nativeDeadLetterHeaders are the six headers a record's own headers are stripped of before the
// library writes them.
var nativeDeadLetterHeaders = []string{
	headerDLTProcessor, headerDLTReason, headerDLTError,
	headerDLTOriginalSource, headerDLTOriginalSegment, headerDLTOriginalOffset,
}

// nativeDeadLetter is the event a record becomes in the event-store dead-letter mode: its key,
// payload and headers (minus the six the library writes), its id header or
// "<source>-<segment>-<position>", and the six snodra-dlt-* headers saying why and where from.
func (a *App) nativeDeadLetter(p *processor, d Delivery, reason DeadLetterReason, failure DeadLetterError) OutgoingEvent {
	headers := copyStringMap(d.Headers)
	if headers == nil {
		headers = map[string]string{}
	}
	for _, name := range nativeDeadLetterHeaders {
		delete(headers, name)
	}
	headers[headerDLTProcessor] = p.name
	headers[headerDLTReason] = string(reason)
	headers[headerDLTError] = cutChars(failure.Type+": "+failure.Message, MaxDeadLetterErrorChars)
	headers[headerDLTOriginalSource] = p.subscription.Source
	headers[headerDLTOriginalSegment] = d.Segment
	headers[headerDLTOriginalOffset] = d.Position
	id := strings.TrimSpace(d.Headers[HeaderID])
	if id == "" {
		id = p.subscription.Source + "-" + d.Segment + "-" + d.Position
	}
	return OutgoingEvent{
		Source:  DeadLetterSource(p.subscription.Source),
		ID:      id,
		Type:    d.Headers[HeaderType],
		Key:     copyStringPointer(d.Key),
		Headers: headers,
		Payload: append([]byte(nil), d.Payload...),
	}
}

// deadLetterSendTimeout is the longest one publish to the dead-letter source may take.
const deadLetterSendTimeout = 30 * time.Second

// publishDeadLetterWork is the sink action of a record in the event-store mode: publish it to
// the dead-letter source, once, waiting at most deadLetterSendTimeout for the event store. A
// redelivery after a failure runs it again; the record stays unacknowledged until the event store
// took it.
func (a *App) publishDeadLetterWork(p *processor, d Delivery, reason DeadLetterReason, failure DeadLetterError) sinkWork {
	event := a.nativeDeadLetter(p, d, reason, failure)
	return func(ctx context.Context) (string, error) {
		if timeout := a.cfg.events.deadLetterSendTimeout; timeout > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, timeout)
			defer cancel()
		}
		if err := a.cfg.eventStore.Publish(ctx, event); err != nil {
			return "", fmt.Errorf("publishing a record to the dead-letter source %s: %w", event.Source, err)
		}
		return consumedParked, nil
	}
}

// The DeadLetterRetryOutcome.result names.
const (
	retryRetried      = "Retried"
	retryDuplicate    = "Duplicate"
	retryFailed       = "Failed"
	retryBlocked      = "Blocked"
	retryNotRetriable = "NotRetriable"
	retryNotFound     = "NotFound"
	// retrySkipped: the letter's record is another version of its type than the processor
	// consumes, so it was deleted without running a handler.
	retrySkipped = "Skipped"
)

// retryDeadLetter retries the letter id of p (a letter that is gone, or of another processor, is
// NotFound): stage 1 of p runs under the record's marker, and the letter is deleted in that same
// transaction, which begins from run.txBase (see adminRun). A SEQUENCED letter whose earlier
// letter is still parked is Blocked; an INVALID letter is NotRetriable; one whose marker existed
// already is Duplicate (the letter is deleted). The retries of one letter on this instance take
// turns (a hub's control waits at most run.lockWait, then errAdminBusy), and each reads the
// letter again once it has its turn. The error is a store failure, or ctx or run.txBase ending
// (then nothing about the letter was recorded).
func (a *App) retryDeadLetter(ctx context.Context, run adminRun, p *processor, id string) (RetryResult, error) {
	unlock, err := a.adminLocks.lock(ctx, letterLockKey(id), run.lockWait)
	if err != nil {
		return RetryResult{}, err
	}
	defer unlock()
	letters := a.cfg.store.DeadLetters()
	read, cancel := a.storeCall(ctx)
	letter, err := letters.Get(read, id)
	cancel()
	if err != nil {
		return RetryResult{}, err
	}
	if letter == nil || letter.Processor != p.name {
		return RetryResult{Outcome: RetryNotFound}, nil
	}
	if letter.Reason == DeadLetterInvalid {
		return RetryResult{Outcome: RetryNotRetriable}, nil
	}
	if letter.Key != nil {
		check, cancel := a.storeCall(ctx)
		earlier, blocked, err := letters.Earlier(check, p.name, *letter.Key, letter.Position)
		cancel()
		if err != nil {
			return RetryResult{}, err
		}
		if blocked {
			return RetryResult{Outcome: RetryBlocked, HeadID: earlier}, nil
		}
	}
	typeName := letter.EventType
	if typeName == "" {
		return RetryResult{Outcome: RetryNotRetriable}, nil
	}
	dedupeID := letter.DedupeID()
	if registered, consumed := a.registeredEventVersion(p, typeName); consumed {
		version, ok := headerVersion(letter.Headers, HeaderSchemaVersion)
		if !ok {
			return RetryResult{Outcome: RetryNotRetriable, Message: "the snodra-schema-version header is not a version"}, nil
		}
		if version != registered {
			write, cancel := a.storeCall(ctx)
			deleted, err := letters.Delete(write, letter.ID)
			cancel()
			if err != nil {
				return RetryResult{}, err
			}
			if !deleted {
				return RetryResult{Outcome: RetryNotFound}, nil
			}
			a.skipVersion(p, typeName, dedupeID, version, registered)
			a.log.Info("a dead letter's event is another version of its type than the processor consumes; deleted the letter",
				"processor", p.name, "letter", letter.ID, "version", version, "consumes", registered)
			return RetryResult{Outcome: RetrySkipped, LetterVersion: version, ConsumedVersion: registered}, nil
		}
	}
	handlers := p.handlers[typeName]
	if len(handlers) == 0 {
		failure := NewDeadLetterError("NoHandler", "no handler for "+typeName+" in processor "+p.name)
		return a.deadLetterRetryFailed(ctx, letter, failure)
	}
	markerID := ProcessorMarker(p.name, dedupeID)
	scope := eventHandling(dedupeID, typeName, letter.Headers)
	done, duplicate, gone, failure := a.retryStage1(run.txBase, p, letter, markerID, typeName, handlers, scope)
	switch {
	case gone:
		return RetryResult{Outcome: RetryNotFound}, nil
	case duplicate:
		write, cancel := a.storeCall(ctx)
		_, err := letters.Delete(write, letter.ID)
		cancel()
		if err != nil {
			return RetryResult{}, err
		}
		a.log.Info("a dead letter's event was handled before; deleted the letter",
			"processor", p.name, "letter", letter.ID)
		return RetryResult{Outcome: RetryDuplicate}, nil
	case done:
		a.log.Info("retried a dead letter", "processor", p.name, "letter", letter.ID)
		return RetryResult{Outcome: RetryRetried}, nil
	}
	for _, ended := range []context.Context{ctx, run.txBase} {
		if err := ended.Err(); err != nil {
			// The caller gave up, or the app's hard stop came, while the handlers ran: the
			// transaction rolled back, and the letter is left as it was.
			return RetryResult{}, err
		}
	}
	return a.deadLetterRetryFailed(ctx, letter, deadLetterErrorOf(failure))
}

// retryStage1 runs the letter's processor's stage 1 in one transaction with the letter's
// deletion: done, a duplicate marker, the letter gone meanwhile, or the failure.
func (a *App) retryStage1(txBase context.Context, p *processor, letter *DeadLetter, markerID, typeName string, handlers []*eventHandler, scope *handling) (done, duplicate, gone bool, failure error) {
	store := a.cfg.store
	txctx, tx, err := store.Begin(txBase)
	if err != nil {
		return false, false, false, fmt.Errorf("begin the retry's transaction: %w", err)
	}
	marker := ProcessedMarker{
		ID:          markerID,
		Type:        typeName,
		ProcessedAt: a.now(),
		Processor:   p.name,
		Source:      letter.Source,
		Segment:     letter.Segment,
		Position:    letter.Position,
	}
	recorded, err := store.Processed().Record(txctx, marker)
	if err != nil {
		_ = tx.Rollback(txctx)
		return false, false, false, fmt.Errorf("record the retry's marker: %w", err)
	}
	if !recorded {
		_ = tx.Rollback(txctx)
		return false, true, false, nil
	}
	deleted, err := store.DeadLetters().DeleteIn(txctx, letter.ID)
	if err != nil {
		_ = tx.Rollback(txctx)
		return false, false, false, fmt.Errorf("delete the retried dead letter: %w", err)
	}
	if !deleted {
		_ = tx.Rollback(txctx)
		return false, false, true, nil
	}
	handlerCtx := withHandling(txctx, scope)
	for _, handler := range handlers {
		if letter.Replay && handler.disallowReplay {
			continue
		}
		if err := handler.call(handlerCtx, a.cfg.codec, letter.Payload); err != nil {
			_ = tx.Rollback(txctx)
			return false, false, false, err
		}
	}
	if err := tx.Commit(txctx); err != nil {
		_ = tx.Rollback(txctx)
		return false, false, false, fmt.Errorf("commit the retry's transaction: %w", err)
	}
	return true, false, false, nil
}

// deadLetterRetryFailed records that a retry failed again: the letter stays with Attempts + 1,
// the new error and the new last attempt, and the outcome says why.
func (a *App) deadLetterRetryFailed(ctx context.Context, letter *DeadLetter, failure DeadLetterError) (RetryResult, error) {
	write, cancel := a.storeCall(ctx)
	defer cancel()
	changed, err := a.cfg.store.DeadLetters().RecordFailure(write, letter.ID, failure, a.now())
	if err != nil {
		return RetryResult{}, err
	}
	if !changed {
		return RetryResult{Outcome: RetryNotFound}, nil
	}
	a.log.Warn("a dead letter's retry failed again",
		"processor", letter.Processor, "letter", letter.ID,
		"errorType", failure.Type, "error", failure.Message)
	return RetryResult{Outcome: RetryFailed, Message: failure.Message}, nil
}

// retryAllDeadLetters retries every letter of p: per key in position order, a key stopping at
// its first failure (its later letters count as blocked); then the keyless letters by parkedAt.
// INVALID letters, letters gone meanwhile and letters of another version are skipped. Each
// letter is retried as run says (see retryDeadLetter). When ctx ends part-way, the counts so far
// come with its error.
func (a *App) retryAllDeadLetters(ctx context.Context, run adminRun, p *processor) (RetryAllResult, error) {
	read, cancel := a.storeCall(ctx)
	summaries, err := a.cfg.store.DeadLetters().Summaries(read, p.name)
	cancel()
	if err != nil {
		return RetryAllResult{}, err
	}
	var outcome RetryAllResult
	retriable := make([]DeadLetterSummary, 0, len(summaries))
	for _, summary := range summaries {
		if summary.Reason == DeadLetterInvalid {
			outcome.Skipped++
			continue
		}
		retriable = append(retriable, summary)
	}
	byKey := map[string][]DeadLetterSummary{}
	var keys []string
	var keyless []DeadLetterSummary
	for _, summary := range retriable {
		if summary.Key == nil {
			keyless = append(keyless, summary)
			continue
		}
		if _, seen := byKey[*summary.Key]; !seen {
			keys = append(keys, *summary.Key)
		}
		byKey[*summary.Key] = append(byKey[*summary.Key], summary)
	}
	// A key's letters keep the store's position order; the keys go by their head's parkedAt, id.
	sort.SliceStable(keys, func(i, j int) bool {
		a, b := byKey[keys[i]][0], byKey[keys[j]][0]
		if !a.ParkedAt.Equal(b.ParkedAt) {
			return a.ParkedAt.Before(b.ParkedAt)
		}
		return a.ID < b.ID
	})
	sort.SliceStable(keyless, func(i, j int) bool {
		if !keyless[i].ParkedAt.Equal(keyless[j].ParkedAt) {
			return keyless[i].ParkedAt.Before(keyless[j].ParkedAt)
		}
		return keyless[i].ID < keyless[j].ID
	})
	groups := make([][]DeadLetterSummary, 0, len(keys)+len(keyless))
	for _, key := range keys {
		groups = append(groups, byKey[key])
	}
	for _, summary := range keyless {
		groups = append(groups, []DeadLetterSummary{summary})
	}
	for _, group := range groups {
		stopped := false
		for _, summary := range group {
			if stopped {
				outcome.Blocked++
				continue
			}
			result, err := a.retryDeadLetter(ctx, run, p, summary.ID)
			if err != nil {
				return outcome, err
			}
			switch result.Outcome {
			case RetryRetried, RetryDuplicate:
				outcome.Retried++
			case RetryFailed:
				outcome.Failed++
				stopped = true
			case RetryBlocked:
				outcome.Blocked++
				stopped = true
			default:
				outcome.Skipped++
			}
		}
	}
	a.log.Info("retried a processor's dead letters",
		"processor", p.name, "retried", outcome.Retried, "failed", outcome.Failed,
		"blocked", outcome.Blocked, "skipped", outcome.Skipped)
	return outcome, nil
}
