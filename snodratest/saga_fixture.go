package snodratest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	snodra "github.com/snodra/snodra-messaging-go"
	"github.com/snodra/snodra-messaging-go/internal/seam"
	"github.com/snodra/snodra-messaging-go/internal/uuid"
)

// DefaultTime is the saga fixture's clock until [SagaFixture.GivenCurrentTime] sets it:
// 2026-01-01T00:00:00Z.
var DefaultTime = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// maxDeadlinesPerStep bounds the deadlines one WhenTimeElapses fires: more means a deadline keeps
// rescheduling itself.
const maxDeadlinesPerStep = 10_000

// SagaFixture drives one saga with events and time, in memory: no event store, no database, no
// hub.
//
//	snodratest.NewSagaFixture(t, "payments", paymentSaga).
//		GivenCurrentTime(time.Date(2026, 11, 3, 10, 0, 0, 0, time.UTC)).
//		WhenEvent(OrderPlaced{OrderID: "o1", Cents: 42}).
//		ExpectActiveSagas(1).
//		ExpectAssociation("paymentRef", "pay-o1").
//		ExpectDispatchedCommands(RequestCharge{PaymentRef: "pay-o1", Cents: 42}).
//		ExpectScheduledDeadline("charge-timeout", time.Date(2026, 11, 3, 10, 15, 0, 0, time.UTC))
//
// It runs the library's own saga runtime (the same handler choice, association lookup,
// exactly-once markers, version checks and deadline firing) on an in-memory message store, so a
// saga that behaves here behaves the same on a database. The state is stored encoded with the
// library's codec after every handling and decoded before the next one, so a state the codec
// cannot carry fails the step. Each step is atomic: a handler that fails leaves nothing behind.
//
// A step fails the test when the saga does: a handler returns an error or panics, or the state
// cannot be encoded or decoded. There is one attempt and no retry. An expectation fails the test
// saying what it expected and what it found. Every failure goes through the testing.TB's Fatalf
// and is prefixed with the saga's name. Every step returns the fixture, so a test reads as one
// chain.
//
// Time is the fixture's own clock, set by GivenCurrentTime ([DefaultTime] until then): the saga
// runtime and the deadlines read it. WhenTimeElapses advances it and fires every deadline that
// falls due, each at its own due time and in due order, so a deadline that reschedules itself
// (the polling pattern) fires once per interval.
//
// The dispatch expectations see what the saga sent since the last Given… step: the commands and
// events of every When… step after it, in order. The other expectations look at the saga's
// instances and deadlines as they are. An expectation needs a When… step after the last Given…
// step; one before it fails the test.
type SagaFixture[S any] struct {
	tb     testing.TB
	name   string
	app    *snodra.App
	store  *snodra.MemoryMessageStore
	mu     sync.Mutex
	now    time.Time
	failed bool
	// observedFrom is where the observed dispatch entries start: the end of the given phase.
	observedFrom int
	// acted is whether a When… step ran since the last Given… step.
	acted bool
}

// NewSagaFixture builds the fixture of the saga name, defined by define as for
// [snodra.HandleSaga]. A definition error fails the test.
func NewSagaFixture[S any](t testing.TB, name string, define func(*snodra.SagaDefinition[S])) *SagaFixture[S] {
	t.Helper()
	f := &SagaFixture[S]{tb: t, name: name, now: DefaultTime, store: snodra.NewMemoryMessageStore()}
	app, err := snodra.New(snodra.Service("saga-fixture"), seam.WithoutHubs().(snodra.Option),
		snodra.WithStore(f.store), snodra.WithEventStore(snodra.NewMemoryEventStore()),
		snodra.SagaMaxAttempts(1), snodra.Logger(slog.New(slog.NewTextHandler(io.Discard, nil))))
	if err != nil {
		f.fatalf("the fixture's app: %v", err)
		return f
	}
	f.app = app
	seam.SetClock(app, f.clock)
	f.store.UseClock(f.clock)
	if err := snodra.HandleSaga(app, name, define); err != nil {
		f.fatalf("%v", err)
		return f
	}
	if err := seam.PrepareSagas(app); err != nil {
		f.fatalf("%v", err)
	}
	return f
}

func (f *SagaFixture[S]) clock() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

func (f *SagaFixture[S]) setClock(now time.Time) {
	f.mu.Lock()
	f.now = now
	f.mu.Unlock()
}

// ---- given --------------------------------------------------------------------------------------

// GivenEvents delivers events to the saga without observing what they cause: the expectations
// start after them.
func (f *SagaFixture[S]) GivenEvents(events ...snodra.Message) *SagaFixture[S] {
	f.tb.Helper()
	for _, event := range events {
		if !f.deliver(event, nil) {
			return f
		}
	}
	f.given()
	return f
}

// GivenCurrentTime sets the fixture's clock to now; deadlines are scheduled against it.
func (f *SagaFixture[S]) GivenCurrentTime(now time.Time) *SagaFixture[S] {
	f.tb.Helper()
	if f.failed {
		return f
	}
	f.setClock(now)
	f.given()
	return f
}

func (f *SagaFixture[S]) given() {
	if f.failed {
		return
	}
	f.observedFrom = len(f.store.Contents().SagaDispatch)
	f.acted = false
}

// ---- when ---------------------------------------------------------------------------------------

// WhenEvent delivers event to the saga.
func (f *SagaFixture[S]) WhenEvent(event snodra.Message) *SagaFixture[S] {
	f.tb.Helper()
	return f.WhenEventWithHeaders(event, nil)
}

// WhenEventWithHeaders delivers event with the message headers, which the handlers see through
// [snodra.MessageFrom] (the correlation id among them, the message id when absent).
func (f *SagaFixture[S]) WhenEventWithHeaders(event snodra.Message, headers map[string]string) *SagaFixture[S] {
	f.tb.Helper()
	if f.deliver(event, headers) {
		f.acted = true
	}
	return f
}

// WhenCommandFailed tells the saga that command, which it sent, failed with reason, as the dispatch
// relay does: it delivers a [snodra.SagaCommandFailed] for the instance that sent it, with its
// idempotency key. command is matched by type and JSON payload against everything the saga
// recorded, the last such command when several are equal; a command never sent fails the test.
func (f *SagaFixture[S]) WhenCommandFailed(command snodra.Message, reason snodra.SagaCommandFailedReason, message string) *SagaFixture[S] {
	f.tb.Helper()
	if f.failed {
		return f
	}
	want, ok := f.encode(command)
	if !ok {
		return f
	}
	var sent *snodra.SagaDispatch
	var commands []shown
	for _, entry := range f.store.Contents().SagaDispatch {
		if entry.Kind != snodra.DispatchCommand {
			continue
		}
		found := f.shownEntry(entry)
		commands = append(commands, found)
		if found.equal(want) {
			sent = &entry
		}
	}
	if sent == nil {
		f.fatalf("no saga sent %s, so it cannot have failed; the commands sent are %s", want, showAll(commands))
		return f
	}
	failed := snodra.SagaCommandFailed{SagaID: sent.SagaID, CommandType: sent.Type, IdempotencyKey: sent.ID,
		Reason: reason, Message: message}
	correlation, present := sent.Headers["correlation-id"]
	if !present {
		correlation = sent.ID
	}
	id := "failed:" + sent.ID
	headers := map[string]string{snodra.HeaderID: id, snodra.HeaderType: failed.MessageType(),
		snodra.HeaderCorrelationID: correlation, snodra.HeaderSchemaVersion: "1"}
	if f.deliverAs(id, failed, headers) {
		f.acted = true
	}
	return f
}

// WhenTimeElapses advances the clock by d, firing the deadlines that fall due on the way, each at
// its due time (the clock reads it while its handler runs) and in due order (the first scheduled
// first among equals). More than 10 000 deadlines in one step fail the test: a deadline keeps
// rescheduling itself.
func (f *SagaFixture[S]) WhenTimeElapses(d time.Duration) *SagaFixture[S] {
	f.tb.Helper()
	if f.failed {
		return f
	}
	if d < 0 {
		f.fatalf("time cannot elapse backwards: %v", d)
		return f
	}
	target := f.clock().Add(d)
	for fired := 0; ; {
		var next *snodra.SagaDeadline
		for _, deadline := range f.store.Contents().SagaDeadlines {
			if deadline.Status != snodra.DeadlineScheduled || deadline.DueAt.After(target) {
				continue
			}
			if next == nil || deadline.DueAt.Before(next.DueAt) {
				next = &deadline
			}
		}
		if next == nil {
			break
		}
		if fired++; fired > maxDeadlinesPerStep {
			f.fatalf("more than %d deadlines fell due in one step: a deadline keeps rescheduling itself", maxDeadlinesPerStep)
			return f
		}
		if next.DueAt.After(f.clock()) {
			f.setClock(next.DueAt)
		}
		if err := seam.FireDeadline(context.Background(), f.app, *next); err != nil {
			f.fatalf("the saga failed firing its deadline '%s': %v", next.Name, err)
			return f
		}
	}
	f.setClock(target)
	f.acted = true
	return f
}

// ---- expect -------------------------------------------------------------------------------------

// ExpectActiveSagas expects count live (not ended) instances.
func (f *SagaFixture[S]) ExpectActiveSagas(count int) *SagaFixture[S] {
	f.tb.Helper()
	if !f.expecting("ExpectActiveSagas") {
		return f
	}
	if live := len(f.live()); live != count {
		f.fatalf("expected %d active sagas but found %d", count, live)
	}
	return f
}

// ExpectAssociation expects some live instance associated with key = value.
func (f *SagaFixture[S]) ExpectAssociation(key, value string) *SagaFixture[S] {
	f.tb.Helper()
	if !f.expecting("ExpectAssociation") {
		return f
	}
	var found []string
	for _, saga := range f.live() {
		pairs := make([]string, 0, len(saga.Associations))
		for _, association := range saga.Associations {
			if association.Key == key && association.Value == value {
				return f
			}
			pairs = append(pairs, association.Key+"="+association.Value)
		}
		found = append(found, "["+strings.Join(pairs, ", ")+"]")
	}
	f.fatalf("expected a live saga associated with %s=%s but found [%s]", key, value, strings.Join(found, ", "))
	return f
}

// ExpectDispatchedCommands expects exactly these commands sent, in this order, compared by type and
// JSON payload; none when called without arguments.
func (f *SagaFixture[S]) ExpectDispatchedCommands(commands ...snodra.Message) *SagaFixture[S] {
	f.tb.Helper()
	if !f.expecting("ExpectDispatchedCommands") {
		return f
	}
	f.expectDispatched(snodra.DispatchCommand, "commands", commands)
	return f
}

// ExpectPublishedEvents expects exactly these events published, in this order, compared by type
// and JSON payload; none when called without arguments.
func (f *SagaFixture[S]) ExpectPublishedEvents(events ...snodra.Message) *SagaFixture[S] {
	f.tb.Helper()
	if !f.expecting("ExpectPublishedEvents") {
		return f
	}
	f.expectDispatched(snodra.DispatchEvent, "events", events)
	return f
}

// ExpectScheduledDeadline expects a deadline name scheduled to fire at exactly at.
func (f *SagaFixture[S]) ExpectScheduledDeadline(name string, at time.Time) *SagaFixture[S] {
	f.tb.Helper()
	if !f.expecting("ExpectScheduledDeadline") {
		return f
	}
	scheduled := f.scheduled()
	for _, deadline := range scheduled {
		if deadline.Name == name && deadline.DueAt.Equal(at) {
			return f
		}
	}
	f.fatalf("expected a deadline '%s' at %s but found %s", name, instant(at), describeDeadlines(scheduled))
	return f
}

// ExpectNoScheduledDeadlines expects no deadline scheduled any more: every one fired or was
// cancelled.
func (f *SagaFixture[S]) ExpectNoScheduledDeadlines() *SagaFixture[S] {
	f.tb.Helper()
	if !f.expecting("ExpectNoScheduledDeadlines") {
		return f
	}
	if scheduled := f.scheduled(); len(scheduled) > 0 {
		f.fatalf("expected no scheduled deadlines but found %s", describeDeadlines(scheduled))
	}
	return f
}

// ExpectSagaEnded expects the saga ended: it started at least one instance and none is live.
func (f *SagaFixture[S]) ExpectSagaEnded() *SagaFixture[S] {
	f.tb.Helper()
	if !f.expecting("ExpectSagaEnded") {
		return f
	}
	all := f.store.Contents().Sagas
	if len(all) == 0 {
		f.fatalf("expected the saga to have ended but no instance was ever started")
		return f
	}
	if live := len(f.live()); live > 0 {
		f.fatalf("expected the saga to have ended but %d of %d instances are not ended", live, len(all))
	}
	return f
}

// ---- internals ----------------------------------------------------------------------------------

// fatalf fails the test with the saga's name first; the fixture does nothing more afterwards.
func (f *SagaFixture[S]) fatalf(format string, args ...any) {
	f.tb.Helper()
	f.failed = true
	f.tb.Fatalf(f.name+": "+format, args...)
}

// expecting reports whether an expectation may run: the fixture has not failed, and a When… step
// ran since the last Given… step.
func (f *SagaFixture[S]) expecting(what string) bool {
	f.tb.Helper()
	if f.failed {
		return false
	}
	if !f.acted {
		f.fatalf("%s before any When… step: an expectation looks at what the When… steps after the last Given… step did", what)
		return false
	}
	return true
}

// deliver delivers event with a fresh message id; false when the step failed.
func (f *SagaFixture[S]) deliver(event snodra.Message, headers map[string]string) bool {
	f.tb.Helper()
	if f.failed {
		return false
	}
	return f.deliverAs(uuid.New(), event, headers)
}

// deliverAs runs the saga stage for event, as message id. The runtime parks an event whose
// handler failed and moves on; a test sees that as a failure with the handler's error.
func (f *SagaFixture[S]) deliverAs(id string, event snodra.Message, headers map[string]string) bool {
	f.tb.Helper()
	typ, payload, err := seam.Encode(f.app, event)
	if err != nil {
		f.fatalf("%v", err)
		return false
	}
	if err := seam.DeliverSagaEvent(context.Background(), f.app, id, typ, headers, payload); err != nil {
		f.fatalf("the saga failed handling %s: %v", typ, err)
		return false
	}
	failures := f.store.Contents().SagaFailures
	if len(failures) == 0 {
		return true
	}
	for _, failure := range failures {
		_, _ = f.store.Sagas().Failures.Delete(context.Background(), failure.ID)
	}
	f.fatalf("the saga failed handling %s: %s. A step fails when a handler returns an error or panics, or when "+
		"the saga state cannot be encoded or decoded (the library stores a saga with its codec)", typ, failures[0].Error)
	return false
}

func (f *SagaFixture[S]) live() []snodra.Saga {
	var live []snodra.Saga
	for _, saga := range f.store.Contents().Sagas {
		if !saga.Ended {
			live = append(live, saga)
		}
	}
	return live
}

func (f *SagaFixture[S]) scheduled() []snodra.SagaDeadline {
	var scheduled []snodra.SagaDeadline
	for _, deadline := range f.store.Contents().SagaDeadlines {
		if deadline.Status == snodra.DeadlineScheduled {
			scheduled = append(scheduled, deadline)
		}
	}
	return scheduled
}

func (f *SagaFixture[S]) expectDispatched(kind snodra.DispatchKind, label string, expected []snodra.Message) {
	f.tb.Helper()
	entries := f.store.Contents().SagaDispatch
	var found []shown
	for _, entry := range entries[min(f.observedFrom, len(entries)):] {
		if entry.Kind == kind {
			found = append(found, f.shownEntry(entry))
		}
	}
	wanted := make([]shown, 0, len(expected))
	for _, message := range expected {
		want, ok := f.encode(message)
		if !ok {
			return
		}
		wanted = append(wanted, want)
	}
	same := len(found) == len(wanted)
	for i := 0; same && i < len(found); i++ {
		same = found[i].equal(wanted[i])
	}
	if same {
		return
	}
	if len(wanted) == 0 {
		f.fatalf("expected no %s but found %s", label, showAll(found))
		return
	}
	f.fatalf("expected %s %s but found %s", label, showAll(wanted), showAll(found))
}

// shown is a message as the expectations compare and print it: its type and its JSON payload,
// canonical (object keys sorted, numbers as written), or as stored when it is not JSON.
type shown struct {
	typ     string
	payload string
}

func (s shown) equal(other shown) bool { return s == other }

func (s shown) String() string { return s.typ + " " + s.payload }

func showAll(messages []shown) string {
	parts := make([]string, len(messages))
	for i, message := range messages {
		parts[i] = message.String()
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

func newShown(typ string, payload []byte) shown {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil || decoder.More() {
		return shown{typ: typ, payload: string(payload)}
	}
	canonical, err := json.Marshal(value)
	if err != nil {
		return shown{typ: typ, payload: string(payload)}
	}
	return shown{typ: typ, payload: string(canonical)}
}

func (f *SagaFixture[S]) shownEntry(entry snodra.SagaDispatch) shown {
	return newShown(entry.Type, []byte(entry.Payload))
}

// encode is message as the saga would record it; false when it cannot be encoded (the test failed).
func (f *SagaFixture[S]) encode(message snodra.Message) (shown, bool) {
	f.tb.Helper()
	typ, payload, err := seam.Encode(f.app, message)
	if err != nil {
		f.fatalf("%v", err)
		return shown{}, false
	}
	return newShown(typ, payload), true
}

func describeDeadlines(deadlines []snodra.SagaDeadline) string {
	if len(deadlines) == 0 {
		return "none"
	}
	parts := make([]string, len(deadlines))
	for i, deadline := range deadlines {
		parts[i] = fmt.Sprintf("'%s' at %s", deadline.Name, instant(deadline.DueAt))
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

func instant(at time.Time) string { return at.UTC().Format(time.RFC3339Nano) }
