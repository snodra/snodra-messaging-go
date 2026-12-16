package snodra

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"
)

// IngressResult is what [AcceptExternal] did with an event from outside. Its zero value is
// neither result: it is what a call that failed returns with its error.
type IngressResult int

const (
	// IngressAccepted: the event was applied now, or this service will never apply it (nobody
	// handles it, or it is another version of its type). Answer the partner with a success.
	IngressAccepted IngressResult = iota + 1
	// IngressDuplicate: an earlier call with the same source and dedupe key already applied it.
	// Answer the partner with a success too.
	IngressDuplicate
)

// String returns "ACCEPTED" or "DUPLICATE".
func (r IngressResult) String() string {
	switch r {
	case IngressAccepted:
		return "ACCEPTED"
	case IngressDuplicate:
		return "DUPLICATE"
	}
	return fmt.Sprintf("IngressResult(%d)", int(r))
}

// ErrIngressRefused is the error, wrapping [ErrInvalid], of an [AcceptExternal] call refused
// before anything ran: a blank source or dedupe key, or a reserved source name. Sending the same
// request again cannot succeed, so a webhook answers it with a client error; any other error of
// the call may pass with a retry.
var ErrIngressRefused = fmt.Errorf("%w: an event from outside is refused", ErrInvalid)

// IngressMarkerPrefix is the prefix of the processed-event marker that remembers a finished
// [AcceptExternal] call: "ingress:<source>:<dedupeKey>", next to the processors' and the sagas'
// own markers.
const IngressMarkerPrefix = "ingress:"

// reservedSourceNames are the marker families of the library: a source named one of them, or whose
// first ':'-separated part is one, would make a dedupe id "<source>:<key>" collide with them.
var reservedSourceNames = []string{"failed", "ingress", "processor", "saga"}

// IngressOption sets an optional part of one [AcceptExternal] call.
type IngressOption func(*ingressConfig)

// ingressConfig is what the [IngressOption]s of one call set.
type ingressConfig struct {
	headers map[string]string
}

// IngressHeaders are extra message headers the handlers and sagas see with the event (a saga's
// association may read them). A non-blank "correlationId" among them is the event's correlation
// id. The library's own headers (id, type, source, snodra-schema-version, and userId, always
// empty) replace any of the same name: an event from outside has no caller, so a partner's
// headers passed on here can never name the user the handlers' published events act for.
func IngressHeaders(headers map[string]string) IngressOption {
	return func(c *ingressConfig) {
		for name, value := range headers {
			c.headers[name] = value
		}
	}
}

// AcceptExternal applies event, taken in from outside the suite (a partner's webhook, for
// example), to this service once for source and dedupeKey: its event handlers, then its sagas,
// synchronously, each in the transactions of an ordinary event; when it returns they have
// committed. The event is never published to the event store. Verify the request first (see
// [VerifyWebhook]) and decode its body into event.
//
// The event's id is the dedupe id "<source>:<dedupeKey>": use the partner's own delivery or event
// id, stable across its retries, as dedupeKey. The handlers see that id as the message id and in
// the "id" header, source in the "source" header, the event's type and the version of E's type,
// and as the correlation id the "correlationId" header of [IngressHeaders], else the dedupe id.
// There is no caller: the "userId" header is empty, so an event a handler publishes acts for no
// user. The processors' and the sagas' markers are keyed by that id, so the same event is applied once
// however often the partner sends it.
//
// It returns [IngressDuplicate] when an earlier call with the same source and dedupe key already
// returned (the marker "ingress:<source>:<dedupeKey>" in the processed-event store, recorded after
// the dispatch succeeded), else [IngressAccepted]. Two simultaneous deliveries of one key may both
// dispatch; the markers make the second a no-op and only one of them is told IngressAccepted (with
// a store that refuses the second marker while the first is written, the second gets a conflict
// error instead, which a retry turns into IngressDuplicate). An event is never applied twice and
// never marked without its effects.
// An event nobody handles is IngressAccepted, logged at warn, with no marker: the partner must not
// retry what this service will never use. An event of another version of its type than this
// service's handlers and sagas consume is skipped: IngressAccepted, logged at info at most once a
// minute per source, type and version.
//
// A handler failure is returned after the other processors and the sagas ran, and leaves no
// marker: answer the partner with a server error, its retry is applied then. A blank source or
// dedupeKey, and a source named "failed", "ingress", "processor" or "saga", or whose first
// ':'-separated part is one of them ("failed:x"; it would collide with the library's marker
// families), are refused with an error wrapping
// [ErrIngressRefused] before anything runs. It needs a message store ([WithStore]) and a started
// app. With an error, the result is the zero IngressResult, neither accepted nor duplicate.
func AcceptExternal[E Message](ctx context.Context, app *App, source, dedupeKey string, event E, opts ...IngressOption) (IngressResult, error) {
	if app == nil {
		return 0, errors.New("snodra: AcceptExternal on a nil App")
	}
	if err := checkSourceName(source); err != nil {
		return 0, fmt.Errorf("%w: %w", ErrIngressRefused, err)
	}
	if strings.TrimSpace(dedupeKey) == "" {
		return 0, fmt.Errorf("%w: the dedupe key must not be blank", ErrIngressRefused)
	}
	cfg := ingressConfig{headers: map[string]string{}}
	for _, o := range opts {
		if o != nil {
			o(&cfg)
		}
	}
	if app.cfg.store == nil {
		return 0, errors.New("snodra: taking an event from outside needs a message store: set one with WithStore")
	}
	app.mu.Lock()
	started := app.started
	app.mu.Unlock()
	if !started {
		return 0, errors.New("snodra: AcceptExternal before Start: the handlers and sagas it runs are fixed by Start")
	}
	typ, err := messageTypeOf[E]()
	if err != nil {
		return 0, err
	}
	version, err := eventVersionOf(reflect.TypeFor[E](), typ)
	if err != nil {
		return 0, err
	}
	payload, err := app.cfg.codec.Marshal(event)
	if err != nil {
		return 0, fmt.Errorf("snodra: cannot encode the event %s: %w", typ, err)
	}
	return app.acceptExternal(ctx, source, dedupeKey, typ, version, payload, cfg.headers)
}

// acceptExternal is [AcceptExternal] once the event is described: its type name, the version of
// its type, its encoded payload and the caller's extra headers (which it may change). The source
// and the dedupe key are checked already.
func (a *App) acceptExternal(ctx context.Context, source, dedupeKey, typ string, version uint32, payload []byte, extra map[string]string) (IngressResult, error) {
	dedupeID := source + ":" + dedupeKey
	marker := IngressMarkerPrefix + dedupeID
	markers := a.cfg.store.Processed()
	if done, err := markers.Exists(ctx, marker); err != nil {
		return 0, fmt.Errorf("snodra: read the marker of the event %s: %w", dedupeID, err)
	} else if done {
		return IngressDuplicate, nil
	}

	headers, correlation := externalEventHeaders(extra, dedupeID, typ, source, version)
	outcome, err := a.dispatchLocalEvent(ctx, typ, payload, dedupeID, correlation, validTraceparent(headers), headers)
	if err != nil {
		return 0, err
	}
	switch outcome {
	case localNoInterest:
		a.log.Warn("an event from outside has no handler or saga in this service",
			"source", source, "key", dedupeKey, "type", typ)
		return IngressAccepted, nil
	case localSkipped:
		if a.ingressSkipped.due(source, typ, version, a.now()) {
			a.log.Info("events from outside of another version of a type than this service consumes are skipped (logged once a minute per source, type and version)",
				"source", source, "type", typ, "version", version, "first", dedupeKey)
		} else if a.ingressSkipped.announceFull(source, typ, version) {
			a.log.Info("too many distinct skipped event versions; further first skips are not reported")
		}
		return IngressAccepted, nil
	}
	recorded, err := markers.Record(ctx, ProcessedMarker{ID: marker, Type: typ, ProcessedAt: a.now()})
	if err != nil {
		return 0, fmt.Errorf("snodra: record the marker of the event %s: %w", dedupeID, err)
	}
	if !recorded {
		// A simultaneous delivery finished first; the dispatch above skipped everything by its
		// markers.
		return IngressDuplicate, nil
	}
	return IngressAccepted, nil
}

// checkSourceName refuses a blank source name and the reserved ones.
func checkSourceName(source string) error {
	if strings.TrimSpace(source) == "" {
		return errors.New("the source must not be blank")
	}
	// The first ':'-separated part decides: "failed:x" would make markers of the family "failed".
	family, _, _ := strings.Cut(source, ":")
	if slices.Contains(reservedSourceNames, family) {
		return fmt.Errorf("source '%s' is reserved (its markers would collide with the library's marker families %v): choose another name",
			source, reservedSourceNames)
	}
	return nil
}

// externalEventHeaders are the headers the handlers and sagas see with an event from outside of
// type typ, at version, whose dedupe id is dedupeID, taken in from source: the given ones (a
// partner's record headers, or the caller's IngressHeaders; changed in place), then the library's
// own, which replace any of the same name. correlation is the given non-blank correlationId, else
// the dedupe id. An event from outside has no caller: the userId header is empty, so nothing a
// partner sends can name the user its handlers' published events act for.
func externalEventHeaders(given map[string]string, dedupeID, typ, source string, version uint32) (headers map[string]string, correlation string) {
	headers = given
	if headers == nil {
		headers = map[string]string{}
	}
	correlation = headers[HeaderCorrelationID]
	if strings.TrimSpace(correlation) == "" {
		correlation = dedupeID
	}
	headers[HeaderCorrelationID] = correlation
	headers[HeaderID] = dedupeID
	headers[HeaderType] = typ
	headers[HeaderSource] = source
	headers[HeaderUserID] = "" // no caller: never one a partner names
	headers[HeaderSchemaVersion] = formatVersion(version)
	return headers, correlation
}

// ingressSkipInterval is how often a skipped version of one source and type is logged.
const ingressSkipInterval = time.Minute

// skipLimiter logs a skipped version at most once per [ingressSkipInterval] for each (source,
// type, version), holding at most [maxSkippedVersions] keys: when the table is full a new key is
// not added and one line says so.
type skipLimiter struct {
	mu        sync.Mutex
	last      map[skipKey]time.Time
	announced bool
}

// due reports whether (source, type, version) was not logged within the last interval before now;
// it then counts as logged at now. A new key is never due once the table is full.
func (l *skipLimiter) due(source, eventType string, version uint32, now time.Time) bool {
	key := skipKey{source, eventType, version}
	l.mu.Lock()
	defer l.mu.Unlock()
	before, known := l.last[key]
	switch {
	case !known && len(l.last) >= maxSkippedVersions:
		return false
	case known && now.Sub(before) < ingressSkipInterval:
		return false
	}
	if l.last == nil {
		l.last = map[skipKey]time.Time{}
	}
	l.last[key] = now
	return true
}

// announceFull reports, once per limiter, that a new key was dropped because the table is full.
func (l *skipLimiter) announceFull(source, eventType string, version uint32) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, known := l.last[skipKey{source, eventType, version}]; known || l.announced || len(l.last) < maxSkippedVersions {
		return false
	}
	l.announced = true
	return true
}
