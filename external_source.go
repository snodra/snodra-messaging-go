package snodra

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
)

// ExternalRecord is one record of a partner's source, as a translator reads it: the Source it
// was read from (a topic on Kafka), its Key, Headers (UTF-8 text) and Payload as the partner
// published them, and where it sits in the source: Segment and Position, the event store's opaque
// strings (a partition and an offset in decimal on Kafka). A record is the partner's, not the
// suite's: none of its headers is trusted.
type ExternalRecord struct {
	Source   string
	Key      *string
	Headers  map[string]string
	Payload  []byte
	Segment  string
	Position string
}

// TranslatedEvent is what a record became: the Event, and optionally the key the partner's own id
// gives it. The dedupe id of the local dispatch is "<name>:<DedupeKey>", or
// "<name>:<segment>:<position>" when DedupeKey is blank: two records with one dedupe key are
// applied once.
type TranslatedEvent struct {
	Event     Message
	DedupeKey string
}

// ExternalTranslator turns a record of a partner's source into one of this service's events.
// A nil *TranslatedEvent and a nil error ignore the record: it is acknowledged and leaves no
// marker. An error retries the record, as the event processors retry a failing handler, and then
// skips it; an error wrapping [ErrInvalid] skips it at once (no retry can read it). A panic counts
// as an error.
type ExternalTranslator func(ExternalRecord) (*TranslatedEvent, error)

// ExternalSourceProvider is a partner's source an add-on reads (for example the Kafka add-on's
// partner topic), whatever the service's own event store is: a subscription of its own over the
// partner's source. The core reads it ([ExternalSource]); translating, retrying and the dedupe
// id are the core's.
type ExternalSourceProvider interface {
	// Source is the partner's source it reads, ExternalRecord.Source.
	Source() string
	// Subscription is the name of the subscription it reads in (a consumer group on Kafka), for
	// the logs.
	Subscription() string
	// Subscribe joins the subscription as one more instance. Its contract is [EventSubscription]'s:
	// an error from Next ends it, and the core closes it and subscribes again. It never creates
	// the partner's source.
	Subscribe(ctx context.Context) (EventSubscription, error)
}

// externalSource is one configured partner source.
type externalSource struct {
	name      string
	provider  ExternalSourceProvider
	translate ExternalTranslator
}

// ExternalSource reads a partner's source into this service's events: one reader per source per
// instance, from [App.Start] until [App.Shutdown], beside the event processors. Each record goes
// through translate, and the event it becomes is dispatched locally: the event handlers of every
// processor, each in its own transaction under its marker "processor:<processor>:<dedupeId>",
// then the sagas. It is never published to the event store.
//
// The dedupe id is "<name>:<dedupeKey>" when the translation gives a dedupe key, else
// "<name>:<segment>:<position>" ("<name>:<partition>:<offset>" on Kafka): a redelivered record, or
// two records of one partner event under one key, is applied once. The handlers see that id as the
// message id and in the "id" header, name in the "source" header, the event's type and the version
// of its Go type, the record's own headers, and as correlation id the record's "correlationId"
// header, else the dedupe id. The record names no caller: the "userId" header is always empty, and
// no header of the record ever becomes a caller or a forwarded token.
//
// A record is acknowledged only after the dispatch returned, or when it is ignored or given up:
// at least once. A refused acknowledgement is logged and the reader goes on: a later one covers
// the record, and a redelivery is skipped by the markers. A translator or handler error retries it, up to the consumer's attempts with the
// consumer's backoff between them (five, one second apart), then logs it (never its payload),
// skips it and acknowledges it; an error wrapping [ErrInvalid] skips it at once. Such a record is
// never a dead letter, and the source goes on with the next one. A subscription whose read fails
// is closed and subscribed again after a backoff of 1 s doubling to 30 s. A reader that a panic
// outside the translator ended (in the provider, for example) stays stopped, logged at error and
// listed by [App.StoppedSources], until the process restarts: no automatic restart, which would
// retry a poison record without end.
//
// A pause or a reset of a processor stops none of this: they act on the processors'
// subscriptions only. Give the provider the same name (the Kafka add-on's default consumer group is
// "<service>.external.<name>"): a provider with a Name method that answers another name is refused
// by [New] with an error wrapping [ErrInvalid].
//
// The name must not be blank, must not hold spaces at its ends, must be unique among the sources,
// and neither it nor its first ':'-separated part may be "failed", "ingress", "processor" or
// "saga" (its dedupe ids
// would collide with the library's marker families): [New] refuses it, as it refuses a source in
// a service without a message store ([WithStore]), which keeps the markers. A service whose only
// events come from partners needs no event store of its own.
func ExternalSource(name string, provider ExternalSourceProvider, translate ExternalTranslator) Option {
	return func(c *config) error {
		if err := checkSourceName(name); err != nil {
			return fmt.Errorf("snodra: external source '%s': %w", name, err)
		}
		if strings.TrimSpace(name) != name {
			return fmt.Errorf("snodra: external source '%s': the name must not start or end with a space", name)
		}
		if isNilValue(provider) {
			return fmt.Errorf("snodra: external source '%s' needs a provider (the add-on that reads the partner's source)", name)
		}
		if named, ok := provider.(interface{ Name() string }); ok && named.Name() != name {
			return fmt.Errorf("%w: external source '%s' is given a provider named '%s': give both the same name (the provider's consumer group and the dedupe ids follow it)",
				ErrInvalid, name, named.Name())
		}
		if translate == nil {
			return fmt.Errorf("snodra: external source '%s' needs a translator that turns the partner's records into events", name)
		}
		for _, s := range c.sources {
			if s.name == name {
				return fmt.Errorf("snodra: external source '%s' is configured twice: source names must be unique", name)
			}
		}
		c.sources = append(c.sources, externalSource{name: name, provider: provider, translate: translate})
		return nil
	}
}

// StoppedSources are the names of the external sources whose reader a panic ended, sorted: they
// read nothing until the process starts again. Each was logged at error.
func (a *App) StoppedSources() []string {
	a.sourcesMu.Lock()
	defer a.sourcesMu.Unlock()
	return slices.Sorted(maps.Keys(a.sourcesStopped))
}

// startSources starts one reader per external source in the background work.
func (a *App) startSources() {
	for _, source := range a.cfg.sources {
		s := source
		a.background("the external source "+s.name, func(ctx context.Context) error {
			a.readSource(ctx, s)
			return nil
		})
	}
	if len(a.cfg.sources) > 0 {
		names := make([]string, 0, len(a.cfg.sources))
		for _, s := range a.cfg.sources {
			names = append(names, fmt.Sprintf("%s -> %s (%s)", s.name, s.provider.Source(), s.provider.Subscription()))
		}
		a.log.Info("external sources started", "sources", strings.Join(names, ", "))
	}
}

// readSource is one source's reader: subscribe, read until the subscription fails or the app
// stops, then subscribe again after a backoff. A panic ends it for good.
func (a *App) readSource(ctx context.Context, s externalSource) {
	defer func() {
		if r := recover(); r != nil {
			a.sourcesMu.Lock()
			if a.sourcesStopped == nil {
				a.sourcesStopped = map[string]struct{}{}
			}
			a.sourcesStopped[s.name] = struct{}{}
			a.sourcesMu.Unlock()
			a.log.Error("an external source stopped reading until the service is started again",
				"source", s.name, "panic", fmt.Sprint(r))
		}
	}()
	settings := a.cfg.events
	wait := settings.resubscribeMin
	for {
		if ctx.Err() != nil {
			return
		}
		started := a.now()
		delivered, failure := a.readSourceOnce(ctx, s)
		if ctx.Err() != nil {
			return
		}
		if delivered || a.now().Sub(started) >= settings.resubscribeMax {
			wait = settings.resubscribeMin
		}
		a.log.Warn("an external source's subscription failed; subscribing again",
			"source", s.name, "subscription", s.provider.Subscription(), "in", DurationText(wait), "error", failure)
		if !settings.sleep(ctx, wait) {
			return
		}
		wait = nextResubscribe(wait, settings)
	}
}

// readSourceOnce subscribes once and reads until the subscription fails or ctx ends, then leaves
// it (also when a panic ends the reader). delivered reports that it handed out a record.
func (a *App) readSourceOnce(ctx context.Context, s externalSource) (delivered bool, failure error) {
	sub, err := s.provider.Subscribe(ctx)
	if err != nil {
		return false, err
	}
	if isNilValue(sub) {
		return false, errors.New("the provider returned no subscription")
	}
	defer closeEventSubscription(sub)
	for {
		event, err := sub.Next(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return delivered, nil
			}
			if message := sub.TakeError(); message != "" {
				a.log.Warn("an external source's subscription reported trouble", "source", s.name, "trouble", message)
			}
			return delivered, err
		}
		switch event := event.(type) {
		case Assigned:
			a.log.Info("an external source was assigned segments", "source", s.name,
				"of", s.provider.Source(), "segments", sortedSegments(event.Segments))
		case Revoked:
			a.log.Info("an external source lost segments", "source", s.name,
				"of", s.provider.Source(), "segments", sortedSegments(event.Segments))
		case Delivery:
			delivered = true
			if !a.handleSourceRecord(ctx, s, event) {
				return delivered, nil // stopped between two attempts: not acknowledged
			}
			// Acknowledged only now: applied, ignored or given up. A refused acknowledgement is
			// logged and the subscription goes on: a later acknowledgement covers this record too,
			// and should it come again its markers skip it.
			if err := sub.Ack(event.Segment, event.Position); err != nil {
				a.log.Warn("a record of an external source could not be acknowledged",
					"source", s.name, "from", s.provider.Source(), "segment", event.Segment,
					"position", event.Position, "error", err)
			}
		}
		if message := sub.TakeError(); message != "" {
			a.log.Warn("an external source's subscription reported trouble", "source", s.name, "trouble", message)
		}
	}
}

func sortedSegments(segments []string) []string {
	sorted := slices.Clone(segments)
	slices.SortFunc(sorted, SegmentOrder)
	return sorted
}

// handleSourceRecord applies one record until it succeeds, it is ignored, or it is given up
// (its attempts exhausted, or invalid at once). false: ctx ended between two attempts, and the
// record must not be acknowledged.
func (a *App) handleSourceRecord(ctx context.Context, s externalSource, d Delivery) bool {
	settings := a.cfg.events
	for attempt := 1; ; attempt++ {
		record := ExternalRecord{Source: s.provider.Source(), Key: copyStringPointer(d.Key),
			Headers: copyStringMap(d.Headers), Payload: bytes.Clone(d.Payload), Segment: d.Segment, Position: d.Position}
		failure := a.applySourceRecord(s, record)
		if failure == nil {
			return true
		}
		var undecodable *decodeError
		if errors.Is(failure, ErrInvalid) || errors.As(failure, &undecodable) || attempt >= settings.consumerTries {
			// Never the payload: it is the partner's, and may hold what must not reach a log.
			a.log.Error("giving up on a record of an external source; skipping it",
				"source", s.name, "from", record.Source, "segment", record.Segment, "position", record.Position,
				"attempts", attempt, "errorType", fmt.Sprintf("%T", failure), "error", failure)
			return true
		}
		a.log.Warn("a record of an external source failed; trying again",
			"source", s.name, "from", record.Source, "segment", record.Segment, "position", record.Position,
			"attempt", attempt, "in", DurationText(settings.consumerBackoff), "error", failure)
		if !sleepCtx(ctx, settings.consumerBackoff) {
			return false
		}
	}
}

// applySourceRecord translates one record and dispatches the event locally.
func (a *App) applySourceRecord(s externalSource, record ExternalRecord) error {
	translated, err := translateRecord(s.translate, record)
	if err != nil {
		return err
	}
	if translated == nil {
		a.log.Debug("an external source ignored a record", "source", s.name, "from", record.Source,
			"segment", record.Segment, "position", record.Position)
		return nil
	}
	if isNilValue(translated.Event) {
		return fmt.Errorf("%w: the translation of a record of external source '%s' has no event", ErrInvalid, s.name)
	}
	typ, version, payload, err := a.describeEvent(translated.Event)
	if err != nil {
		return err
	}
	key := translated.DedupeKey
	if strings.TrimSpace(key) == "" {
		key = record.Segment + ":" + record.Position
	}
	dedupeID := s.name + ":" + key
	// The version is the one of the type the record became, whatever header the partner's record
	// carried.
	headers, correlation := externalEventHeaders(copyStringMap(record.Headers), dedupeID, typ, s.name, version)
	// The handler context, cancelled only at the hard stop: a stop does not abandon half of one
	// record's work.
	outcome, err := a.dispatchLocalEvent(a.handlerCtx, typ, payload, dedupeID, correlation, validTraceparent(headers), headers)
	if err != nil {
		return err
	}
	if outcome == localNoInterest || outcome == localSkipped {
		a.log.Debug("no handler or saga of this service takes an external source's event",
			"source", s.name, "type", typ, "version", version, "id", dedupeID)
	}
	return nil
}

// translateRecord runs the translator, turning a panic into an error.
func translateRecord(translate ExternalTranslator, record ExternalRecord) (translated *TranslatedEvent, err error) {
	defer func() {
		if r := recover(); r != nil {
			translated, err = nil, fmt.Errorf("snodra: the translator panicked: %v", r)
		}
	}()
	return translate(record)
}

// describeEvent is an event value's type name, the version of its type and its payload.
func (a *App) describeEvent(event Message) (typ string, version uint32, payload []byte, err error) {
	t := reflect.TypeOf(event)
	if err := safely(t, "MessageType", func() error {
		typ = newInstance(t).(Message).MessageType()
		return nil
	}); err != nil {
		return "", 0, nil, err
	}
	if typ == "" {
		return "", 0, nil, fmt.Errorf("%w: %v has an empty type name (MessageType returned \"\")", ErrInvalid, t)
	}
	if version, err = eventVersionOf(t, typ); err != nil {
		return "", 0, nil, err
	}
	if err := safely(t, "encoding", func() (err error) {
		payload, err = a.cfg.codec.Marshal(event)
		return err
	}); err != nil {
		return "", 0, nil, fmt.Errorf("snodra: cannot encode the event %s: %w", typ, err)
	}
	return typ, version, payload, nil
}
