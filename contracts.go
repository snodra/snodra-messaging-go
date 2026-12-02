package snodra

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"sort"

	"github.com/snodra/snodra-messaging-go/internal/hubpb"
)

// The contracts a Register declares: one MessageContract per command or query type the instance
// handles and one EventContract per event type it consumes, built when the handler is registered
// (a type with no schema, a version of 0 or a document over the limits fails the registration,
// so Start fails before any connection opens) and carried by every Register that has types.
// See https://snodra.damoreira.com/docs/library-authors/contracts/.

// handlerDocuments are the payload and response documents of a handler of M of kind, for the
// answer type R: the reply of a command or query, the item of a streaming query. A subscription
// query has its own builder, [subscriptionHandlerDocuments].
func handlerDocuments[M Message, R any](kind handlerKind, name string) (payload, response document, err error) {
	if payload, err = payloadDocument[M](); err == nil {
		response, err = responseDocument[M, R]()
	}
	return payload, response, contractError(kind, name, err)
}

// subscriptionHandlerDocuments are the documents of the subscription query M, whose initial
// answer is an I and whose updates are U.
func subscriptionHandlerDocuments[M Message, I, U any](name string) (payload, response document, err error) {
	if payload, err = payloadDocument[M](); err == nil {
		response, err = subscriptionDocument[M, I, U]()
	}
	return payload, response, contractError(kindSubscription, name, err)
}

// eventDocument is the document of the event type E named name: its version and schema.
func eventDocument[E Message](name string) (document, error) {
	if err := refuseResponseOverride(reflect.TypeFor[E](), "an event type"); err != nil {
		return document{}, fmt.Errorf("snodra: the contract of event %s: %w", name, err)
	}
	doc, err := payloadDocument[E]()
	if err != nil {
		return document{}, fmt.Errorf("snodra: the contract of event %s: %w", name, err)
	}
	return doc, nil
}

// funcName is the name of the function f, for the errors about the handler it is.
func funcName(f any) string {
	v := reflect.ValueOf(f)
	if v.Kind() != reflect.Func || v.IsNil() {
		return "(no handler)"
	}
	if fn := runtime.FuncForPC(v.Pointer()); fn != nil {
		return fn.Name()
	}
	return "(a handler)"
}

func contractError(kind handlerKind, name string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("snodra: the contract of %s %s: %w", kind, name, err)
}

// messageContracts are the contracts of the registered commands and queries, sorted by type.
// Called by Start with a.mu held, after the handlers are fixed.
func (a *App) messageContracts() []*hubpb.MessageContract {
	names := make([]string, 0, len(a.handlers))
	for name := range a.handlers {
		names = append(names, name)
	}
	slices.Sort(names)
	contracts := make([]*hubpb.MessageContract, 0, len(names))
	for _, name := range names {
		h := a.handlers[name]
		kind := hubpb.ContractKind_CONTRACT_KIND_QUERY
		if h.kind == kindCommand {
			kind = hubpb.ContractKind_CONTRACT_KIND_COMMAND
		}
		contracts = append(contracts, &hubpb.MessageContract{
			Type:            name,
			Kind:            kind,
			Shared:          h.kind != kindCommand && h.cfg.shared,
			Subscription:    h.kind == kindSubscription,
			PayloadVersion:  h.payload.version,
			ResponseVersion: h.response.version,
			PayloadSchema:   h.payload.schema,
			ResponseSchema:  h.response.schema,
			SchemaOverride:  h.payload.override || h.response.override,
		})
	}
	return contracts
}

// eventConsumer is one handler of an event type, in a processor or a saga, with the document of
// the event type it decodes to.
type eventConsumer struct {
	label string
	doc   document
}

// eventConsumers are the consumers of every event type across the processors and the sagas, in
// a stable order: the processors by name, then the sagas as registered. The saga failure notice
// (snodra.SagaCommandFailed) is left out: it is dispatched inside the instance only, never
// published, so the hub has nothing to catalogue for it.
func (a *App) eventConsumers() map[string][]eventConsumer {
	consumers := map[string][]eventConsumer{}
	processors := make([]string, 0, len(a.eventHandlers))
	for processor := range a.eventHandlers {
		processors = append(processors, processor)
	}
	slices.Sort(processors)
	for _, processor := range processors {
		for eventType, handlers := range a.eventHandlers[processor] {
			if eventType == commandFailedTypeName {
				continue
			}
			for _, h := range handlers {
				consumers[eventType] = append(consumers[eventType], eventConsumer{
					label: fmt.Sprintf("%s in processor %q", h.label, processor), doc: h.doc})
			}
		}
	}
	for _, typ := range a.sagaTypes {
		for eventType, handlers := range typ.handlers {
			if eventType == commandFailedTypeName {
				continue
			}
			for _, h := range handlers {
				consumers[eventType] = append(consumers[eventType], eventConsumer{
					label: fmt.Sprintf("%s in saga %q", h.label, typ.name), doc: h.doc})
			}
		}
	}
	return consumers
}

// buildEventContracts are the contracts of the consumed event types, sorted by type, and the errors of
// the types two handlers disagree on (those keep the contract of their first handler). Called by
// Start with a.mu held, after the handlers are fixed.
func (a *App) buildEventContracts() ([]*hubpb.EventContract, error) {
	consumers := a.eventConsumers()
	types := make([]string, 0, len(consumers))
	for eventType := range consumers {
		types = append(types, eventType)
	}
	sort.Strings(types)
	var errs []error
	contracts := make([]*hubpb.EventContract, 0, len(types))
	for _, eventType := range types {
		list := consumers[eventType]
		first := list[0]
		override := false
		for _, other := range list {
			override = override || other.doc.override
			if other.doc.version != first.doc.version {
				errs = append(errs, conflictingEvent(eventType, first, other, "different versions"))
			} else if !sameSchema(first.doc.schema, other.doc.schema) {
				errs = append(errs, conflictingEvent(eventType, first, other, "different schemas"))
			}
		}
		contracts = append(contracts, &hubpb.EventContract{
			Type: eventType, PayloadVersion: first.doc.version, PayloadSchema: first.doc.schema, SchemaOverride: override,
		})
	}
	return contracts, errors.Join(errs...)
}

func conflictingEvent(eventType string, first, other eventConsumer, why string) error {
	return fmt.Errorf("snodra: the event type '%s' is consumed by %s (version %d) and %s (version %d) with %s: every handler of one event type must declare the same version and schema",
		eventType, first.label, first.doc.version, other.label, other.doc.version, why)
}

// sameSchema compares two documents as the hub does: by their canonical form.
func sameSchema(a, b []byte) bool {
	if bytes.Equal(a, b) {
		return true
	}
	ca, errA := canonicalJSON(a)
	cb, errB := canonicalJSON(b)
	return errA == nil && errB == nil && bytes.Equal(ca, cb)
}

// MessageContract is the contract of one command or query type an app handles, as its Register
// declares it to a hub.
type MessageContract struct {
	// Type is the wire type name.
	Type string
	// Kind is the handler's kind: "command", "query", "streaming-query" or "subscription-query".
	Kind string
	// Version is the payload's schema version.
	Version uint32
	// Schema is the JSON Schema of the payload.
	Schema json.RawMessage
	// ResponseSchema is the JSON Schema of the answer: a command's or a query's reply, a
	// streaming query's item, a subscription query's initial result.
	ResponseSchema json.RawMessage
}

// EventContract is the contract of one event type an app consumes, in an event processor or a
// saga, as its Register declares it to a hub.
type EventContract struct {
	// Type is the event's wire type name.
	Type string
	// Version is the payload's schema version.
	Version uint32
	// Schema is the JSON Schema of the payload.
	Schema json.RawMessage
}

// Contracts are the contracts an app declares to the hubs, each list sorted by type.
type Contracts struct {
	// Messages are the commands and queries the app handles.
	Messages []MessageContract
	// Events are the event types it consumes; the saga failure notice
	// ([SagaCommandFailed]), dispatched inside the instance only, is not one.
	Events []EventContract
}

// Contracts are the contracts this app declares to a hub: those of the handlers and sagas
// registered so far before [App.Start], and those every Register carries after it. The error is
// the registration's, as Start would return it (a contract that cannot be built, two handlers of
// one event type that disagree); the contracts that could be built come with it. The schemas
// are the caller's copies.
// See https://snodra.damoreira.com/docs/library-authors/contracts/.
func (a *App) Contracts() (Contracts, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	messages := a.messageContracts()
	events, _ := a.buildEventContracts()
	out := Contracts{
		Messages: make([]MessageContract, 0, len(messages)),
		Events:   make([]EventContract, 0, len(events)),
	}
	for _, m := range messages {
		out.Messages = append(out.Messages, MessageContract{
			Type: m.GetType(), Kind: a.handlers[m.GetType()].kind.contractKind(), Version: m.GetPayloadVersion(),
			Schema: bytes.Clone(m.GetPayloadSchema()), ResponseSchema: bytes.Clone(m.GetResponseSchema()),
		})
	}
	for _, e := range events {
		out.Events = append(out.Events, EventContract{
			Type: e.GetType(), Version: e.GetPayloadVersion(), Schema: bytes.Clone(e.GetPayloadSchema()),
		})
	}
	return out, a.registrationError()
}

// contractKind is the kind's name in a [MessageContract].
func (k handlerKind) contractKind() string {
	switch k {
	case kindCommand:
		return "command"
	case kindStream:
		return "streaming-query"
	case kindSubscription:
		return "subscription-query"
	default:
		return "query"
	}
}
