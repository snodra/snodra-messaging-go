// Package seam is how the snodratest package reaches the parts of the core it drives and that
// are not part of the core's API: the application's clock, the saga stage and the deadline firing
// of an app that is not started, the encoding of a message as the app encodes it, and an app
// without hub connections. The core sets every hook in its init; being internal, nothing outside
// this module can import it, so the hooks are reachable by a library user only through
// snodratest.
//
// The core's types cannot be named here (the core imports this package), so the hooks take and
// return them as any: an app is a *snodra.App, a deadline a snodra.SagaDeadline, a message a
// snodra.Message and an option a snodra.Option.
package seam

import (
	"context"
	"time"
)

// Info is what the test kit reads of an app: its service name, its events source and its stores.
type Info struct {
	Service    string
	Source     string
	Store      any // the snodra.MessageStore, nil without one
	EventStore any // the snodra.EventStore, nil without one
}

var (
	// SetClock replaces the app's clock: every time the library stamps itself, the saga stage
	// and the deadline scheduler included. Set it before the app does any work.
	SetClock func(app any, now func() time.Time)
	// PrepareSagas readies the registered sagas of an app that is not started, as Start does,
	// so DeliverSagaEvent and FireDeadline can drive them; it returns the registration errors,
	// and an error when no saga is registered or the app is started.
	PrepareSagas func(app any) error
	// DeliverSagaEvent runs the saga stage for one event, as the consumer does after stage 1:
	// id is the message id, headers its headers (the correlation id among them, the id when
	// absent), payload as published. The error is a store failure; a handler's failure is parked
	// as a saga failure.
	DeliverSagaEvent func(ctx context.Context, app any, id, typeName string, headers map[string]string, payload []byte) error
	// FireDeadline fires one deadline as the deadline scheduler does once it claimed it, with
	// the scheduler's attempts; the error is why it did not fire.
	FireDeadline func(ctx context.Context, app any, deadline any) error
	// Encode is the message's wire type name and its payload, encoded with the app's codec.
	Encode func(app any, message any) (typeName string, payload []byte, err error)
	// EventVersion is the schema version an event of message's type is published with.
	EventVersion func(message any) (uint32, error)
	// Describe reads the app's service name, events source and stores.
	Describe func(app any) Info
	// WithoutHubs is an Option for an app that connects to no hub: it needs no hub address, its
	// event side runs on its stores, a request for a type it does not handle itself fails as
	// never sent, and Ready never reports ready (it returns when its context ends or the app
	// stops).
	WithoutHubs func() any
	// SagaCorrelationHeader is the header of a saga's dispatch entry that carries the
	// correlation id of the message whose handling recorded it.
	SagaCorrelationHeader string

	// The in-memory message store's reads (store is a *snodra.MemoryMessageStore), each a copy of
	// only what it names.

	// StoreMark is the store's count of committed writes, for DispatchSince.
	StoreMark func(store any) uint64
	// DispatchSince is the saga dispatch entries first written after mark, in write order, as a
	// []snodra.SagaDispatch (every entry for mark 0).
	DispatchSince func(store any, mark uint64) any
	// ScheduledDeadlines is the scheduled deadlines by due time, then in the order they were
	// written, as a []snodra.SagaDeadline.
	ScheduledDeadlines func(store any) any
	// LiveSagas is the live saga instances, oldest first, as a []snodra.Saga, and how many
	// instances there are, ended ones included.
	LiveSagas func(store any) (live any, total int)
	// ProcessedIDs is the ids of the committed processed-event markers, oldest first.
	ProcessedIDs func(store any) []string
)
