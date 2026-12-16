package snodra

import "github.com/snodra/snodra-messaging-go/internal/hubpb"

// A Bus is where [Send] sends a request: [App.Commands] for a command, [App.Queries] for a point
// query. Go has no generic methods, so the calls are functions taking the bus:
//
//	receipt, err := snodra.Send[Receipt](ctx, app.Commands(), PlaceOrder{OrderID: "o-1"})
//	order, err := snodra.Send[Order](ctx, app.Queries(), GetOrder{OrderID: "o-1"})
//
// Only the library's two buses implement it.
type Bus interface {
	target() (*App, hubpb.RequestKind)
}

// CommandBus sends commands ([Send]). Get it with [App.Commands].
type CommandBus struct{ app *App }

// QueryBus sends queries: a point query ([Send]), a scatter-gather ([ScatterGather],
// [ScatterGatherStream]), a streaming query ([Stream]) and a subscription query ([Subscribe]).
// Get it with [App.Queries].
type QueryBus struct{ app *App }

// EventBus publishes events ([Publish]). Get it with [App.Events].
type EventBus struct{ app *App }

func (b CommandBus) target() (*App, hubpb.RequestKind) { return b.app, hubpb.RequestKind_COMMAND }
func (b QueryBus) target() (*App, hubpb.RequestKind)   { return b.app, hubpb.RequestKind_QUERY }

// Commands is the app's command bus.
func (a *App) Commands() CommandBus { return CommandBus{app: a} }

// Queries is the app's query bus.
func (a *App) Queries() QueryBus { return QueryBus{app: a} }

// Events is the app's event bus.
func (a *App) Events() EventBus { return EventBus{app: a} }
