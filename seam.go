package snodra

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/snodra/snodra-messaging-go/internal/seam"
)

// The hooks of the test kit (snodratest), through an internal package: see internal/seam.
func init() {
	seam.SetClock = func(app any, now func() time.Time) { app.(*App).now = now }
	seam.PrepareSagas = func(app any) error { return app.(*App).prepareSagas() }
	seam.DeliverSagaEvent = func(ctx context.Context, app any, id, typeName string, headers map[string]string, payload []byte) error {
		return app.(*App).deliverSagaEvent(ctx, id, typeName, headers, payload)
	}
	seam.FireDeadline = func(ctx context.Context, app any, deadline any) error {
		a := app.(*App)
		if a.sagaRuntime == nil {
			return errors.New("snodra: the sagas are not prepared")
		}
		return newDeadlineScheduler(a).apply(ctx, deadline.(SagaDeadline))
	}
	seam.Encode = func(app any, message any) (string, []byte, error) {
		m, ok := message.(Message)
		if !ok || m == nil {
			return "", nil, fmt.Errorf("snodra: %T is not a message", message)
		}
		typ, err := messageName(m)
		if err != nil {
			return "", nil, err
		}
		payload, err := app.(*App).cfg.codec.Marshal(m)
		if err != nil {
			return "", nil, fmt.Errorf("snodra: cannot encode %s: %w", typ, err)
		}
		return typ, payload, nil
	}
	seam.EventVersion = func(message any) (uint32, error) {
		m, ok := message.(Message)
		if !ok || m == nil {
			return 0, fmt.Errorf("snodra: %T is not a message", message)
		}
		typ, err := messageName(m)
		if err != nil {
			return 0, err
		}
		return eventVersionOf(reflect.TypeOf(m), typ)
	}
	seam.Describe = func(app any) seam.Info {
		a := app.(*App)
		info := seam.Info{Service: a.cfg.service, Source: a.cfg.events.source}
		if a.cfg.store != nil {
			info.Store = a.cfg.store
		}
		if a.cfg.eventStore != nil {
			info.EventStore = a.cfg.eventStore
		}
		return info
	}
	seam.WithoutHubs = func() any { return withoutHubs() }
	seam.SagaCorrelationHeader = sagaCorrelationHeader
	seam.StoreMark = func(store any) uint64 { return store.(*MemoryMessageStore).writeMark() }
	seam.DispatchSince = func(store any, mark uint64) any { return store.(*MemoryMessageStore).dispatchSince(mark) }
	seam.ScheduledDeadlines = func(store any) any { return store.(*MemoryMessageStore).scheduledDeadlines() }
	seam.LiveSagas = func(store any) (any, int) { return store.(*MemoryMessageStore).liveSagas() }
	seam.ProcessedIDs = func(store any) []string { return store.(*MemoryMessageStore).processedIDs() }
}

// withoutHubs makes an app that connects to no hub (seam.WithoutHubs).
func withoutHubs() Option {
	return func(c *config) error {
		c.withoutHubs = true
		return nil
	}
}

// prepareSagas readies the registered sagas of an app that is not started, as Start does.
func (a *App) prepareSagas() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.started || a.stopping {
		return errAlreadyStarted
	}
	if err := a.registrationError(); err != nil {
		return err
	}
	if len(a.sagaTypes) == 0 {
		return errors.New("snodra: no saga is registered")
	}
	if err := a.checkEventStartup(); err != nil {
		return err
	}
	a.sagaRuntime = newSagaRuntime(a)
	return nil
}

// deliverSagaEvent runs the saga stage for one event, as processSagas does for a delivery.
func (a *App) deliverSagaEvent(ctx context.Context, id, typeName string, headers map[string]string, payload []byte) error {
	if a.sagaRuntime == nil {
		return errors.New("snodra: the sagas are not prepared")
	}
	correlation := headers[HeaderCorrelationID]
	if correlation == "" {
		correlation = id
	}
	_, err := a.sagaRuntime.process(ctx, sagaMessage{
		id: id, typeName: typeName, correlationID: correlation,
		traceparent: validTraceparent(headers), headers: copyStringMap(headers),
	}, payload)
	return err
}
