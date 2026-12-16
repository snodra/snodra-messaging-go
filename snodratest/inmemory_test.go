package snodratest_test

import (
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	snodra "github.com/snodra/snodra-messaging-go"
	"github.com/snodra/snodra-messaging-go/snodratest"
)

// shipping ships every order it is told of, in the processor "shipping", and publishes that it
// did; a poison order fails.
func shipping(app *snodra.App) error {
	return snodra.EventHandler(app, func(ctx context.Context, e orderPlaced) error {
		if e.Cents < 0 {
			return errors.New("cannot ship " + e.OrderID)
		}
		return snodra.Publish(ctx, app.Events(), orderShipped{OrderID: e.OrderID}, snodra.Key(e.OrderID))
	}, snodra.ProcessingGroup("shipping"))
}

func TestAPublishedEventReachesTheHandlerAndIsReadBack(t *testing.T) {
	m := snodratest.NewInMemory(t, shipping, snodra.ServiceName("orders-service"))
	if m.App() == nil {
		t.Fatal("no app")
	}
	id := m.Publish(orderPlaced{OrderID: "o-1", Cents: 10}, "o-1", map[string]string{"tenant": "t-1"})
	m.AwaitProcessed(id, "shipping", 10*time.Second)
	if !slices.Contains(m.Processed(), snodra.ProcessorMarker("shipping", id)) {
		t.Fatalf("the marker of %s is not read back: %v", id, m.Processed())
	}
	published := m.AwaitPublished(1, 10*time.Second)
	if len(published) != 1 {
		t.Fatalf("published: %+v", published)
	}
	event := published[0]
	if event.Headers[snodra.HeaderType] != "orders.OrderShipped" || event.Headers[snodra.HeaderSource] != "orders-service" ||
		event.Key == nil || *event.Key != "o-1" {
		t.Fatalf("the published event: %+v", event)
	}
	var shipped orderShipped
	if err := json.Unmarshal(event.Payload, &shipped); err != nil || shipped.OrderID != "o-1" {
		t.Fatalf("the payload %s: %v", event.Payload, err)
	}
	// What the test published is not what the service published.
	if got := m.Published(); len(got) != 1 {
		t.Fatalf("Published reads %d events, want the service's one", len(got))
	}
	if letters := m.DeadLetters(""); len(letters) != 0 {
		t.Fatalf("dead letters: %+v", letters)
	}
}

func TestADeadLetterIsReadBack(t *testing.T) {
	t.Setenv("SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS", "1")
	m := snodratest.NewInMemory(t, shipping, snodra.FromEnv(), snodra.ServiceName("orders-service"))
	id := m.Publish(orderPlaced{OrderID: "o-3", Cents: -1}, "o-3", nil)
	letters := m.AwaitDeadLetters("shipping", 1, 10*time.Second)
	if len(letters) != 1 {
		t.Fatalf("letters: %+v", letters)
	}
	letter := letters[0]
	if letter.EventID != id || letter.Reason != snodra.DeadLetterHandlerFailed || letter.Key == nil || *letter.Key != "o-3" ||
		!strings.Contains(letter.Error.Message, "cannot ship o-3") {
		t.Fatalf("the letter: %+v", letter)
	}
	if got := m.DeadLetters(""); len(got) != 1 || got[0].ID != letter.ID {
		t.Fatalf("every processor's letters: %+v", got)
	}
	if got := m.DeadLetters("default"); len(got) != 0 {
		t.Fatalf("the default processor's letters: %+v", got)
	}
}

// The helper's app is stopped when the test ends and leaves no goroutine behind.
func TestTheInMemoryAppStopsWithTheTest(t *testing.T) {
	before := runtime.NumGoroutine()
	t.Run("a test", func(t *testing.T) {
		m := snodratest.NewInMemory(t, shipping)
		m.Publish(orderPlaced{OrderID: "o-1", Cents: 1}, "", nil)
		m.AwaitPublished(1, 10*time.Second)
	})
	deadline := time.Now().Add(10 * time.Second)
	for runtime.NumGoroutine() > before {
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<20)
			t.Fatalf("%d goroutines, %d before:\n%s", runtime.NumGoroutine(), before, buf[:runtime.Stack(buf, true)])
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A wait that runs out fails the test naming what it waited for and what it saw; options that
// replace the helper's stores are refused.
func TestAnInMemoryWaitThatRunsOutSaysWhatItSaw(t *testing.T) {
	failures, completed := run(t, func(tb testing.TB) {
		m := snodratest.NewInMemory(tb, nil)
		m.AwaitPublished(1, 50*time.Millisecond)
	})
	if completed || len(failures) != 1 || !strings.Contains(failures[0], "1 event(s) published by service within 50ms") {
		t.Fatalf("completed %t, failures %q", completed, failures)
	}
	failures, completed = run(t, func(tb testing.TB) {
		snodratest.NewInMemory(tb, nil, snodra.WithStore(snodra.NewMemoryMessageStore()))
	})
	if completed || len(failures) != 1 || !strings.Contains(failures[0], "its own in-memory stores") {
		t.Fatalf("completed %t, failures %q", completed, failures)
	}
}

// An empty processor is the default one, where a handler runs unless ProcessingGroup names another.
func TestAwaitProcessedReadsAnEmptyProcessorAsTheDefaultOne(t *testing.T) {
	m := snodratest.NewInMemory(t, func(app *snodra.App) error {
		return snodra.EventHandler(app, func(context.Context, orderPlaced) error { return nil })
	})
	id := m.Publish(orderPlaced{OrderID: "o-1", Cents: 1}, "o-1", nil)
	m.AwaitProcessed(id, "", 10*time.Second)
	if !slices.Contains(m.Processed(), snodra.ProcessorMarker(snodra.DefaultProcessor, id)) {
		t.Fatalf("the default processor's marker: %v", m.Processed())
	}
}
