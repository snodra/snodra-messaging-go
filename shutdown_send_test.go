package snodra

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/snodra/snodra-messaging-go/internal/fakehub"
)

// A call once shutdown began, and one still waiting for a hub when it begins, is never sent and
// says so: ErrNeverSent, "'<type>' not sent: the app is shutting down".
func TestACallOnceShutdownBeganIsNeverSent(t *testing.T) {
	const want = "'orders.PlaceOrder' not sent: the app is shutting down"
	hub := fakehub.Start(t)
	app := startApp(t, HubAddress(hub.Addr()))
	s := hub.Next(t)
	s.RecvRegister(t) // never acknowledged: a call waits for a hub
	waiting := async(func() (Empty, error) {
		return Send[Empty](context.Background(), app.Commands(), PlaceOrder{}, Timeout(10*time.Second))
	})
	time.Sleep(100 * time.Millisecond)
	shut := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		shut <- app.Shutdown(ctx)
	}()
	select {
	case o := <-waiting:
		if !errors.Is(o.err, ErrNeverSent) || !containsText(o.err, want) {
			t.Fatalf("the waiting call: %v", o.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the waiting call did not end when shutdown began")
	}
	if err := <-shut; err != nil {
		t.Logf("shutdown: %v", err)
	}
	_, err := Send[Empty](context.Background(), app.Commands(), PlaceOrder{})
	if !errors.Is(err, ErrNeverSent) || !containsText(err, want) {
		t.Fatalf("a call after shutdown: %v", err)
	}
}

func containsText(err error, text string) bool {
	return err != nil && strings.Contains(err.Error(), text)
}
