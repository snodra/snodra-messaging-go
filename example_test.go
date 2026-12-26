package snodra_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	snodra "github.com/snodra/snodra-messaging-go"
)

// The examples below are the documentation's snippets (the README's and the site's Go pages'):
// they are compiled here (and only compiled: they have no Output) so they cannot rot, and
// readme_test.go checks that every Go block of the README is the lines between a pair of snippet
// markers.

// snippet:begin message-type
// A message is a Go type with a MessageType method: the wire name, declared once, on the type.
type PlaceOrder struct {
	OrderID string `json:"orderId"` // "orderId" on the wire
	Cents   int64  `json:"cents"`
}

func (PlaceOrder) MessageType() string { return "orders.PlaceOrder" }

// snippet:end

type Receipt struct {
	OrderID string `json:"orderId"`
	Total   int64  `json:"total"`
}

type GetOrder struct {
	OrderID string `json:"orderId"`
}

func (GetOrder) MessageType() string { return "orders.GetOrder" }

type ListOrders struct{}

func (ListOrders) MessageType() string { return "orders.ListOrders" }

type WatchOrder struct {
	OrderID string `json:"orderId"`
}

func (WatchOrder) MessageType() string { return "orders.WatchOrder" }

type OrderStatus struct {
	Status string `json:"status"`
}

type ArchiveOrder struct {
	OrderID string `json:"orderId"`
}

func (ArchiveOrder) MessageType() string { return "orders.ArchiveOrder" }

func Example_handler() {
	serve := func(ctx context.Context) error {
		// snippet:begin handler
		app, err := snodra.New(snodra.ServiceName("orders-service"), snodra.FromEnv())
		if err != nil {
			return err
		}
		err = snodra.CommandHandler(app, func(ctx context.Context, cmd PlaceOrder) (Receipt, error) {
			return Receipt{OrderID: cmd.OrderID, Total: cmd.Cents}, nil
		})
		if err != nil {
			return err
		}
		return app.Run(ctx) // connects to every hub, serves until ctx ends, then shuts down in order
		// snippet:end
	}
	_ = serve
}

// OrderPlaced is the event a placed order records.
type OrderPlaced struct {
	OrderID string `json:"orderId"`
	Total   int64  `json:"total"`
}

func (OrderPlaced) MessageType() string { return "orders.OrderPlaced" }

func projectOrder(context.Context, OrderPlaced) error { return nil }

func Example_event() {
	serve := func(ctx context.Context, store snodra.MessageStore, events snodra.EventStore) error {
		// snippet:begin event
		app, err := snodra.New(snodra.ServiceName("orders-service"), snodra.FromEnv(),
			snodra.WithStore(store),       // the message store: the outbox and the processed-event markers
			snodra.WithEventStore(events), // the event store: where the relay publishes and the processors read
		)
		if err != nil {
			return err
		}
		err = snodra.CommandHandler(app, func(ctx context.Context, cmd PlaceOrder) (Receipt, error) {
			// One transaction: the service's own writes and the outbox entry commit together.
			txctx, tx, err := store.Begin(ctx)
			if err != nil {
				return Receipt{}, err
			}
			defer func() { _ = tx.Rollback(txctx) }() // a no-op after the commit
			err = snodra.Publish(txctx, app.Events(), OrderPlaced{OrderID: cmd.OrderID, Total: cmd.Cents}, snodra.Key(cmd.OrderID))
			if err != nil {
				return Receipt{}, err
			}
			if err := tx.Commit(txctx); err != nil {
				return Receipt{}, err
			}
			return Receipt{OrderID: cmd.OrderID, Total: cmd.Cents}, nil
		})
		if err != nil {
			return err
		}
		// In this service or any other: the handler's writes and its processed-event marker commit together.
		err = snodra.EventHandler(app, func(ctx context.Context, e OrderPlaced) error {
			return projectOrder(ctx, e)
		}, snodra.ProcessingGroup("orders"))
		if err != nil {
			return err
		}
		return app.Run(ctx)
		// snippet:end
	}
	_ = serve
}

func Example_send() {
	var (
		ctx context.Context
		app *snodra.App
	)
	// snippet:begin send
	receipt, err := snodra.Send[Receipt](ctx, app.Commands(), PlaceOrder{OrderID: "o-1", Cents: 1250},
		snodra.RoutingKey("o-1"), snodra.Timeout(3*time.Second))
	if err != nil {
		var e *snodra.Error
		switch {
		case errors.As(err, &e):
			fmt.Println("the hub or the handler answered", e.Code, e.Message)
		case errors.Is(err, snodra.ErrNeverSent):
			fmt.Println("no handler saw it: sending it again is safe")
		case errors.Is(err, snodra.ErrOutcomeUnknown):
			fmt.Println("it may or may not have run")
		}
		return
	}
	order, err := snodra.Send[Receipt](ctx, app.Queries(), GetOrder{OrderID: receipt.OrderID})
	// snippet:end
	_, _ = order, err
}

func Example_streams() {
	var (
		ctx context.Context
		app *snodra.App
	)
	// snippet:begin streams
	// Serving a stream: the items go out under the caller's credit.
	_ = snodra.StreamingQueryHandler(app, func(ctx context.Context, _ ListOrders, w *snodra.StreamWriter[Receipt]) error {
		for _, r := range []Receipt{{OrderID: "o-1", Total: 1250}, {OrderID: "o-2", Total: 80}} {
			if err := w.Send(ctx, r); err != nil {
				return err // the caller stopped reading, or the hub stream is gone
			}
		}
		return nil
	})

	// Reading one: breaking out of the loop cancels the stream at the hub.
	for r, err := range snodra.Stream[Receipt](ctx, app.Queries(), ListOrders{}) {
		if err != nil {
			return // the last thing the sequence yields
		}
		fmt.Println(r.OrderID, r.Total)
	}

	// Asking every instance of every owner of a shared query type.
	gathered, err := snodra.ScatterGather[Receipt](ctx, app.Queries(), GetOrder{OrderID: "o-1"}, snodra.Timeout(2*time.Second))
	if err == nil {
		fmt.Println(len(gathered.Parts), "answers from", gathered.Targets, "targets")
	}

	// The same gather, each part as it arrives.
	for part, err := range snodra.ScatterGatherStream[Receipt](ctx, app.Queries(), GetOrder{OrderID: "o-1"}) {
		if err != nil {
			return // the gather failed as a whole: the last thing the sequence yields
		}
		fmt.Println(part.Service, part.Instance, part.Value, part.Err)
	}
	// snippet:end
}

func Example_subscriptions() {
	var (
		ctx context.Context
		app *snodra.App
	)
	// snippet:begin subscriptions
	// Serving a subscription: the initial result now, updates whenever you emit them. The type
	// arguments are the query, its initial result and its updates, as Subscribe[I, U] reads them.
	updates, _ := snodra.SubscriptionQueryHandler[WatchOrder, OrderStatus, OrderStatus](app, func(_ context.Context, q WatchOrder) (OrderStatus, error) {
		return OrderStatus{Status: "placed"}, nil
	})
	updates.Emit(func(q WatchOrder) bool { return q.OrderID == "o-1" }, OrderStatus{Status: "shipped"})

	// Following one.
	sub, err := snodra.Subscribe[OrderStatus, OrderStatus](ctx, app.Queries(), WatchOrder{OrderID: "o-1"})
	if err != nil {
		return
	}
	defer sub.Close()
	fmt.Println(sub.Initial.Status)
	for u, err := range sub.Updates() {
		if err != nil {
			return
		}
		fmt.Println(u.Status)
	}
	// snippet:end
}

func Example_guards() {
	var app *snodra.App
	// snippet:begin guards
	// An anonymous caller is refused before the payload is decoded; a guard needs snodra.JWKS.
	_ = snodra.CommandHandler(app, func(ctx context.Context, cmd ArchiveOrder) (snodra.Empty, error) {
		caller, _ := snodra.CallerFrom(ctx)
		fmt.Println("archived by", caller.Subject)
		return snodra.Empty{}, nil
	}, snodra.RequireRole("orders-admin"))
	// snippet:end
}

// CancelOrder is cancelled only by the customer who owns the order.
type CancelOrder struct {
	OrderID    string `json:"orderId"`
	CustomerID string `json:"customerId"`
}

func (CancelOrder) MessageType() string { return "orders.CancelOrder" }

func cancelOrder(context.Context, CancelOrder) (snodra.Empty, error) { return snodra.Empty{}, nil }

func Example_messageGuard() {
	// A guard needs the issuer's keys, to verify the caller's token.
	app, err := snodra.New(snodra.ServiceName("orders-service"), snodra.HubAddress("hub.example.test:7000"),
		snodra.JWKS("https://idp.example.test/jwks", "https://idp.example.test"))
	if err != nil {
		return
	}
	// snippet:begin message-guard-readme
	err = snodra.CommandHandler(app, cancelOrder, snodra.RequireMessage(func(c snodra.Caller, cmd CancelOrder) bool {
		return cmd.CustomerID == c.Subject
	}))
	// snippet:end
	if err != nil {
		return
	}
	// snippet:begin message-guard
	// Only the customer who owns the order may cancel it.
	_ = snodra.CommandHandler(app, cancelOrder, snodra.RequireMessage(func(c snodra.Caller, cmd CancelOrder) bool {
		return cmd.CustomerID == c.Subject
	}))
	// snippet:end
}

func Example_credentials() {
	// snippet:begin credentials
	app, err := snodra.New(
		snodra.ServiceName("orders-service"),
		snodra.HubAddress("hub.example.test:7000"),
		snodra.TLS(snodra.TLSConfig{}), // the system's roots
		snodra.JWT(snodra.NewClientCredentials(snodra.ClientCredentials{
			TokenURL:         "https://idp.example.test/oauth2/token",
			ClientSecretFile: "/run/secrets/orders-service-secret",
		})),
	)
	// snippet:end
	_, _ = app, err
}

func Example_notices() {
	// snippet:begin notices
	app, err := snodra.New(
		snodra.ServiceName("orders-service"),
		snodra.FromEnv(),
		snodra.OnNotice(func(n snodra.Notice) {
			if n.Kind == snodra.NoticeDeprecated {
				fmt.Printf("%s v%d is deprecated: %s\n", n.Type, n.PayloadVersion, n.Message)
				if !n.RetireAt.IsZero() { // the zero time: no retirement date
					fmt.Printf("it retires at %s\n", n.RetireAt.Format(time.RFC3339))
				}
			}
		}),
	)
	// snippet:end
	_, _ = app, err
}

func Example_settings() {
	// snippet:begin settings
	app, err := snodra.New(
		snodra.ServiceName("orders-service"),
		snodra.FromEnv(),                       // the SNODRA_* variables
		snodra.SubscriptionPrefix("orders-v2"), // options after FromEnv win
		snodra.SagasRelay(snodra.SagasRelayConfig{SendTimeout: 30 * time.Second}),
		snodra.ExternalCallsLease(10*time.Minute),
	)
	// snippet:end
	_, _ = app, err
}

// PaymentNotification is the body a payment provider posts to the service's webhook.
type PaymentNotification struct {
	DeliveryID string `json:"deliveryId"`
	OrderID    string `json:"orderId"`
}

// PaymentConfirmed is the service's own event for it.
type PaymentConfirmed struct {
	OrderID string `json:"orderId"`
}

func (PaymentConfirmed) MessageType() string { return "orders.PaymentConfirmed" }

func Example_webhook() {
	var app *snodra.App
	// snippet:begin webhook
	secret, previous := os.Getenv("PAYMENTS_WEBHOOK_SECRET"), os.Getenv("PAYMENTS_WEBHOOK_PREVIOUS_SECRET")
	http.HandleFunc("POST /payments/webhook", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil || !snodra.VerifyWebhook(secret, previous, r.Header, body) { // the raw bytes
			http.Error(w, "unverified", http.StatusUnauthorized)
			return
		}
		var n PaymentNotification
		if err := json.Unmarshal(body, &n); err != nil {
			http.Error(w, "unreadable", http.StatusBadRequest)
			return
		}
		// IngressAccepted or IngressDuplicate: both are a success for the provider.
		_, err = snodra.AcceptExternal(r.Context(), app, "payments", n.DeliveryID, PaymentConfirmed{OrderID: n.OrderID})
		switch {
		case errors.Is(err, snodra.ErrIngressRefused): // refused before anything ran: a blank delivery id
			http.Error(w, err.Error(), http.StatusBadRequest)
		case err != nil: // a handler or the store failed: the provider sends it again, applied then
			http.Error(w, "try again", http.StatusServiceUnavailable)
		default:
			w.WriteHeader(http.StatusOK)
		}
	})
	// snippet:end
}
