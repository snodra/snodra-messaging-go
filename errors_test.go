package snodra

import (
	"errors"
	"fmt"
	"testing"

	"github.com/snodra/snodra-messaging-go/internal/hubpb"
)

func TestEveryCodeReadsAsItself(t *testing.T) { // SG-17 for the messages
	ownText := map[int32]string{ // the hub's message is replaced
		1: "No handler registered for 'orders.PlaceOrder'",
		2: "Timed out waiting for reply to 'orders.PlaceOrder'",
		3: "Handler for 'orders.PlaceOrder' disconnected",
		8: "Handler for 'orders.PlaceOrder' is busy: its hub queue or session buffer is full",
		9: "m", // the hub's message
	}
	for c := int32(1); c <= 9; c++ {
		e := errorFromWire("orders.PlaceOrder", &hubpb.Error{Code: hubpb.ErrorCode(c), Message: "m", Details: []byte(`{"a":1}`)})
		is(t, e.Code, Code(c))
		want, ok := ownText[c]
		if !ok {
			want = "m"
		}
		is(t, e.Message, want)
		is(t, string(e.Details), map[bool]string{true: `{"a":1}`, false: ""}[c == 4]) // details only for HANDLER_ERROR
	}
	is(t, errorFromWire("x.Y", &hubpb.Error{Code: 0}).Code, CodeHandlerError)  // ERROR_CODE_UNSPECIFIED
	is(t, errorFromWire("x.Y", &hubpb.Error{Code: 42}).Code, CodeHandlerError) // unknown code
	is(t, errorFromWire("x.Y", &hubpb.Error{Code: 42, Message: "odd"}).Message, "odd")
}

func TestTheErrorAPIThroughWrappers(t *testing.T) {
	var e *Error
	wrapped := fmt.Errorf("stock: %w", errorFromWire("x.Y", &hubpb.Error{Code: hubpb.ErrorCode_HANDLER_ERROR, Message: "m"}))
	is(t, errors.As(wrapped, &e), true)
	is(t, e.Code, CodeHandlerError)
	is(t, errors.Is(fmt.Errorf("a: %w", fmt.Errorf("b: %w", ErrNeverSent)), ErrNeverSent), true)
	is(t, errors.Is(fmt.Errorf("a: %w", ErrOutcomeUnknown), ErrOutcomeUnknown), true)
	is(t, WithDetails(nil, map[string]int{"a": 1}), nil)
	// Details on a coded error keep its code (and are not sent: details are for HANDLER_ERROR).
	w := errorToWire("r-1", WithDetails(InvalidRequest("bad sku"), map[string]string{"field": "sku"}))
	is(t, w.GetCode(), hubpb.ErrorCode_INVALID_REQUEST)
	is(t, w.GetMessage(), "bad sku")
	// Details that cannot be marshalled are dropped; the error stays.
	base := errors.New("invalid")
	is(t, WithDetails(base, make(chan int)), base)
}

func TestHandlerErrorsMapToTheirCodes(t *testing.T) {
	is(t, errorToWire("r-1", errors.New("out of stock")).GetCode(), hubpb.ErrorCode_HANDLER_ERROR)
	is(t, errorToWire("r-1", errors.New("out of stock")).GetMessage(), "out of stock")
	is(t, errorToWire("r-1", errors.New("a\nb\r\nc")).GetMessage(), "a b c") // never a line break
	is(t, errorToWire("r-1", fmt.Errorf("check: %w", PermissionDenied("orders-user required"))).GetCode(), hubpb.ErrorCode_PERMISSION_DENIED)
	is(t, errorToWire("r-1", Unauthenticated("no token")).GetCode(), hubpb.ErrorCode_UNAUTHENTICATED)
	is(t, errorToWire("r-1", InvalidRequest("bad sku")).GetCode(), hubpb.ErrorCode_INVALID_REQUEST)
	d := errorToWire("r-1", WithDetails(errors.New("invalid"), map[string]string{"field": "sku"}))
	is(t, string(d.GetDetails()), `{"field":"sku"}`)
	is(t, d.GetRequestId(), "r-1")
}

func TestAFailedNestedCallIsTheHandlersOwnError(t *testing.T) {
	nested := errorFromWire("orders.Reserve", &hubpb.Error{Code: hubpb.ErrorCode_NO_HANDLER, Message: "no instance"})
	w := errorToWire("r-1", fmt.Errorf("stock: %w", nested))
	is(t, w.GetCode(), hubpb.ErrorCode_HANDLER_ERROR) // never NO_HANDLER passed through
}

func TestCodeNamesAndErrorText(t *testing.T) {
	is(t, CodeNoHandler.String(), "NO_HANDLER")
	is(t, CodeCancelled.String(), "CANCELLED")
	is(t, (&Error{Code: CodeTimeout, Message: "slow"}).Error(), "TIMEOUT: slow")
}

func TestDetailsGoOnTheWireOnlyForHandlerError(t *testing.T) {
	d := map[string]string{"field": "sku"}
	is(t, string(errorToWire("r-1", WithDetails(errors.New("invalid"), d)).GetDetails()), `{"field":"sku"}`)
	for _, err := range []error{
		WithDetails(InvalidRequest("bad sku"), d),
		WithDetails(PermissionDenied("orders-user required"), d),
		InvalidRequest("bad sku"),
	} {
		w := errorToWire("r-1", err)
		is(t, w.GetCode() != hubpb.ErrorCode_HANDLER_ERROR, true)
		is(t, len(w.GetDetails()), 0)
	}
}

func TestErrorToWireOfNilIsAHandlerError(t *testing.T) {
	w := errorToWire("r-1", nil)
	is(t, w.GetCode(), hubpb.ErrorCode_HANDLER_ERROR)
	is(t, w.GetRequestId(), "r-1")
	is(t, w.GetMessage() != "", true)
}

func TestTheMessagesOfTheCodesNoHandlerProduces(t *testing.T) { // SG-17
	// A subscription's RESOURCE_EXHAUSTED says why; a CANCELLED without a message says who.
	is(t, subscriptionErrorFromWire("orders.WatchOrders", &hubpb.Error{Code: hubpb.ErrorCode_RESOURCE_EXHAUSTED, Message: "subscription limit (2) reached"}).Message,
		"Handler for 'orders.WatchOrders' is busy: subscription limit (2) reached")
	is(t, subscriptionErrorFromWire("orders.WatchOrders", &hubpb.Error{Code: hubpb.ErrorCode_RESOURCE_EXHAUSTED}).Message,
		"Handler for 'orders.WatchOrders' is busy: its hub queue or session buffer is full")
	is(t, errorFromWire("orders.GetOrder", &hubpb.Error{Code: hubpb.ErrorCode_RESOURCE_EXHAUSTED, Message: "queue full"}).Message,
		"Handler for 'orders.GetOrder' is busy: its hub queue or session buffer is full")
	is(t, errorFromWire("orders.ListOrders", &hubpb.Error{Code: hubpb.ErrorCode_CANCELLED}).Message, "cancelled by the hub")
}

// A NO_HANDLER whose hub message names the live contracts keeps it as Detail, after the fixed text.
func TestNoHandlerKeepsTheHubsLiveVersions(t *testing.T) {
	hubText := "no handler for orders.PlaceOrder (payload 1, response 1); live: (payload 2, response 2)"
	e := errorFromWire("orders.PlaceOrder", &hubpb.Error{Code: hubpb.ErrorCode_NO_HANDLER, Message: hubText})
	is(t, e.Code, CodeNoHandler)
	is(t, e.Message, "No handler registered for 'orders.PlaceOrder'") // the fixed text stays
	is(t, e.Detail, hubText)
	is(t, e.Error(), "NO_HANDLER: No handler registered for 'orders.PlaceOrder': "+hubText)

	several := "no handler for orders.PlaceOrder (payload 3, response 3); live: (payload 1, response 1), (payload 2, response 2)"
	is(t, errorFromWire("orders.PlaceOrder", &hubpb.Error{Code: hubpb.ErrorCode_NO_HANDLER, Message: several}).Detail, several)

	// A message with no "; live: " is not a detail, for the hub's other NO_HANDLER texts too.
	for _, plain := range []string{"", "no instance", "No handler registered for type orders.PlaceOrder"} {
		e := errorFromWire("orders.PlaceOrder", &hubpb.Error{Code: hubpb.ErrorCode_NO_HANDLER, Message: plain})
		is(t, e.Detail, "")
		is(t, e.Error(), "NO_HANDLER: No handler registered for 'orders.PlaceOrder'")
	}
	// Other codes never carry one.
	is(t, errorFromWire("x.Y", &hubpb.Error{Code: hubpb.ErrorCode_TIMEOUT, Message: "a; live: b"}).Detail, "")
	is(t, subscriptionErrorFromWire("x.Y", &hubpb.Error{Code: hubpb.ErrorCode_NO_HANDLER, Message: hubText}).Detail, hubText)
}
