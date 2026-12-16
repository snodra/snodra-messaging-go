package snodra

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/snodra/snodra-messaging-go/internal/fakehub"
	"github.com/snodra/snodra-messaging-go/internal/hubpb"
)

const testIssuer = "https://issuer.test"

var (
	rsaOnce            sync.Once
	rsaKey, rsaForeign *rsa.PrivateKey
	rsaErr             error
)

// testKeys are the issuer's RSA key and one its JWKS never publishes, made once per run.
func testKeys(t *testing.T) (published, foreign *rsa.PrivateKey) {
	t.Helper()
	rsaOnce.Do(func() {
		if rsaKey, rsaErr = rsa.GenerateKey(rand.Reader, 2048); rsaErr == nil {
			rsaForeign, rsaErr = rsa.GenerateKey(rand.Reader, 2048)
		}
	})
	if rsaErr != nil {
		t.Fatal(rsaErr)
	}
	return rsaKey, rsaForeign
}

func b64url(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

func jsonSegment(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b64url(b)
}

// mint is an RS256 token of claims under key id kid, signed with key.
func mint(t *testing.T, key *rsa.PrivateKey, kid string, claims map[string]any) string {
	t.Helper()
	input := jsonSegment(t, map[string]any{"alg": "RS256", "typ": "JWT", "kid": kid}) + "." + jsonSegment(t, claims)
	sum := sha256.Sum256([]byte(input))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, sum[:])
	if err != nil {
		t.Fatal(err)
	}
	return input + "." + b64url(sig)
}

// readableToken is a signed-looking token whose signature nobody checks (a service without a
// JWKS reads its claims unverified).
func readableToken(t *testing.T, claims map[string]any) string {
	t.Helper()
	return jsonSegment(t, map[string]any{"alg": "RS256", "typ": "JWT"}) + "." + jsonSegment(t, claims) + "." + b64url([]byte("signature"))
}

// userClaims are the issuer's claims for sub, expiring after exp, with extra claims added.
func userClaims(sub string, exp time.Duration, extra map[string]any) map[string]any {
	now := time.Now().Unix()
	c := map[string]any{"iss": testIssuer, "sub": sub, "iat": now, "exp": now + int64(exp/time.Second)}
	for k, v := range extra {
		c[k] = v
	}
	return c
}

// testJWKS serves the published key as k1, counting the fetches.
func testJWKS(t *testing.T) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	key, _ := testKeys(t)
	var fetches atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fetches.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []any{map[string]any{
			"kty": "RSA", "kid": "k1", "use": "sig", "alg": "RS256",
			"n": b64url(key.N.Bytes()), "e": b64url(big.NewInt(int64(key.E)).Bytes()),
		}}})
	}))
	t.Cleanup(srv.Close)
	return srv, &fetches
}

// guarded serves orders.PlaceOrder with the guard options given (none: unguarded); the
// handler's CallerFrom goes to the returned channel.
func guarded(t *testing.T, opts []Option, guard ...HandlerOption) (*fakehub.Stream, <-chan *Caller) {
	t.Helper()
	callers := make(chan *Caller, 16)
	hub := fakehub.Start(t)
	_, s := serving(t, hub, func(app *App) {
		is(t, CommandHandler(app, func(ctx context.Context, _ PlaceOrder) (Empty, error) {
			if c, ok := CallerFrom(ctx); ok {
				callers <- &c
			} else {
				callers <- nil
			}
			return Empty{}, nil
		}, guard...), nil)
	}, opts...)
	return s, callers
}

// placeOrder forwards orders.PlaceOrder with authorization (none when "") and payload, and
// returns the error code of its Reply (0 when it was answered) and the error's message.
func placeOrder(t *testing.T, s *fakehub.Stream, authorization, payload string) (hubpb.ErrorCode, string) {
	t.Helper()
	var headers map[string]string
	if authorization != "" {
		headers = map[string]string{"authorization": authorization}
	}
	s.Send(t, fakehub.Forward(&hubpb.Request{Id: "r-1", Kind: hubpb.RequestKind_COMMAND, Type: "orders.PlaceOrder",
		Payload: []byte(payload), Headers: headers}))
	r := nextReply(t, s)
	return r.GetError().GetCode(), r.GetError().GetMessage()
}

func TestTheCallerIsCheckedBeforeDecoding(t *testing.T) {
	key, _ := testKeys(t)
	srv, _ := testJWKS(t)
	s, _ := guarded(t, []Option{JWKS(srv.URL, testIssuer)}, RequireAuthenticated())
	code, msg := placeOrder(t, s, "", "not json")
	is(t, code, hubpb.ErrorCode_UNAUTHENTICATED) // not INVALID_REQUEST: an anonymous caller learns nothing of the payload
	is(t, msg, "handler requires authentication")
	code, _ = placeOrder(t, s, "Bearer "+mint(t, key, "k1", userClaims("u-1", time.Minute, nil)), "not json")
	is(t, code, hubpb.ErrorCode_INVALID_REQUEST) // an authenticated caller gets the decode error
}

func TestCallerValidation(t *testing.T) {
	key, foreign := testKeys(t)
	srv, _ := testJWKS(t)
	opts := []Option{JWKS(srv.URL, testIssuer)}
	s, callers := guarded(t, opts, RequireCaller(func(c Caller) bool { return c.Subject != "conformance-refused" }))
	bearer := func(tok string) string { return "Bearer " + tok }
	roles := map[string]any{"roles": []any{"orders-user"}}
	for _, c := range []struct {
		what, auth string
		want       hubpb.ErrorCode
		msg        string
	}{
		{"no token", "", hubpb.ErrorCode_UNAUTHENTICATED, "handler requires authentication"},
		{"not a JWT", "Bearer abc", hubpb.ErrorCode_UNAUTHENTICATED, "unreadable token"},
		{"not a bearer token", "Basic dXNlcjpwYXNz", hubpb.ErrorCode_UNAUTHENTICATED, "malformed authorization header"},
		{"leading whitespace", "  " + bearer(mint(t, key, "k1", userClaims("u-1", time.Minute, nil))), hubpb.ErrorCode_UNAUTHENTICATED, "malformed authorization header"},
		{"expired", bearer(mint(t, key, "k1", userClaims("u-1", -10*time.Minute, nil))), hubpb.ErrorCode_UNAUTHENTICATED, "invalid token"},
		{"unknown kid", bearer(mint(t, foreign, "k9", userClaims("u-1", time.Minute, nil))), hubpb.ErrorCode_UNAUTHENTICATED, "unknown signing key"},
		{"foreign key under the published kid", bearer(mint(t, foreign, "k1", userClaims("u-1", time.Minute, nil))), hubpb.ErrorCode_UNAUTHENTICATED, "invalid token"},
		{"another issuer", bearer(mint(t, key, "k1", userClaims("u-1", time.Minute, map[string]any{"iss": "https://other.test"}))), hubpb.ErrorCode_UNAUTHENTICATED, "invalid token"},
		{"a refused caller", bearer(mint(t, key, "k1", userClaims("conformance-refused", time.Minute, nil))), hubpb.ErrorCode_PERMISSION_DENIED, "access denied"},
	} {
		code, msg := placeOrder(t, s, c.auth, `{}`)
		if code != c.want || msg != c.msg {
			t.Fatalf("%s: got %v %q, want %v %q", c.what, code, msg, c.want, c.msg)
		}
	}
	code, _ := placeOrder(t, s, bearer(mint(t, key, "k1", userClaims("u-1", time.Minute, roles))), `{}`)
	is(t, code, hubpb.ErrorCode(0))
	got := receive(t, callers)
	is(t, got != nil, true)
	is(t, got.Subject, "u-1")
	is(t, slices.Equal(got.Roles, []string{"orders-user"}), true)
	is(t, got.HasRole("orders-user"), true)
	is(t, got.HasRole("admin"), false)

	// RequireRole, and every guard of a handler must pass.
	s2, _ := guarded(t, opts, RequireRole("orders-user"), RequireCaller(func(c Caller) bool { return c.Subject == "u-1" }))
	code, _ = placeOrder(t, s2, bearer(mint(t, key, "k1", userClaims("u-1", time.Minute, roles))), `{}`)
	is(t, code, hubpb.ErrorCode(0))
	code, _ = placeOrder(t, s2, bearer(mint(t, key, "k1", userClaims("u-1", time.Minute, nil))), `{}`)
	is(t, code, hubpb.ErrorCode_PERMISSION_DENIED)
	code, _ = placeOrder(t, s2, bearer(mint(t, key, "k1", userClaims("u-2", time.Minute, roles))), `{}`)
	is(t, code, hubpb.ErrorCode_PERMISSION_DENIED)
}

func TestRolesClaim(t *testing.T) {
	claims := map[string]any{
		"roles":        []any{"a", 7, "b"},
		"realm_access": map[string]any{"roles": []any{"orders-user"}},
		"scope":        "read  write",
		"groups":       "not a list",
	}
	for _, c := range []struct {
		claim string
		want  []string
	}{
		{"", []string{"a", "b"}}, // the default, roles; what is not a string is skipped
		{"roles", []string{"a", "b"}},
		{"realm_access.roles", []string{"orders-user"}},
		{"scope", []string{"read", "write"}}, // space separated
		{"SCOPE", []string{"read", "write"}},
		{"groups", nil},
		{"missing.path", nil},
	} {
		if got := parseRolesClaim(c.claim).of(claims); !slices.Equal(got, c.want) {
			t.Fatalf("%q: got %v, want %v", c.claim, got, c.want)
		}
	}
	// Through an app: RolesClaim names where the roles are.
	key, _ := testKeys(t)
	srv, _ := testJWKS(t)
	s, callers := guarded(t, []Option{JWKS(srv.URL, testIssuer), RolesClaim("realm_access.roles")}, RequireRole("orders-user"))
	tok := mint(t, key, "k1", userClaims("u-1", time.Minute, map[string]any{"realm_access": map[string]any{"roles": []any{"orders-user"}}}))
	code, _ := placeOrder(t, s, "Bearer "+tok, `{}`)
	is(t, code, hubpb.ErrorCode(0))
	is(t, receive(t, callers).Roles[0], "orders-user")
	s2, callers2 := guarded(t, []Option{JWKS(srv.URL, testIssuer), RolesClaim("scope")}, RequireRole("write"))
	tok = mint(t, key, "k1", userClaims("u-1", time.Minute, map[string]any{"scope": "read write"}))
	code, _ = placeOrder(t, s2, "Bearer "+tok, `{}`)
	is(t, code, hubpb.ErrorCode(0))
	is(t, slices.Equal(receive(t, callers2).Roles, []string{"read", "write"}), true)
}

func TestAnUnreachableJWKSIsUnauthenticated(t *testing.T) {
	key, _ := testKeys(t)
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	s, _ := guarded(t, []Option{JWKS(gone.URL, testIssuer)}, RequireAuthenticated())
	code, msg := placeOrder(t, s, "Bearer "+mint(t, key, "k1", userClaims("u-1", time.Minute, nil)), `{}`)
	is(t, code, hubpb.ErrorCode_UNAUTHENTICATED) // never an internal error
	is(t, msg, "signing keys unavailable")
	code, _ = placeOrder(t, s, "", `{}`) // and the stream is still served
	is(t, code, hubpb.ErrorCode_UNAUTHENTICATED)
}

func TestAnUnknownKidRefreshesTheJWKSAtMostOncePerMinute(t *testing.T) {
	key, foreign := testKeys(t)
	srv, fetches := testJWKS(t)
	s, _ := guarded(t, []Option{JWKS(srv.URL, testIssuer)}, RequireAuthenticated())
	for range 3 {
		code, msg := placeOrder(t, s, "Bearer "+mint(t, foreign, "k-rotated", userClaims("u-1", time.Minute, nil)), `{}`)
		is(t, code, hubpb.ErrorCode_UNAUTHENTICATED)
		is(t, msg, "unknown signing key")
	}
	is(t, fetches.Load(), int32(2)) // the first load, and one refresh for the unknown kid within the minute
	code, _ := placeOrder(t, s, "Bearer "+mint(t, key, "k1", userClaims("u-1", time.Minute, nil)), `{}`)
	is(t, code, hubpb.ErrorCode(0))
	is(t, fetches.Load(), int32(2)) // a known kid is served from the cache
}

func TestWithoutJWKSTheCallerIsAnonymous(t *testing.T) { // SG-6
	rec := &logRecorder{}
	s, callers := guarded(t, []Option{Logger(slog.New(rec))})
	for range 2 {
		code, _ := placeOrder(t, s, "Bearer "+readableToken(t, map[string]any{"sub": "u-1", "roles": []any{"orders-user"}}), `{}`)
		is(t, code, hubpb.ErrorCode(0)) // served, for nobody: its claims are no identity
		is(t, receive(t, callers) == nil, true)
	}
	is(t, rec.count(slog.LevelWarn, warnUnverified), 1) // once
	// What can be judged without the keys is still refused.
	unsigned := jsonSegment(t, map[string]any{"alg": "none"}) + "." + jsonSegment(t, map[string]any{"sub": "u-1"}) + "."
	for auth, want := range map[string]string{
		"Bearer " + unsigned: "unsigned token",
		"Bearer a.b.c.d.e":   "unsupported token",
		"Bearer abc":         "unreadable token",
		"Basic dXNlcjpwYXNz": "malformed authorization header",
		"Bearer !!.e30.c":    "unreadable token",
	} {
		code, msg := placeOrder(t, s, auth, `{}`)
		is(t, code, hubpb.ErrorCode_UNAUTHENTICATED)
		is(t, msg, want)
	}
}

func TestAGuardNeedsAJWKS(t *testing.T) {
	guards := map[string]HandlerOption{
		"RequireAuthenticated": RequireAuthenticated(),
		"RequireRole":          RequireRole("orders-user"),
		"RequireCaller":        RequireCaller(func(Caller) bool { return true }),
	}
	for name, guard := range guards {
		app := newApp(t, HubAddress("127.0.0.1:7000"))
		is(t, QueryHandler(app, get), nil) // no guard: fine without a JWKS
		err := CommandHandler(app, place, guard)
		if err == nil || !strings.Contains(err.Error(), "JWKS") || !strings.Contains(err.Error(), "orders.PlaceOrder") {
			t.Fatalf("%s: got %v, want an error naming the type and the JWKS", name, err)
		}
		_, err = SubscriptionQueryHandler[WatchOrders, OrderView, OrderUpdate](app, watchOrders, guard)
		is(t, err != nil, true)
		is(t, StreamingQueryHandler(app, listOrders, guard) != nil, true)
		startErr := app.Start(context.Background())
		if startErr == nil || !strings.Contains(startErr.Error(), "JWKS") {
			t.Fatalf("%s: Start returned %v, want the guard's error", name, startErr)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		is(t, app.Run(ctx) != nil, true) // Run fails the same way
		cancel()
		// With a JWKS, the same registrations start.
		withKeys := newApp(t, HubAddress("127.0.0.1:7000"), JWKS("https://issuer.test/jwks", testIssuer))
		is(t, CommandHandler(withKeys, place, guard), nil)
		is(t, withKeys.Start(context.Background()), nil)
	}
}

func TestABadTokenIsRefusedEvenWithoutAGuard(t *testing.T) { // SG-18
	s, callers := guarded(t, nil)
	code, msg := placeOrder(t, s, "Bearer abc", `{}`)
	is(t, code, hubpb.ErrorCode_UNAUTHENTICATED)
	is(t, msg, "unreadable token")
	code, _ = placeOrder(t, s, "", `{}`) // no token: an anonymous caller, served
	is(t, code, hubpb.ErrorCode(0))
	is(t, receive(t, callers) == nil, true)
	_, ok := CallerFrom(context.Background())
	is(t, ok, false)
	// Before the lookup too: a bad token for a type nobody serves.
	s.Send(t, fakehub.Forward(&hubpb.Request{Id: "r-2", Kind: hubpb.RequestKind_COMMAND, Type: "orders.Unknown",
		Payload: []byte(`{}`), Headers: map[string]string{"authorization": "Bearer abc"}}))
	is(t, nextReply(t, s).GetError().GetCode(), hubpb.ErrorCode_UNAUTHENTICATED)
}

func TestIdentitySettings(t *testing.T) {
	_, err := New(ServiceName("orders-service"), HubAddress("127.0.0.1:7000"), JWKS("", testIssuer))
	is(t, err != nil, true)
	_, err = New(ServiceName("orders-service"), HubAddress("127.0.0.1:7000"), JWKS("https://issuer.test/jwks", ""))
	is(t, err != nil, true)
	app := newApp(t, HubAddress("127.0.0.1:7000"))
	is(t, app.cfg.forwardJWT, true) // the default
	is(t, app.identity.verifier == nil, true)
	app = newApp(t, HubAddress("127.0.0.1:7000"), JWKS("https://issuer.test/jwks", testIssuer), RolesClaim("scope"), ForwardJWT(false))
	is(t, app.cfg.forwardJWT, false)
	is(t, app.identity.verifier != nil, true)
	is(t, app.identity.roles.scope, true)
	// A guard needs a function.
	app = newApp(t, HubAddress("127.0.0.1:7000"))
	is(t, CommandHandler(app, func(context.Context, PlaceOrder) (Empty, error) { return Empty{}, nil }, RequireCaller(nil)) != nil, true)
}

// An anonymous caller is refused before the payload is decoded; a caller a guard refuses after
// it (its guard may look at the message): a payload that does not
// decode is INVALID_REQUEST for an authenticated caller, whoever it is.
func TestTheGuardsRunAfterTheDecoding(t *testing.T) {
	key, _ := testKeys(t)
	srv, _ := testJWKS(t)
	s, _ := guarded(t, []Option{JWKS(srv.URL, testIssuer)}, RequireRole("orders-admin"))
	bearer := "Bearer " + mint(t, key, "k1", userClaims("u-1", time.Minute, nil)) // without the role
	code, _ := placeOrder(t, s, bearer, "not json")
	is(t, code, hubpb.ErrorCode_INVALID_REQUEST)
	code, msg := placeOrder(t, s, bearer, `{}`)
	is(t, code, hubpb.ErrorCode_PERMISSION_DENIED)
	is(t, msg, "access denied")
	code, _ = placeOrder(t, s, "", "not json")
	is(t, code, hubpb.ErrorCode_UNAUTHENTICATED)

	// A subscription: the same order.
	updates, _, ws := watching(t, fakehub.Start(t), []HandlerOption{RequireRole("orders-admin")}, JWKS(srv.URL, testIssuer))
	_ = updates
	ws.Send(t, fakehub.Forward(&hubpb.Request{Id: "w#1", Kind: hubpb.RequestKind_QUERY, Type: "orders.WatchOrders",
		Mode: hubpb.RequestMode_SUBSCRIPTION, Payload: []byte(`{"topic":7}`), Headers: map[string]string{"authorization": bearer}}))
	is(t, nextEnd(t, ws).GetError().GetCode(), hubpb.ErrorCode_INVALID_REQUEST)
	ws.Send(t, subscriptionRequest("w#2", "t", map[string]string{"authorization": bearer}))
	is(t, nextEnd(t, ws).GetError().GetCode(), hubpb.ErrorCode_PERMISSION_DENIED)
}

// The scheme of the authorization header is read in any letter case.
func TestTheBearerSchemeInAnyCase(t *testing.T) {
	key, _ := testKeys(t)
	srv, _ := testJWKS(t)
	s, callers := guarded(t, []Option{JWKS(srv.URL, testIssuer)}, RequireAuthenticated())
	tok := mint(t, key, "k1", userClaims("u-1", time.Minute, nil))
	for _, scheme := range []string{"Bearer ", "bearer ", "BEARER ", "bEaReR "} {
		code, msg := placeOrder(t, s, scheme+tok, `{}`)
		if code != 0 {
			t.Fatalf("%q: %v %s", scheme, code, msg)
		}
		is(t, receive(t, callers).Subject, "u-1")
	}
	code, _ := placeOrder(t, s, "Bearer"+tok, `{}`) // no space: not a bearer token
	is(t, code, hubpb.ErrorCode_UNAUTHENTICATED)
}

// G-35: a guard may read the decoded message; a refusal is PERMISSION_DENIED and the handler does
// not run.
func TestAMessageGuardReadsTheDecodedMessage(t *testing.T) {
	key, _ := testKeys(t)
	srv, _ := testJWKS(t)
	seen := make(chan string, 4)
	s, callers := guarded(t, []Option{JWKS(srv.URL, testIssuer)}, RequireMessage(func(c Caller, m PlaceOrder) bool {
		seen <- c.Subject + ":" + m.OrderID
		return m.OrderID == "o-"+c.Subject
	}))
	bearer := "Bearer " + mint(t, key, "k1", userClaims("u-1", time.Minute, nil))
	code, msg := placeOrder(t, s, bearer, `{"orderId":"o-2"}`)
	is(t, code, hubpb.ErrorCode_PERMISSION_DENIED)
	is(t, msg, "access denied")
	select {
	case c := <-callers:
		t.Fatalf("the handler ran for a refused caller: %+v", c)
	case <-time.After(50 * ms):
	}
	code, _ = placeOrder(t, s, bearer, `{"orderId":"o-u-1"}`)
	is(t, code, hubpb.ErrorCode(0))
	is(t, receive(t, callers).Subject, "u-1")
	is(t, receive(t, seen)+","+receive(t, seen), "u-1:o-2,u-1:o-u-1")
	code, _ = placeOrder(t, s, "", `{"orderId":"o-u-1"}`) // anonymous: refused before the decoding
	is(t, code, hubpb.ErrorCode_UNAUTHENTICATED)

	// The guard is written for the handler's message type; another type, or none, is an error.
	app := newApp(t, HubAddress("127.0.0.1:7000"), JWKS(srv.URL, testIssuer))
	err := CommandHandler(app, func(context.Context, PlaceOrder) (Empty, error) { return Empty{}, nil },
		RequireMessage(func(Caller, GetOrder) bool { return true }))
	if err == nil || !strings.Contains(err.Error(), "GetOrder") {
		t.Fatalf("a guard of another message type: %v", err)
	}
	is(t, CommandHandler(app, func(context.Context, PlaceOrder) (Empty, error) { return Empty{}, nil },
		RequireMessage[PlaceOrder](nil)) != nil, true)
	// Like every guard, it needs a JWKS.
	without := newApp(t, HubAddress("127.0.0.1:7000"))
	is(t, CommandHandler(without, func(context.Context, PlaceOrder) (Empty, error) { return Empty{}, nil },
		RequireMessage(func(Caller, PlaceOrder) bool { return true })) != nil, true)
}

// G-35 on every other path: a streaming query, a subscription's admission, an idempotent command
// and an in-process Send. Each refusal is PERMISSION_DENIED, and the handler does not run.
func TestAMessageGuardRefusesOnEveryPath(t *testing.T) {
	key, _ := testKeys(t)
	srv, _ := testJWKS(t)
	bearer := "Bearer " + mint(t, key, "k1", userClaims("u-1", time.Minute, nil))
	auth := map[string]string{"authorization": bearer}

	t.Run("streaming", func(t *testing.T) {
		ran := make(chan struct{}, 1)
		_, s := serving(t, fakehub.Start(t), func(app *App) {
			is(t, StreamingQueryHandler(app, func(ctx context.Context, q ListOrders, w *StreamWriter[OrderLine]) error {
				ran <- struct{}{}
				return listOrders(ctx, q, w)
			}, RequireMessage(func(_ Caller, q ListOrders) bool { return q.Count < 5 })), nil)
		}, JWKS(srv.URL, testIssuer))
		s.Send(t, fakehub.Forward(&hubpb.Request{Id: "s-1", Kind: hubpb.RequestKind_QUERY, Type: "orders.ListOrders",
			Mode: hubpb.RequestMode_STREAMING, InitialCredit: 8, Payload: []byte(`{"count":7}`), Headers: auth}))
		end := nextEnd(t, s)
		is(t, end.GetError().GetCode(), hubpb.ErrorCode_PERMISSION_DENIED)
		is(t, len(ran), 0)
	})

	t.Run("subscription", func(t *testing.T) {
		updates, app, s := watching(t, fakehub.Start(t),
			[]HandlerOption{RequireMessage(func(_ Caller, q WatchOrders) bool { return q.Topic != "secret" })},
			JWKS(srv.URL, testIssuer))
		s.Send(t, subscriptionRequest("w#1", "secret", auth))
		is(t, nextEnd(t, s).GetError().GetCode(), hubpb.ErrorCode_PERMISSION_DENIED)
		is(t, app.SubscriptionsServed(), 0)
		is(t, updates.Emit(topic("secret"), OrderUpdate{Value: 1}), 0)
	})

	t.Run("idempotent command", func(t *testing.T) {
		store := NewMemoryMessageStore()
		var bodies atomic.Int64
		_, s := serving(t, fakehub.Start(t), func(app *App) {
			is(t, IdempotentCommandHandler(app, func(_ context.Context, c ExternalCharge) (ExternalReceipt, error) {
				bodies.Add(1)
				return ExternalReceipt{ID: c.ID}, nil
			}, RequireMessage(func(_ Caller, c ExternalCharge) bool { return c.Amount < 100 })), nil)
		}, JWKS(srv.URL, testIssuer), WithStore(store), OutboxEnabled(false))
		s.Send(t, fakehub.Forward(&hubpb.Request{Id: "c-1", Kind: hubpb.RequestKind_COMMAND, Type: "orders.Charge",
			Payload: []byte(`{"id":"c-1","amount":500}`),
			Headers: map[string]string{"authorization": bearer, "idempotency-key": "job-1"}}))
		is(t, nextReply(t, s).GetError().GetCode(), hubpb.ErrorCode_PERMISSION_DENIED)
		is(t, bodies.Load(), int64(0))
		record, err := store.ExternalCalls().Find(context.Background(), "job-1")
		is(t, err, nil)
		is(t, record == nil, true) // refused before the call was recorded
	})

	t.Run("in-process send", func(t *testing.T) {
		inner := make(chan struct{}, 1)
		sent := make(chan error, 1)
		_, s := serving(t, fakehub.Start(t), func(app *App) {
			is(t, CommandHandler(app, func(ctx context.Context, p PlaceOrder) (Empty, error) {
				_, err := Send[Empty](ctx, app.Commands(), ShipOrder{OrderID: p.OrderID})
				sent <- err
				return Empty{}, nil
			}), nil)
			is(t, CommandHandler(app, func(context.Context, ShipOrder) (Empty, error) {
				inner <- struct{}{}
				return Empty{}, nil
			}, RequireMessage(func(_ Caller, o ShipOrder) bool { return o.OrderID != "o-blocked" })), nil)
		}, JWKS(srv.URL, testIssuer))
		s.Send(t, fakehub.Forward(&hubpb.Request{Id: "r-1", Kind: hubpb.RequestKind_COMMAND, Type: "orders.PlaceOrder",
			Payload: []byte(`{"orderId":"o-blocked"}`), Headers: auth}))
		var e *Error
		err := receive(t, sent)
		if !errors.As(err, &e) || e.Code != CodePermissionDenied {
			t.Fatalf("the in-process send: %v", err)
		}
		is(t, len(inner), 0)
		nextReply(t, s)
	})
}
