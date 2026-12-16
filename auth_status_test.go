package snodra

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/snodra/snodra-messaging-go/internal/fakehub"
)

// fingerprintOf is the first 8 hex characters of the SHA-256 of the leaf in l, as the hub shows it.
func fingerprintOf(t *testing.T, l leaf) (string, time.Time) {
	t.Helper()
	block, _ := pem.Decode(l.certPEM)
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(cert.Raw)
	return hex.EncodeToString(sum[:4]), cert.NotAfter
}

// noSecretIn fails the test when any printing of status shows one of secrets.
func noSecretIn(t *testing.T, status AuthStatus, secrets ...string) {
	t.Helper()
	for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
		printed := fmt.Sprintf(verb, status)
		for _, secret := range secrets {
			if strings.Contains(printed, secret) {
				t.Fatalf("%s of the status shows %q: %s", verb, secret, printed)
			}
		}
	}
}

func TestAuthStatusReportsTheKindAndTheTokenExpiry(t *testing.T) {
	is(t, newApp(t, HubAddress("127.0.0.1:7000")).AuthStatus(), AuthStatus{Kind: "none"})

	static := newApp(t, HubAddress("127.0.0.1:7000"), Token(testToken)).AuthStatus()
	is(t, static, AuthStatus{Kind: "token"})
	noSecretIn(t, static, testToken)
	file := t.TempDir() + "/token"
	writeFile(t, file, testToken)
	is(t, newApp(t, HubAddress("127.0.0.1:7000"), TokenFile(file)).AuthStatus(), AuthStatus{Kind: "token"})

	// A JWT: the expiry of the token the streams present, once it was fetched.
	e := newTokenEndpoint(t, 3600)
	hub := fakehub.Start(t)
	app := newApp(t, HubAddress(hub.Addr()), JWT(e.source()))
	before := app.AuthStatus()
	is(t, before.Kind, "jwt")
	is(t, before.TokenExpiresAt.IsZero(), true)
	is(t, before.TokenFetches, uint64(0))
	is(t, app.Start(context.Background()), nil)
	hub.Next(t).RecvRegister(t)
	status := app.AuthStatus()
	is(t, status.Kind, "jwt")
	within(t, time.Until(status.TokenExpiresAt), 3590*s, 3600*s)
	is(t, status.TokenFetches, uint64(1))
	is(t, status.LastTokenError, "")
	noSecretIn(t, status, "jwt-1", endpointSecret)

	// A client certificate: its fingerprint and its end, from the files read at New.
	ca := newTestCA(t, "operator CA")
	notAfter := time.Now().Add(5 * time.Hour).Truncate(time.Second)
	pair := ca.client(t, "orders-service", notAfter)
	certFile, keyFile := pairFiles(t, t.TempDir(), pair)
	cert := newApp(t, HubAddress("127.0.0.1:7000"), TLS(TLSConfig{CAFile: ca.caFile(t)}), ClientCertificate(certFile, keyFile)).AuthStatus()
	fp, end := fingerprintOf(t, pair)
	is(t, cert.Kind, "certificate")
	is(t, cert.CertificateFingerprint, fp)
	is(t, cert.CertificateNotAfter.Equal(end), true)
	is(t, cert.CertificateRotations, uint64(0))
	noSecretIn(t, cert, string(pair.keyPEM))
}

func TestAuthStatusCountsFetchesRefreshesAndRotations(t *testing.T) {
	// Every renewal is a fetch, and one credentials refresh on each registered stream.
	e := newTokenEndpoint(t, 2)
	hub := fakehub.Start(t)
	app := startApp(t, HubAddress(hub.Addr()), JWT(e.source()))
	s := hub.Next(t)
	s.RecvRegister(t)
	s.Ack(t, ackEvery("hub-1", 200*ms))
	for refreshed := false; !refreshed; {
		refreshed = s.Recv(t).GetCredentials() != nil
	}
	status := app.AuthStatus()
	if status.TokenFetches < 2 || status.CredentialsRefreshesSent < 1 {
		t.Fatalf("after a renewal: %+v", status)
	}
	if status.CredentialsRefreshesSent > status.TokenFetches {
		t.Fatalf("more refreshes than fetches: %+v", status)
	}

	// A failed fetch is the last token error, without the secret; a fetch that works clears it.
	failing := newTokenEndpoint(t, 3600)
	failing.status.Store(http.StatusInternalServerError)
	other := fakehub.Start(t)
	refused := startApp(t, HubAddress(other.Addr()), JWT(failing.source()), ReconnectBackoff(50*ms, 2*time.Second))
	other.NoStreamWithin(t, 200*ms)
	failed := refused.AuthStatus()
	if !strings.Contains(failed.LastTokenError, "HTTP 500") || failed.TokenFetches < 2 {
		t.Fatalf("after failed fetches: %+v", failed)
	}
	noSecretIn(t, failed, endpointSecret)
	failing.status.Store(http.StatusOK)
	other.Next(t).RecvRegister(t)
	is(t, refused.AuthStatus().LastTokenError, "")

	// A renewed client certificate presented to the hub is one rotation.
	ca := newTestCA(t, "operator CA")
	tlsHub := fakehub.Start(t, fakehub.WithTLS(ca.server(t, "hub.test"), ca.pool()))
	dir := t.TempDir()
	first := ca.client(t, "orders-service", time.Now().Add(time.Hour))
	certFile, keyFile := pairFiles(t, dir, first)
	tm := scaled()
	tm.certCheckInterval, tm.rollDelayMax = 50*ms, 0
	rolled := newApp(t, HubAddress(tlsHub.Addr()), TLS(TLSConfig{CAFile: ca.caFile(t), ServerName: "hub.test"}),
		ClientCertificate(certFile, keyFile), withTimings(tm))
	is(t, rolled.Start(context.Background()), nil)
	ts := tlsHub.Next(t)
	ts.RecvRegister(t)
	ts.Ack(t, fakehub.Ack("hub-1"))
	is(t, rolled.Ready(ctxWithin(t, time.Second)), nil)
	firstFP, _ := fingerprintOf(t, first)
	is(t, rolled.AuthStatus().CertificateFingerprint, firstFP)
	renewed := ca.client(t, "orders-service", time.Now().Add(2*time.Hour))
	pairFiles(t, dir, renewed)
	ts.RecvRegister(t) // out of the routing first
	ts.HalfClosed(t, time.Second)
	ts.Close(codes.OK, "")
	ts2 := tlsHub.Next(t)
	ts2.RecvRegister(t)
	ts2.Ack(t, fakehub.Ack("hub-1"))
	renewedFP, renewedEnd := fingerprintOf(t, renewed)
	deadline := time.Now().Add(2 * time.Second)
	for rolled.AuthStatus().CertificateRotations == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * ms)
	}
	got := rolled.AuthStatus()
	is(t, got.CertificateRotations, uint64(1))
	is(t, got.CertificateFingerprint, renewedFP)
	is(t, got.CertificateNotAfter.Equal(renewedEnd), true)
}
