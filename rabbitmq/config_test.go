package rabbitmq

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	snodra "github.com/snodra/snodra-messaging-go"
)

func TestConfigDefaultsAndValidation(t *testing.T) {
	store, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	if store.config.Hosts[0] != "rabbitmq" || store.config.Port != DefaultPort {
		t.Fatalf("the defaults: %+v", store.config)
	}
	if store.config.Username != "guest" || store.config.Password != "guest" || store.config.VirtualHost != "/" {
		t.Fatalf("the defaults: %+v", store.config)
	}
	if snodra.Supports(store, snodra.CapabilityReplay) {
		t.Fatal("no management API, no replay")
	}

	withManagement, err := New(Config{ManagementURL: "http://rabbitmq:15672"})
	if err != nil {
		t.Fatal(err)
	}
	if !snodra.Supports(withManagement, snodra.CapabilityReplay) {
		t.Fatal("a management API declares replay")
	}
	for _, capability := range []snodra.Capability{snodra.CapabilityLag, snodra.CapabilityNativeDeadLetter} {
		if !snodra.Supports(withManagement, capability) {
			t.Fatalf("%s is declared", capability)
		}
	}
	if snodra.Supports(withManagement, snodra.CapabilityBrowse) {
		t.Fatal("no event browser, no browse")
	}

	for _, invalid := range []Config{
		{Hosts: []string{" "}},
		{Hosts: []string{"a:b:c"}},
		{Port: 70000},
		{ManagementURL: "ftp://rabbitmq"},
		{ManagementURL: "http://user:pass@rabbitmq"},
		{ConfirmTimeout: -1},
		{RequestTimeout: -1},
		{OffsetStoreInterval: -1},
	} {
		if _, err := New(invalid); !errors.Is(err, snodra.ErrInvalid) {
			t.Fatalf("New(%+v): %v, want ErrInvalid", invalid, err)
		}
	}
}

func TestFromEnv(t *testing.T) {
	t.Setenv("SNODRA_RABBITMQ_HOSTS", "a, b:5553")
	t.Setenv("SNODRA_RABBITMQ_PORT", "5554")
	t.Setenv("SNODRA_RABBITMQ_VIRTUAL_HOST", "/orders")
	t.Setenv("SNODRA_RABBITMQ_USERNAME", "svc")
	t.Setenv("SNODRA_RABBITMQ_PASSWORD", "secret")
	t.Setenv("SNODRA_RABBITMQ_MANAGEMENT_URL", "http://rabbitmq:15672")
	config := FromEnv()
	if got := config.Hosts; len(got) != 2 || got[0] != "a" || got[1] != "b:5553" {
		t.Fatalf("the hosts: %v", got)
	}
	if config.Port != 5554 || config.VirtualHost != "/orders" || config.Username != "svc" || config.Password != "secret" {
		t.Fatalf("the environment: %+v", config)
	}
	if config.ManagementURL != "http://rabbitmq:15672" {
		t.Fatalf("the management URL: %q", config.ManagementURL)
	}
}

// writeFile writes content to a new file in a temporary directory and returns its path.
func writeFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// caPEM is a self-signed CA certificate, PEM.
func caPEM(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

// wantInvalid asserts that New(config) fails with ErrInvalid naming every one of names.
func wantInvalid(t *testing.T, config Config, names ...string) {
	t.Helper()
	_, err := New(config)
	if !errors.Is(err, snodra.ErrInvalid) {
		t.Fatalf("New: got %v, want ErrInvalid", err)
	}
	for _, name := range names {
		if !strings.Contains(err.Error(), name) {
			t.Fatalf("New: got %v, want it to name %s", err, name)
		}
	}
}

func TestAPasswordFileWinsOverThePassword(t *testing.T) {
	file := writeFile(t, "password", "  s3cret\n")
	store, err := New(Config{Password: "ignored", PasswordFile: file})
	if err != nil {
		t.Fatal(err)
	}
	if store.config.Password != "s3cret" {
		t.Fatalf("the password: got %q, want the file's", store.config.Password)
	}
	// The management API's login defaults to the stream user's, the file's password included.
	if store.config.ManagementPassword != "s3cret" {
		t.Fatalf("the management password: got %q, want the stream user's", store.config.ManagementPassword)
	}

	management := writeFile(t, "management", "m4nage\n")
	store, err = New(Config{ManagementURL: "http://rabbitmq:15672", ManagementPassword: "ignored", ManagementPasswordFile: management})
	if err != nil {
		t.Fatal(err)
	}
	if store.config.ManagementPassword != "m4nage" {
		t.Fatalf("the management password: got %q, want the file's", store.config.ManagementPassword)
	}

	// An empty or missing file fails, naming the setting and the file, never a password.
	empty := writeFile(t, "empty", " \n")
	wantInvalid(t, Config{PasswordFile: empty}, "SNODRA_RABBITMQ_PASSWORD_FILE", empty)
	wantInvalid(t, Config{PasswordFile: empty + ".missing"}, "SNODRA_RABBITMQ_PASSWORD_FILE")
	wantInvalid(t, Config{ManagementURL: "http://rabbitmq:15672", ManagementPasswordFile: empty},
		"SNODRA_RABBITMQ_MANAGEMENT_PASSWORD_FILE")

	// From the environment.
	t.Setenv("SNODRA_RABBITMQ_PASSWORD", "ignored")
	t.Setenv("SNODRA_RABBITMQ_PASSWORD_FILE", file)
	t.Setenv("SNODRA_RABBITMQ_MANAGEMENT_URL", "http://rabbitmq:15672")
	t.Setenv("SNODRA_RABBITMQ_MANAGEMENT_USERNAME", "admin")
	t.Setenv("SNODRA_RABBITMQ_MANAGEMENT_PASSWORD", "ignored")
	t.Setenv("SNODRA_RABBITMQ_MANAGEMENT_PASSWORD_FILE", management)
	store, err = New(FromEnv())
	if err != nil {
		t.Fatal(err)
	}
	if store.config.Password != "s3cret" || store.config.ManagementUsername != "admin" || store.config.ManagementPassword != "m4nage" {
		t.Fatalf("the credentials from the environment: %q %q %q",
			store.config.Password, store.config.ManagementUsername, store.config.ManagementPassword)
	}
	if strings.Contains(fmt.Sprintf("%v %+v", store.config, store.config), "s3cret") {
		t.Fatal("a printed Config shows the password")
	}
}

func TestTLSWithoutACAFileIsRefused(t *testing.T) {
	wantInvalid(t, Config{TLS: &tls.Config{MinVersion: tls.VersionTLS12}}, "TLSCAFile", "SNODRA_RABBITMQ_TLS_CA_FILE")

	ca := writeFile(t, "ca.pem", caPEM(t))
	store, err := New(Config{TLS: &tls.Config{MinVersion: tls.VersionTLS12}, TLSCAFile: ca})
	if err != nil {
		t.Fatal(err)
	}
	if store.config.TLS.RootCAs == nil || store.config.Port != DefaultTLSPort {
		t.Fatalf("the nodes are verified against the CA file, on the TLS port: %+v", store.config)
	}
	// Roots the service sets itself are a CA too.
	if _, err := New(Config{TLS: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: x509.NewCertPool()}}); err != nil {
		t.Fatal(err)
	}
	// A CA file that holds no certificate, and a CA file without TLS, are refused.
	notPEM := writeFile(t, "not.pem", "no certificate here")
	wantInvalid(t, Config{TLS: &tls.Config{MinVersion: tls.VersionTLS12}, TLSCAFile: notPEM}, "SNODRA_RABBITMQ_TLS_CA_FILE")
	wantInvalid(t, Config{TLSCAFile: ca}, "SNODRA_RABBITMQ_TLS")

	// From the environment.
	t.Setenv("SNODRA_RABBITMQ_TLS", "true")
	wantInvalid(t, FromEnv(), "SNODRA_RABBITMQ_TLS_CA_FILE")
	t.Setenv("SNODRA_RABBITMQ_TLS_CA_FILE", ca)
	store, err = New(FromEnv())
	if err != nil {
		t.Fatal(err)
	}
	if store.config.TLS == nil || store.config.TLS.RootCAs == nil || store.config.TLS.MinVersion != tls.VersionTLS12 {
		t.Fatalf("TLS from the environment: %+v", store.config.TLS)
	}
}

func TestTheLoadBalancerAndManagementVariablesAreRead(t *testing.T) {
	ca := writeFile(t, "ca.pem", caPEM(t))
	t.Setenv("SNODRA_RABBITMQ_LOAD_BALANCER", "true")
	t.Setenv("SNODRA_RABBITMQ_MANAGEMENT_URL", "https://rabbitmq:15671")
	t.Setenv("SNODRA_RABBITMQ_MANAGEMENT_CA_FILE", ca)
	config := FromEnv()
	if !config.LoadBalancer || config.ManagementCAFile != ca {
		t.Fatalf("the environment: %+v", config)
	}
	store, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	transport, ok := store.management.client.Transport.(*http.Transport)
	if !ok || transport.TLSClientConfig == nil || transport.TLSClientConfig.RootCAs == nil {
		t.Fatal("the management API is verified against its CA file")
	}

	// A value that does not parse fails New, naming the variable.
	for name, value := range map[string]string{
		"SNODRA_RABBITMQ_LOAD_BALANCER": "maybe",
		"SNODRA_RABBITMQ_TLS":           "sometimes",
		"SNODRA_RABBITMQ_PORT":          "port",
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, value)
			wantInvalid(t, FromEnv(), name)
		})
	}
	notPEM := writeFile(t, "not.pem", "no certificate here")
	t.Setenv("SNODRA_RABBITMQ_MANAGEMENT_CA_FILE", notPEM)
	wantInvalid(t, FromEnv(), "SNODRA_RABBITMQ_MANAGEMENT_CA_FILE")
}

func TestTheManagementAPIIsVerifiedAgainstItsCAFile(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"disable_stats":false}`))
	}))
	t.Cleanup(server.Close)
	serverCA := writeFile(t, "server.pem",
		string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})))

	store, err := Open(context.Background(), Config{ManagementURL: server.URL, ManagementCAFile: serverCA})
	if err != nil {
		t.Fatalf("Open with the management CA: %v", err)
	}
	if !snodra.Supports(store, snodra.CapabilityReplay) {
		t.Fatal("the management API answered: replay is declared")
	}
	// Without it the server's certificate is unknown.
	if _, err := Open(context.Background(), Config{ManagementURL: server.URL}); !errors.Is(err, snodra.ErrFailed) {
		t.Fatalf("Open without the management CA: got %v, want ErrFailed", err)
	}
}
