package kafka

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
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	snodra "github.com/snodra/snodra-messaging-go"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
)

// kafkaVariables are every variable the add-on reads, the unit forms and the old name included.
var kafkaVariables = []string{
	"SNODRA_KAFKA_BOOTSTRAP_SERVERS", "SNODRA_KAFKA_BOOTSTRAP",
	"SNODRA_KAFKA_SECURITY_PROTOCOL", "SNODRA_KAFKA_SASL_MECHANISM", "SNODRA_KAFKA_SASL_USERNAME",
	"SNODRA_KAFKA_SASL_PASSWORD", "SNODRA_KAFKA_SASL_PASSWORD_FILE", "SNODRA_KAFKA_TLS_CA_FILE",
	"SNODRA_KAFKA_TLS_CLIENT_CERT_FILE", "SNODRA_KAFKA_TLS_CLIENT_KEY_FILE",
	"SNODRA_KAFKA_ADMIN_TIMEOUT_MS", "SNODRA_KAFKA_ADMIN_TIMEOUT",
	"SNODRA_KAFKA_STATUS_REFRESH_MS", "SNODRA_KAFKA_STATUS_REFRESH", "SNODRA_KAFKA_MAX_POLL_RECORDS",
}

func clearKafkaEnv(t *testing.T) {
	for _, name := range kafkaVariables {
		t.Setenv(name, "")
	}
}

// wantRefused checks that New refuses config with snodra.ErrInvalid naming every one of names.
func wantRefused(t *testing.T, config Config, names ...string) {
	t.Helper()
	store, err := New(config)
	if err == nil {
		_ = store.Close()
		t.Fatalf("accepted, want a refusal naming %v", names)
	}
	if !errors.Is(err, snodra.ErrInvalid) {
		t.Fatalf("got %v, want snodra.ErrInvalid", err)
	}
	for _, name := range names {
		if !strings.Contains(err.Error(), name) {
			t.Fatalf("got %v, want it to name %s", err, name)
		}
	}
}

func TestFromEnvReadsTheSharedKafkaVariables(t *testing.T) {
	clearKafkaEnv(t)
	c := FromEnv()
	if c.BootstrapServers != "broker:19092" || c.AdminTimeout != 0 || c.StatusRefresh != 0 || c.MaxPollRecords != 0 {
		t.Fatalf("defaults: %+v", c)
	}
	store, err := New(c)
	if err != nil {
		t.Fatal(err)
	}
	if store.adminTimeout != 10*time.Second || store.statusRefresh != time.Second || store.maxPollRecords != 100 {
		t.Fatalf("defaults %v %v %d", store.adminTimeout, store.statusRefresh, store.maxPollRecords)
	}
	_ = store.Close()

	t.Setenv("SNODRA_KAFKA_BOOTSTRAP_SERVERS", " k1:9092,k2:9092 ")
	t.Setenv("SNODRA_KAFKA_ADMIN_TIMEOUT", "30s")
	t.Setenv("SNODRA_KAFKA_STATUS_REFRESH_MS", "2500")
	t.Setenv("SNODRA_KAFKA_MAX_POLL_RECORDS", "7")
	t.Setenv("SNODRA_KAFKA_SECURITY_PROTOCOL", "sasl_plaintext")
	t.Setenv("SNODRA_KAFKA_SASL_MECHANISM", "scram-sha-512")
	t.Setenv("SNODRA_KAFKA_SASL_USERNAME", "orders")
	t.Setenv("SNODRA_KAFKA_SASL_PASSWORD", "secret")
	c = FromEnv()
	if c.BootstrapServers != "k1:9092,k2:9092" || c.AdminTimeout != 30*time.Second ||
		c.StatusRefresh != 2500*time.Millisecond || c.MaxPollRecords != 7 {
		t.Fatalf("read %+v", c)
	}
	if c.SecurityProtocol != "SASL_PLAINTEXT" || c.SASLMechanism != "SCRAM-SHA-512" || c.SASLUsername != "orders" || c.SASLPassword != "secret" {
		t.Fatalf("subset %q %q %q", c.SecurityProtocol, c.SASLMechanism, c.SASLUsername)
	}
	store, err = New(c)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	if sasls, _ := store.producer.OptValue(kgo.SASL).([]sasl.Mechanism); len(sasls) != 1 || sasls[0].Name() != "SCRAM-SHA-512" {
		t.Fatalf("the producer's SASL is %v", store.producer.OptValue(kgo.SASL))
	}
	if tlsConfig, _ := store.producer.OptValue(kgo.DialTLSConfig).(*tls.Config); tlsConfig != nil {
		t.Fatal("SASL_PLAINTEXT dials with TLS")
	}
	// A printed config never shows the password.
	for _, verb := range []string{"%v", "%+v", "%s", "%#v"} {
		if strings.Contains(fmt.Sprintf(verb, c), "secret") {
			t.Fatalf("%s shows the password", verb)
		}
	}
}

func TestTheOldBootstrapNameIsRefusedNamingItsReplacement(t *testing.T) {
	clearKafkaEnv(t)
	t.Setenv("SNODRA_KAFKA_BOOTSTRAP", "k1:9092")
	wantRefused(t, FromEnv(), "SNODRA_KAFKA_BOOTSTRAP", "SNODRA_KAFKA_BOOTSTRAP_SERVERS")
	t.Setenv("SNODRA_KAFKA_BOOTSTRAP_SERVERS", "k1:9092")
	wantRefused(t, FromEnv(), "SNODRA_KAFKA_BOOTSTRAP is no longer read", "SNODRA_KAFKA_BOOTSTRAP_SERVERS")
}

func TestAKafkaDurationIsReadInEitherFormNeverBoth(t *testing.T) {
	clearKafkaEnv(t)
	t.Setenv("SNODRA_KAFKA_ADMIN_TIMEOUT_MS", "10000")
	t.Setenv("SNODRA_KAFKA_ADMIN_TIMEOUT", "10s")
	wantRefused(t, FromEnv(), "SNODRA_KAFKA_ADMIN_TIMEOUT_MS", "SNODRA_KAFKA_ADMIN_TIMEOUT ")
	clearKafkaEnv(t)
	for name, value := range map[string]string{
		"SNODRA_KAFKA_STATUS_REFRESH":    "PT1S",
		"SNODRA_KAFKA_STATUS_REFRESH_MS": "1s",
		"SNODRA_KAFKA_MAX_POLL_RECORDS":  "many",
		"SNODRA_KAFKA_SECURITY_PROTOCOL": "TLS",
		"SNODRA_KAFKA_SASL_MECHANISM":    "GSSAPI",
	} {
		t.Setenv(name, value)
		wantRefused(t, FromEnv(), name)
		t.Setenv(name, "")
	}
}

// A blank variable is unset, in the add-on as in the core.
func TestABlankKafkaVariableIsUnset(t *testing.T) {
	clearKafkaEnv(t)
	for _, name := range kafkaVariables {
		t.Setenv(name, "  ")
	}
	c := FromEnv()
	store, err := New(c)
	if err != nil {
		t.Fatal(err)
	}
	_ = store.Close()
	if c.BootstrapServers != "broker:19092" || c.SecurityProtocol != "" || c.SASLUsername != "" {
		t.Fatalf("%+v", c)
	}
}

// An incomplete pair fails naming the setting that is set and the one it needs.
func TestAnIncompleteKafkaPairIsRefused(t *testing.T) {
	cert, key, _ := certFiles(t)
	base := Config{BootstrapServers: "k1:9092"}
	with := func(edit func(*Config)) Config { c := base; edit(&c); return c }
	wantRefused(t, with(func(c *Config) { c.SASLUsername, c.SASLMechanism = "u", "PLAIN" }),
		"SNODRA_KAFKA_SASL_USERNAME", "SNODRA_KAFKA_SASL_PASSWORD")
	wantRefused(t, with(func(c *Config) { c.SASLPassword, c.SASLMechanism = "p", "PLAIN" }),
		"SNODRA_KAFKA_SASL_PASSWORD", "SNODRA_KAFKA_SASL_USERNAME")
	wantRefused(t, with(func(c *Config) { c.SASLUsername, c.SASLPassword = "u", "p" }),
		"SNODRA_KAFKA_SASL_USERNAME", "SNODRA_KAFKA_SASL_MECHANISM")
	wantRefused(t, with(func(c *Config) { c.TLSClientCertFile = cert }),
		"SNODRA_KAFKA_TLS_CLIENT_CERT_FILE", "SNODRA_KAFKA_TLS_CLIENT_KEY_FILE")
	wantRefused(t, with(func(c *Config) { c.TLSClientKeyFile = key }),
		"SNODRA_KAFKA_TLS_CLIENT_KEY_FILE", "SNODRA_KAFKA_TLS_CLIENT_CERT_FILE")
	// A mechanism alone, or a CA alone, is complete.
	for _, c := range []Config{with(func(c *Config) { c.SASLMechanism = "PLAIN" })} {
		store, err := New(c)
		if err != nil {
			t.Fatal(err)
		}
		_ = store.Close()
	}
}

// The TLS files become franz-go's TLS dial: the CA verifies the brokers, the pair is the client's
// certificate; the password file wins over the password.
func TestTheSubsetIsMappedOntoFranzGo(t *testing.T) {
	cert, key, ca := certFiles(t)
	dir := t.TempDir()
	passwordFile := filepath.Join(dir, "password")
	if err := os.WriteFile(passwordFile, []byte(" from-file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	store, err := New(Config{BootstrapServers: "k1:9092", SecurityProtocol: "SASL_SSL", SASLMechanism: "PLAIN",
		SASLUsername: "orders", SASLPassword: "ignored", SASLPasswordFile: passwordFile,
		TLSCAFile: ca, TLSClientCertFile: cert, TLSClientKeyFile: key})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	for _, client := range []*kgo.Client{store.producer, store.adminClient} {
		tlsConfig, _ := client.OptValue(kgo.DialTLSConfig).(*tls.Config)
		if tlsConfig == nil || tlsConfig.RootCAs == nil || len(tlsConfig.Certificates) != 1 {
			t.Fatalf("the TLS dial is %v", tlsConfig)
		}
		sasls, _ := client.OptValue(kgo.SASL).([]sasl.Mechanism)
		if len(sasls) != 1 || sasls[0].Name() != "PLAIN" {
			t.Fatalf("SASL %v", sasls)
		}
	}
	sasls, _ := store.producer.OptValue(kgo.SASL).([]sasl.Mechanism)
	_, first, err := sasls[0].Authenticate(context.Background(), "k1:9092")
	if err != nil || string(first) != "\x00orders\x00from-file" {
		t.Fatal("the password file does not win over the password")
	}
	// SSL alone dials TLS on the platform's roots.
	plainTLS, err := New(Config{BootstrapServers: "k1:9092", SecurityProtocol: "SSL"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = plainTLS.Close() }()
	if c, _ := plainTLS.producer.OptValue(kgo.DialTLSConfig).(*tls.Config); c == nil || c.RootCAs != nil {
		t.Fatalf("SSL dials %v", c)
	}
	wantRefused(t, Config{BootstrapServers: "k1:9092", SASLMechanism: "PLAIN", SASLUsername: "u",
		SASLPasswordFile: filepath.Join(dir, "missing")}, "SNODRA_KAFKA_SASL_PASSWORD_FILE")
	wantRefused(t, Config{BootstrapServers: "k1:9092", SecurityProtocol: "SSL", TLSCAFile: passwordFile}, "SNODRA_KAFKA_TLS_CA_FILE")
	// Without a protocol, franz-go's own default applies: the subset's TLS files dial TLS, as a
	// kgo.DialTLSConfig would; a protocol that contradicts the other settings is refused.
	inferred, err := New(Config{BootstrapServers: "k1:9092", TLSCAFile: ca})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = inferred.Close() }()
	if c, _ := inferred.producer.OptValue(kgo.DialTLSConfig).(*tls.Config); c == nil || c.RootCAs == nil {
		t.Fatal("a CA without a protocol does not dial TLS")
	}
	wantRefused(t, Config{BootstrapServers: "k1:9092", SecurityProtocol: "PLAINTEXT", TLSCAFile: ca},
		"SNODRA_KAFKA_SECURITY_PROTOCOL", "SNODRA_KAFKA_TLS_CA_FILE")
	wantRefused(t, Config{BootstrapServers: "k1:9092", SecurityProtocol: "SSL", SASLMechanism: "PLAIN",
		SASLUsername: "u", SASLPassword: "p"}, "SNODRA_KAFKA_SECURITY_PROTOCOL", "SNODRA_KAFKA_SASL_USERNAME")
	// A SASL protocol without the user cannot authenticate: refused at startup, as the other clients fail.
	wantRefused(t, Config{BootstrapServers: "k1:9092", SecurityProtocol: "SASL_SSL"},
		"SNODRA_KAFKA_SECURITY_PROTOCOL", "SNODRA_KAFKA_SASL_USERNAME")
}

// A subset setting and a franz-go option for the same client setting, both set, are refused
// naming both, even when they agree.
func TestASubsetSettingAndTheSameKgoOptionAreRefused(t *testing.T) {
	_, _, ca := certFiles(t)
	saslOption := kgo.SASL(plain.Auth{User: "u", Pass: "p"}.AsMechanism())
	tlsOption := kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12})
	for _, c := range []struct {
		config Config
		names  []string
	}{
		{Config{SASLMechanism: "PLAIN", SASLUsername: "u", SASLPassword: "p", Options: []kgo.Opt{saslOption}},
			[]string{"SNODRA_KAFKA_SASL_USERNAME", "kgo.SASL"}},
		{Config{SASLMechanism: "PLAIN", Options: []kgo.Opt{saslOption}}, []string{"SNODRA_KAFKA_SASL_MECHANISM", "kgo.SASL"}},
		{Config{TLSCAFile: ca, Options: []kgo.Opt{tlsOption}}, []string{"SNODRA_KAFKA_TLS_CA_FILE", "kgo.DialTLSConfig"}},
		{Config{TLSCAFile: ca, Options: []kgo.Opt{kgo.DialTLS()}}, []string{"SNODRA_KAFKA_TLS_CA_FILE", "kgo.DialTLSConfig"}},
		{Config{TLSCAFile: ca, Options: []kgo.Opt{kgo.Dialer((&net.Dialer{}).DialContext)}}, []string{"SNODRA_KAFKA_TLS_CA_FILE", "kgo.Dialer"}},
		// The protocol decides the TLS dial: with a TLS dial option it is set twice.
		{Config{SecurityProtocol: "SSL", Options: []kgo.Opt{tlsOption}}, []string{"SNODRA_KAFKA_SECURITY_PROTOCOL", "kgo.DialTLSConfig"}},
		{Config{SecurityProtocol: "PLAINTEXT", Options: []kgo.Opt{tlsOption}}, []string{"SNODRA_KAFKA_SECURITY_PROTOCOL", "kgo.DialTLSConfig"}},
		// A protocol without SASL with a kgo.SASL option contradicts it.
		{Config{SecurityProtocol: "SSL", Options: []kgo.Opt{saslOption}}, []string{"SNODRA_KAFKA_SECURITY_PROTOCOL", "kgo.SASL"}},
	} {
		c.config.BootstrapServers = "k1:9092"
		wantRefused(t, c.config, c.names...)
	}
	// The pass-through alone is the service's own: TLS and SASL in code, no subset; and the
	// protocol may come from the subset while the pass-through gives what it needs.
	for _, c := range []Config{
		{Options: []kgo.Opt{saslOption, tlsOption}},
		{SecurityProtocol: "SASL_PLAINTEXT", Options: []kgo.Opt{saslOption}},
	} {
		c.BootstrapServers = "k1:9092"
		store, err := New(c)
		if err != nil {
			t.Fatal(err)
		}
		_ = store.Close()
	}
}

// certFiles writes a self-signed CA, and a client pair it signed, as PEM files.
func certFiles(t *testing.T) (cert, key, ca string) {
	t.Helper()
	dir := t.TempDir()
	caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	caTemplate := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leafKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	leafDER, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{SerialNumber: big.NewInt(2),
		Subject: pkix.Name{CommonName: "orders-service"}, NotBefore: time.Now().Add(-time.Hour),
		NotAfter: time.Now().Add(time.Hour), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}},
		caTemplate, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, _ := x509.MarshalECPrivateKey(leafKey)
	write := func(name, kind string, der []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	return write("client.pem", "CERTIFICATE", leafDER), write("client.key", "EC PRIVATE KEY", keyDER),
		write("ca.pem", "CERTIFICATE", caDER)
}

// A partner source without its own brokers reads the service's Kafka, and an old name there is
// refused too.
func TestAnExternalSourceRefusesTheOldBootstrapName(t *testing.T) {
	clearKafkaEnv(t)
	t.Setenv("SNODRA_KAFKA_BOOTSTRAP", "k1:9092")
	_, err := NewExternalSource("printer", "orders-service", ExternalSourceConfig{Topic: "partner.printer"})
	if !errors.Is(err, snodra.ErrInvalid) || !strings.Contains(err.Error(), "SNODRA_KAFKA_BOOTSTRAP_SERVERS") {
		t.Fatalf("got %v", err)
	}
}

// A kgo.SASL with no mechanism sets nothing: it does not clash with the subset's SASL.
func TestANilSASLOptionIsNoSASL(t *testing.T) {
	for _, option := range []kgo.Opt{kgo.SASL(), kgo.SASL(nil)} {
		store, err := New(Config{BootstrapServers: "k1:9092", SASLMechanism: "PLAIN", SASLUsername: "u",
			SASLPassword: "p", Options: []kgo.Opt{option}})
		if err != nil {
			t.Fatal(err)
		}
		_ = store.Close()
	}
}
