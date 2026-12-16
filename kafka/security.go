package kafka

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	snodra "github.com/snodra/snodra-messaging-go"
)

// The shared subset's variables.
const (
	protocolVar     = "SNODRA_KAFKA_SECURITY_PROTOCOL"
	mechanismVar    = "SNODRA_KAFKA_SASL_MECHANISM"
	usernameVar     = "SNODRA_KAFKA_SASL_USERNAME"
	passwordVar     = "SNODRA_KAFKA_SASL_PASSWORD"
	passwordFileVar = "SNODRA_KAFKA_SASL_PASSWORD_FILE"
	caVar           = "SNODRA_KAFKA_TLS_CA_FILE"
	certVar         = "SNODRA_KAFKA_TLS_CLIENT_CERT_FILE"
	keyVar          = "SNODRA_KAFKA_TLS_CLIENT_KEY_FILE"
)

// invalidf is a refusal of the configuration.
func invalidf(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{snodra.ErrInvalid}, args...)...)
}

// securityOptions are the franz-go options of config's shared subset: the TLS dial and SASL. It
// checks the subset's values and pairs, and refuses a subset field set together with the option
// in config.Options for the same client setting.
func securityOptions(config Config) ([]kgo.Opt, error) {
	trim := strings.TrimSpace
	protocol := strings.ToUpper(trim(config.SecurityProtocol))
	mechanism := strings.ToUpper(trim(config.SASLMechanism))
	user, password, passwordFile := trim(config.SASLUsername), config.SASLPassword, trim(config.SASLPasswordFile)
	ca, cert, key := trim(config.TLSCAFile), trim(config.TLSClientCertFile), trim(config.TLSClientKeyFile)
	hasPassword := trim(password) != "" || passwordFile != ""

	if protocol != "" && !slices.Contains(SecurityProtocols, protocol) {
		return nil, invalidf("%s is %q: one of %s", protocolVar, config.SecurityProtocol, strings.Join(SecurityProtocols, ", "))
	}
	if mechanism != "" && !slices.Contains(SASLMechanisms, mechanism) {
		return nil, invalidf("%s is %q: one of %s", mechanismVar, config.SASLMechanism, strings.Join(SASLMechanisms, ", "))
	}
	switch {
	case user != "" && !hasPassword:
		return nil, invalidf("%s is set but neither %s nor %s is: a SASL user needs its password", usernameVar, passwordVar, passwordFileVar)
	case user == "" && hasPassword:
		return nil, invalidf("%s / %s is set but %s is not: a SASL password needs its user", passwordVar, passwordFileVar, usernameVar)
	case user != "" && mechanism == "":
		return nil, invalidf("%s is set but %s is not: name the mechanism (%s)", usernameVar, mechanismVar, strings.Join(SASLMechanisms, ", "))
	case cert != "" && key == "":
		return nil, invalidf("%s is set but %s is not: a client certificate needs its key", certVar, keyVar)
	case key != "" && cert == "":
		return nil, invalidf("%s is set but %s is not: a client key needs its certificate", keyVar, certVar)
	}

	tlsFiles := ca != "" || cert != ""
	wantTLS, wantSASL := tlsFiles, user != ""
	if protocol != "" {
		wantTLS = protocol == "SSL" || protocol == "SASL_SSL"
		wantSASL = strings.HasPrefix(protocol, "SASL_")
		switch {
		case tlsFiles && !wantTLS:
			return nil, invalidf("%s=%s has no TLS, but %s or %s is set", protocolVar, protocol, caVar, certVar)
		case user != "" && !wantSASL:
			return nil, invalidf("%s=%s has no SASL, but %s is set", protocolVar, protocol, usernameVar)
		}
	}

	passTLS, passSASL, err := passThrough(config.Options)
	if err != nil {
		return nil, err
	}
	// The subset settings that decide the TLS dial and SASL, by variable.
	var tlsBy, saslBy []string
	if protocol != "" {
		tlsBy = append(tlsBy, protocolVar)
	}
	for _, f := range []struct{ name, value string }{{caVar, ca}, {certVar, cert}, {keyVar, key}} {
		if f.value != "" {
			tlsBy = append(tlsBy, f.name)
		}
	}
	for _, f := range []struct{ name, value string }{{mechanismVar, mechanism}, {usernameVar, user}} {
		if f.value != "" {
			saslBy = append(saslBy, f.name)
		}
	}
	if trim(password) != "" {
		saslBy = append(saslBy, passwordVar)
	}
	if passwordFile != "" {
		saslBy = append(saslBy, passwordFileVar)
	}
	if protocol != "" && !wantSASL {
		saslBy = append(saslBy, protocolVar) // a protocol without SASL decides there is none
	}
	var clashes []string
	if passTLS != "" && len(tlsBy) > 0 {
		clashes = append(clashes, fmt.Sprintf("%s and %s are both set", strings.Join(tlsBy, ", "), passTLS))
	}
	if passSASL && len(saslBy) > 0 {
		clashes = append(clashes, fmt.Sprintf("%s and kgo.SASL are both set", strings.Join(saslBy, ", ")))
	}
	if len(clashes) > 0 {
		return nil, invalidf("%s: set each client setting once, in the shared variables or in Config.Options", strings.Join(clashes, "; "))
	}
	if wantSASL && user == "" && !passSASL {
		return nil, invalidf("%s=%s needs SASL: set %s (and its password and %s) or a kgo.SASL option", protocolVar, protocol, usernameVar, mechanismVar)
	}

	var opts []kgo.Opt
	if wantTLS {
		c := &tls.Config{MinVersion: tls.VersionTLS12}
		if ca != "" {
			pem, err := os.ReadFile(ca)
			if err != nil {
				return nil, invalidf("%s %s cannot be read: %w", caVar, ca, err)
			}
			c.RootCAs = x509.NewCertPool()
			if !c.RootCAs.AppendCertsFromPEM(pem) {
				return nil, invalidf("%s %s holds no PEM certificate", caVar, ca)
			}
		}
		if cert != "" {
			pair, err := tls.LoadX509KeyPair(cert, key)
			if err != nil {
				return nil, invalidf("%s %s and %s %s are not a certificate and its key: %w", certVar, cert, keyVar, key, err)
			}
			c.Certificates = []tls.Certificate{pair}
		}
		opts = append(opts, kgo.DialTLSConfig(c))
	}
	if user != "" {
		if passwordFile != "" {
			content, err := os.ReadFile(passwordFile)
			if err != nil {
				return nil, invalidf("%s %s cannot be read: %w", passwordFileVar, passwordFile, err)
			}
			if password = strings.TrimSpace(string(content)); password == "" {
				return nil, invalidf("%s %s is empty: it must hold the password", passwordFileVar, passwordFile)
			}
		}
		opts = append(opts, kgo.SASL(mechanismOf(mechanism, user, password)))
	}
	return opts, nil
}

// mechanismOf is franz-go's SASL mechanism for one of SASLMechanisms.
func mechanismOf(mechanism, user, password string) sasl.Mechanism {
	switch mechanism {
	case "SCRAM-SHA-256":
		return scram.Auth{User: user, Pass: password}.AsSha256Mechanism()
	case "SCRAM-SHA-512":
		return scram.Auth{User: user, Pass: password}.AsSha512Mechanism()
	}
	return plain.Auth{User: user, Pass: password}.AsMechanism()
}

// passThrough reads what the pass-through sets of the subset's client settings: the option that
// sets the TLS dial ("" for none) and whether it sets SASL. A kgo.Opt cannot be inspected, so a
// client is built from the options alone, which connects to nothing, and asked. franz-go fills in
// its own dialer, so a kgo.Dialer is told by its refusal of a kgo.DialTLSConfig beside it.
func passThrough(options []kgo.Opt) (tlsOption string, saslSet bool, err error) {
	if len(options) == 0 {
		return "", false, nil
	}
	seed := kgo.SeedBrokers("127.0.0.1:1")
	client, err := kgo.NewClient(append(append([]kgo.Opt(nil), options...), seed)...)
	if err != nil {
		return "", false, invalidf("the Kafka options: %w", err)
	}
	defer client.Close()
	if c, _ := client.OptValue(kgo.DialTLSConfig).(*tls.Config); c != nil {
		tlsOption = "kgo.DialTLSConfig"
	} else if probe, err := kgo.NewClient(append(append([]kgo.Opt(nil), options...), seed, kgo.DialTLS())...); err != nil {
		tlsOption = "kgo.Dialer"
	} else {
		probe.Close()
	}
	// kgo.SASL() or kgo.SASL(nil) adds no mechanism: it sets nothing. The subset's own kgo.SASL
	// comes before the pass-through, so franz-go uses its mechanism first either way.
	sasls, _ := client.OptValue(kgo.SASL).([]sasl.Mechanism)
	for _, m := range sasls {
		if m != nil {
			return tlsOption, true, nil
		}
	}
	return tlsOption, false, nil
}
