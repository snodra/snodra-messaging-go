package snodra

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"net/http"
	"strings"
)

// The two headers a partner's webhook request is verified by.
const (
	// WebhookSecretHeader holds the shared secret itself.
	WebhookSecretHeader = "X-Snodra-Webhook-Secret"
	// WebhookSignatureHeader holds "sha256=<hex>", the HMAC-SHA256 of the raw body keyed by the
	// secret (the "sha256=" prefix is optional and the case of the hex does not matter).
	WebhookSignatureHeader = "X-Snodra-Signature"
)

// webhookSignaturePrefix is the optional prefix of WebhookSignatureHeader, in any case.
const webhookSignaturePrefix = "sha256="

// VerifyWebhook reports whether a partner's webhook request is signed with secret or, during a
// rotation, with previousSecret ("" is none). Either header verifies it:
//
//   - [WebhookSecretHeader] holds the secret itself;
//   - [WebhookSignatureHeader] holds "sha256=<hex>", the HMAC-SHA256 of body keyed by the
//     secret ([WebhookHMACHex]); the prefix is optional and the hex may be in either case.
//
// The shared secret is checked first; when it does not match, the signature decides. Header
// names are case-insensitive, also in a header map built by hand. Every comparison is constant
// time. An empty secret is ignored: a service with none configured verifies nothing, not even an
// empty header or the HMAC under an empty key.
//
// Verify the raw body bytes, before decoding them.
func VerifyWebhook(secret, previousSecret string, header http.Header, body []byte) bool {
	secrets := make([]string, 0, 2)
	for _, s := range []string{secret, previousSecret} {
		if s != "" {
			secrets = append(secrets, s)
		}
	}
	if shared := webhookHeader(header, WebhookSecretHeader); shared != "" {
		for _, s := range secrets {
			if webhookEqual(s, shared) {
				return true
			}
		}
	}
	signature := webhookHeader(header, WebhookSignatureHeader)
	if signature == "" {
		return false
	}
	if len(signature) >= len(webhookSignaturePrefix) &&
		strings.EqualFold(signature[:len(webhookSignaturePrefix)], webhookSignaturePrefix) {
		signature = signature[len(webhookSignaturePrefix):]
	}
	given := strings.ToLower(signature)
	verified := false
	for _, s := range secrets {
		// Every secret is compared, the first match does not end the loop early.
		if webhookEqual(webhookHMACHex(s, body), given) {
			verified = true
		}
	}
	return verified
}

// WebhookHMACHex is the HMAC-SHA256 of body keyed by secret, in lower-case hex: what a partner
// sends in [WebhookSignatureHeader]. An empty secret is refused with an error wrapping
// [ErrInvalid]: it is no key, and [VerifyWebhook] never accepts a signature made with it.
func WebhookHMACHex(secret string, body []byte) (string, error) {
	if secret == "" {
		return "", fmt.Errorf("%w: a webhook secret must not be empty", ErrInvalid)
	}
	return webhookHMACHex(secret, body), nil
}

// webhookHMACHex is WebhookHMACHex for a secret known not to be empty.
func webhookHMACHex(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

// webhookHeader is the first value of the header name, matched in any case: by its canonical
// key, else by any key of header that equals it ignoring case.
func webhookHeader(header http.Header, name string) string {
	if values := header.Values(name); len(values) > 0 {
		return values[0]
	}
	for key, values := range header {
		if strings.EqualFold(key, name) && len(values) > 0 {
			return values[0]
		}
	}
	return ""
}

// webhookEqual compares a and b in constant time, also in their lengths: it compares their
// SHA-256 digests, so a short or long guess takes the time of any other.
func webhookEqual(a, b string) bool {
	da, db := sha256.Sum256([]byte(a)), sha256.Sum256([]byte(b))
	return subtle.ConstantTimeCompare(da[:], db[:]) == 1
}
