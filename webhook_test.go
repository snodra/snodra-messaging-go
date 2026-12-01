package snodra

import (
	"errors"
	"net/http"
	"strings"
	"testing"
)

var webhookBody = []byte(`{"jobId":"j1"}`)

// hmacHex is WebhookHMACHex for a test's non-empty secret.
func hmacHex(t *testing.T, secret string, body []byte) string {
	t.Helper()
	sig, err := WebhookHMACHex(secret, body)
	if err != nil {
		t.Fatal(err)
	}
	return sig
}

// signed is a header carrying value under name, as a partner's request would.
func signed(name, value string) http.Header {
	h := http.Header{}
	h.Set(name, value)
	return h
}

func TestSharedSecretHeaderVerifies(t *testing.T) {
	is(t, VerifyWebhook("new-secret", "old-secret", signed(WebhookSecretHeader, "new-secret"), webhookBody), true)
	is(t, VerifyWebhook("new-secret", "", signed(WebhookSecretHeader, "nope"), webhookBody), false)
	is(t, VerifyWebhook("new-secret", "", signed(WebhookSecretHeader, ""), webhookBody), false)
	is(t, VerifyWebhook("new-secret", "", http.Header{}, webhookBody), false)
}

func TestHMACSignatureVerifiesWithAndWithoutPrefix(t *testing.T) {
	sig := hmacHex(t, "new-secret", webhookBody)
	for _, value := range []string{"sha256=" + sig, sig, "SHA256=" + strings.ToUpper(sig), strings.ToUpper(sig)} {
		if !VerifyWebhook("new-secret", "", signed(WebhookSignatureHeader, value), webhookBody) {
			t.Errorf("%q does not verify", value)
		}
	}
}

func TestPreviousSecretVerifiesDuringARotation(t *testing.T) {
	signedWithPrevious := signed(WebhookSignatureHeader, "sha256="+hmacHex(t, "old-secret", webhookBody))
	is(t, VerifyWebhook("new-secret", "old-secret", signedWithPrevious, webhookBody), true)
	is(t, VerifyWebhook("new-secret", "", signedWithPrevious, webhookBody), false) // only when configured
	is(t, VerifyWebhook("new-secret", "old-secret", signed(WebhookSecretHeader, "old-secret"), webhookBody), true)
}

func TestEmptySecretsVerifyNothing(t *testing.T) {
	// A service with no secret configured accepts nothing, not even an empty header or the HMAC
	// under an empty key.
	is(t, VerifyWebhook("", "", signed(WebhookSecretHeader, ""), webhookBody), false)
	is(t, VerifyWebhook("", "", http.Header{WebhookSecretHeader: {""}}, webhookBody), false)
	// The HMAC-SHA256 of the body under an empty key (openssl dgst -sha256 -hmac '').
	underEmptyKey := "sha256=648662a43b6085062599639fbf589c39bacfd8195b933196b10bd04138275d2a"
	is(t, VerifyWebhook("", "", signed(WebhookSignatureHeader, underEmptyKey), webhookBody), false)
	is(t, VerifyWebhook("", "", signed(WebhookSignatureHeader, ""), webhookBody), false)
}

func TestHeaderNamesAreCaseInsensitive(t *testing.T) {
	sig := "sha256=" + hmacHex(t, "new-secret", webhookBody)
	// Canonical keys (http.Header.Set), and keys written by hand in any case.
	is(t, VerifyWebhook("new-secret", "", signed("x-snodra-signature", sig), webhookBody), true)
	is(t, VerifyWebhook("new-secret", "", http.Header{"x-snodra-signature": {sig}}, webhookBody), true)
	is(t, VerifyWebhook("new-secret", "", http.Header{"X-SNODRA-WEBHOOK-SECRET": {"new-secret"}}, webhookBody), true)
	is(t, VerifyWebhook("new-secret", "old-secret", http.Header{"x-snodra-webhook-secret": {"old-secret"}}, webhookBody), true)
}

func TestAWrongSignatureFails(t *testing.T) {
	cases := map[string]http.Header{
		"wrong secret": signed(WebhookSignatureHeader, "sha256="+hmacHex(t, "other", webhookBody)),
		"another body": signed(WebhookSignatureHeader, "sha256="+hmacHex(t, "s", []byte("tampered"))),
		"not hex":      signed(WebhookSignatureHeader, "sha256=zz"),
		"short":        signed(WebhookSignatureHeader, "sha256=ab"),
		"empty":        signed(WebhookSignatureHeader, ""),
		"no header":    {},
	}
	for name, header := range cases {
		if VerifyWebhook("s", "", header, webhookBody) {
			t.Errorf("%s verifies", name)
		}
	}
	// A wrong shared secret does not hide a valid signature beside it.
	both := signed(WebhookSecretHeader, "nope")
	both.Set(WebhookSignatureHeader, hmacHex(t, "s", webhookBody))
	is(t, VerifyWebhook("s", "", both, webhookBody), true)
}

// Known vectors: RFC 4231 test case 2, and {"jobId":"j1"} under "new-secret" as any partner
// computes it (openssl dgst -sha256 -hmac new-secret). An empty secret is no key.
func TestWebhookHMACHexMatchesAKnownVector(t *testing.T) {
	is(t, hmacHex(t, "Jefe", []byte("what do ya want for nothing?")),
		"5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843")
	const newSecret = "f5a90a42010072e43723725916b453ce6d3c409d38cebcc80e0899b420c6e527"
	is(t, hmacHex(t, "new-secret", webhookBody), newSecret)
	is(t, VerifyWebhook("new-secret", "", signed(WebhookSignatureHeader, "sha256="+newSecret), webhookBody), true)
	sig, err := WebhookHMACHex("", webhookBody)
	if !errors.Is(err, ErrInvalid) || sig != "" {
		t.Fatalf("an empty secret: %q, %v", sig, err)
	}
}
