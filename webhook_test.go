package snodra

import (
	"net/http"
	"strings"
	"testing"
)

var webhookBody = []byte(`{"jobId":"j1"}`)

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
	sig := WebhookHMACHex("new-secret", webhookBody)
	for _, value := range []string{"sha256=" + sig, sig, "SHA256=" + strings.ToUpper(sig), strings.ToUpper(sig)} {
		if !VerifyWebhook("new-secret", "", signed(WebhookSignatureHeader, value), webhookBody) {
			t.Errorf("%q does not verify", value)
		}
	}
}

func TestPreviousSecretVerifiesDuringARotation(t *testing.T) {
	signedWithPrevious := signed(WebhookSignatureHeader, "sha256="+WebhookHMACHex("old-secret", webhookBody))
	is(t, VerifyWebhook("new-secret", "old-secret", signedWithPrevious, webhookBody), true)
	is(t, VerifyWebhook("new-secret", "", signedWithPrevious, webhookBody), false) // only when configured
	is(t, VerifyWebhook("new-secret", "old-secret", signed(WebhookSecretHeader, "old-secret"), webhookBody), true)
}

func TestEmptySecretsVerifyNothing(t *testing.T) {
	// A service with no secret configured accepts nothing, not even an empty header or the HMAC
	// under an empty key.
	is(t, VerifyWebhook("", "", signed(WebhookSecretHeader, ""), webhookBody), false)
	is(t, VerifyWebhook("", "", http.Header{WebhookSecretHeader: {""}}, webhookBody), false)
	is(t, VerifyWebhook("", "", signed(WebhookSignatureHeader, "sha256="+WebhookHMACHex("", webhookBody)), webhookBody), false)
	is(t, VerifyWebhook("", "", signed(WebhookSignatureHeader, ""), webhookBody), false)
}

func TestHeaderNamesAreCaseInsensitive(t *testing.T) {
	sig := "sha256=" + WebhookHMACHex("new-secret", webhookBody)
	// Canonical keys (http.Header.Set), and keys written by hand in any case.
	is(t, VerifyWebhook("new-secret", "", signed("x-snodra-signature", sig), webhookBody), true)
	is(t, VerifyWebhook("new-secret", "", http.Header{"x-snodra-signature": {sig}}, webhookBody), true)
	is(t, VerifyWebhook("new-secret", "", http.Header{"X-SNODRA-WEBHOOK-SECRET": {"new-secret"}}, webhookBody), true)
	is(t, VerifyWebhook("new-secret", "old-secret", http.Header{"x-snodra-webhook-secret": {"old-secret"}}, webhookBody), true)
}

func TestAWrongSignatureFails(t *testing.T) {
	cases := map[string]http.Header{
		"wrong secret": signed(WebhookSignatureHeader, "sha256="+WebhookHMACHex("other", webhookBody)),
		"another body": signed(WebhookSignatureHeader, "sha256="+WebhookHMACHex("s", []byte("tampered"))),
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
	both.Set(WebhookSignatureHeader, WebhookHMACHex("s", webhookBody))
	is(t, VerifyWebhook("s", "", both, webhookBody), true)
}

// Known vectors: the HMAC-SHA256 of {"jobId":"j1"} under the empty key and under "new-secret", as
// any partner computes them (openssl dgst -sha256 -hmac '<key>').
func TestWebhookHMACHexMatchesAKnownVector(t *testing.T) {
	is(t, WebhookHMACHex("", webhookBody), "648662a43b6085062599639fbf589c39bacfd8195b933196b10bd04138275d2a")
	const newSecret = "f5a90a42010072e43723725916b453ce6d3c409d38cebcc80e0899b420c6e527"
	is(t, WebhookHMACHex("new-secret", webhookBody), newSecret)
	is(t, VerifyWebhook("new-secret", "", signed(WebhookSignatureHeader, "sha256="+newSecret), webhookBody), true)
}
