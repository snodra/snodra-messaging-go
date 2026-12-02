package snodra

import "time"

// AuthStatus is how this instance authenticates to the hubs and the health of its credential,
// read by [App.AuthStatus]. It never holds a token, a secret or a key.
type AuthStatus struct {
	// Kind is the credential presented to the hubs: "none", "token" (a static token, [Token] or
	// [TokenFile]), "jwt" (an access token, [JWT]) or "certificate" ([ClientCertificate]).
	Kind string
	// TokenExpiresAt is the end of the access token the streams register with (kind "jwt"); zero
	// before the first fetch, and while a token a hub refused is not renewed yet.
	TokenExpiresAt time.Time
	// LastTokenError is why the last fetch of an access token failed; "" when it gave a token,
	// and before the first one.
	LastTokenError string
	// TokenFetches is how many times the token source answered since New, with a token or a
	// failure.
	TokenFetches uint64
	// CredentialsRefreshesSent is how many credentials refreshes (a renewed access token, a
	// changed token file) were written to registered streams since New, over every hub.
	CredentialsRefreshesSent uint64
	// CertificateFingerprint is the first 8 hex characters of the SHA-256 of the client
	// certificate (kind "certificate"), what the hub shows too: the newest one presented to a
	// hub, and before that the one the files held at New.
	CertificateFingerprint string
	// CertificateNotAfter is that certificate's end.
	CertificateNotAfter time.Time
	// CertificateRotations is how many renewed client certificates were presented since New:
	// one per renewal, however many hubs roll over to it.
	CertificateRotations uint64
}

// AuthStatus is how this instance authenticates to the hubs and the health of its credential:
// the kind, an access token's expiry, the last token fetch failure, the fetches and refreshes
// so far, and the client certificate with its rotations. Cheap and safe to call at any time,
// from a health check for example.
func (a *App) AuthStatus() AuthStatus {
	status := AuthStatus{
		Kind:                     "none",
		CredentialsRefreshesSent: a.refreshesSent.Load(),
		CertificateRotations:     a.certRotations.Load(),
	}
	switch {
	case a.cfg.clientCert != "":
		status.Kind = "certificate"
		a.certMu.Lock()
		if id := a.certCurrent; id != nil {
			status.CertificateFingerprint, status.CertificateNotAfter = id.fingerprint, id.notAfter
		}
		a.certMu.Unlock()
	case a.tokens != nil:
		status.Kind = "jwt"
		status.TokenExpiresAt, status.LastTokenError, status.TokenFetches = a.tokens.status()
	case a.cfg.token != nil || a.cfg.tokenFile != "":
		status.Kind = "token"
	}
	return status
}
