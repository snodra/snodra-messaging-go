package jwt

import (
	"context"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"strings"
	"time"
)

// maxJWKS bounds the JWKS document read.
const maxJWKS = 1 << 20

// key is the public key with id kid: from the cache, loaded at the first token, fetched again
// (throttled) when the cache does not know kid.
func (v *Verifier) key(ctx context.Context, kid string) (*rsa.PublicKey, error) {
	if err := v.load(ctx, false); err != nil {
		return nil, err
	}
	k, known := v.lookup(kid)
	if !known {
		if err := v.load(ctx, true); err != nil {
			return nil, err
		}
		if k, known = v.lookup(kid); !known {
			return nil, refused("unknown signing key", nil)
		}
	}
	if k == nil {
		return nil, refused("unusable signing key", nil)
	}
	return k, nil
}

func (v *Verifier) lookup(kid string) (*rsa.PublicKey, bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	k, ok := v.keys[kid]
	return k, ok
}

// load fetches the keys: the first load (forced false) until one succeeds, a failed one tried
// again on the backoff (500 ms doubling to 5 s; a token meanwhile fails at once); a forced one (an unknown key id) at most once per minRefresh,
// whether it succeeds or not. No lock is held across the fetch: a request that needs the keys
// while a fetch is in flight waits for that fetch (or its own ctx) and shares its outcome, so
// concurrent requests all fail within one fetch's timeout when the endpoint is down. The fetch
// runs on its own goroutine, detached from the context of the request that started it (the HTTP
// client's timeout bounds it): that request giving up does not fail the others.
func (v *Verifier) load(ctx context.Context, forced bool) error {
	v.mu.Lock()
	switch {
	case forced && !v.lastForced.IsZero() && time.Since(v.lastForced) < v.minRefresh:
		v.mu.Unlock()
		return nil
	case !forced && v.fetched:
		v.mu.Unlock()
		return nil
	case !forced && v.inflight == nil && time.Now().Before(v.retryAt):
		v.mu.Unlock()
		return refused("signing keys unavailable", errors.New("the JWKS could not be loaded; the next try is on the backoff"))
	}
	f := v.inflight
	if f == nil {
		if forced {
			v.lastForced = time.Now()
		}
		f = &flight{done: make(chan struct{})}
		v.inflight = f
		go v.run(context.WithoutCancel(ctx), f)
	}
	v.mu.Unlock()
	select {
	case <-f.done:
		if f.err != nil {
			return refused("signing keys unavailable", f.err)
		}
		return nil
	case <-ctx.Done():
		return refused("signing keys unavailable", ctx.Err())
	}
}

// run performs the fetch of f and publishes its outcome; the in-flight entry is cleared even
// when the fetch panics (its panic becomes the fetch's error), so no later caller waits on it.
func (v *Verifier) run(ctx context.Context, f *flight) {
	var keys map[string]*rsa.PublicKey
	var err error
	defer func() {
		if r := recover(); r != nil {
			keys, err = nil, fmt.Errorf("the JWKS fetch failed: %v", r)
		}
		v.mu.Lock()
		if err == nil {
			v.keys, v.fetched = keys, true
		} else if !v.fetched {
			wait := v.retryWait
			if wait == 0 {
				wait = firstLoadBackoffMin
			}
			v.retryAt = time.Now().Add(wait)
			v.retryWait = min(wait*2, firstLoadBackoffMax)
		}
		v.inflight, f.err = nil, err
		v.mu.Unlock()
		close(f.done)
	}()
	keys, err = v.fetch(ctx)
}

// flight is a JWKS fetch in progress; err is set before done is closed.
type flight struct {
	done chan struct{}
	err  error
}

// jwk is one key of a JWKS document.
type jwk struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	N   string `json:"n"`
	E   string `json:"e"`
}

// fetch reads the JWKS document: its keys by id, the first of a repeated id winning, nil for a
// key that is not a usable RSA key.
func (v *Verifier) fetch(ctx context.Context) (map[string]*rsa.PublicKey, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, v.url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := v.hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return nil, fmt.Errorf("the JWKS endpoint answered %s", resp.Status)
	}
	var doc struct {
		Keys []jwk `json:"keys"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxJWKS)).Decode(&doc); err != nil {
		return nil, fmt.Errorf("the JWKS does not parse: %w", err)
	}
	keys := make(map[string]*rsa.PublicKey, len(doc.Keys))
	for _, k := range doc.Keys {
		if _, seen := keys[k.Kid]; seen {
			continue
		}
		keys[k.Kid], _ = rsaKey(k)
	}
	return keys, nil
}

// rsaKey is the RSA public key k describes.
func rsaKey(k jwk) (*rsa.PublicKey, error) {
	if k.Kty != "RSA" {
		return nil, fmt.Errorf("key type %q", k.Kty)
	}
	n, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(k.N, "="))
	if err != nil || len(n) == 0 {
		return nil, errors.New("bad modulus")
	}
	e, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(k.E, "="))
	if err != nil || len(e) == 0 || len(e) > 4 {
		return nil, errors.New("bad exponent")
	}
	exp := new(big.Int).SetBytes(e).Int64()
	if exp < 3 {
		return nil, errors.New("bad exponent")
	}
	return &rsa.PublicKey{N: new(big.Int).SetBytes(n), E: int(exp)}, nil
}
