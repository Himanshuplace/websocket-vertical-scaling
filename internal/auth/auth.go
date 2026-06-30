// Package auth verifies HS256 JSON Web Tokens with nothing but the standard
// library. We verify at the WebSocket handshake (before the upgrade) so an
// unauthenticated peer never gets a Conn, never enters the hub, and never costs
// us a goroutine or a buffer.
//
// Why HS256 (HMAC) and not RS256 (RSA) here? For a single trust domain where
// the auth service and the gateways are operated by the same org, a shared
// secret is simpler and faster to verify (HMAC-SHA256 is ~constant-time and
// allocation-free). If gateways must verify tokens minted by a party they do
// not fully trust, switch to RS256/ES256 and distribute only the public key —
// the structure here is identical, only the Verify step changes. See
// docs/08-observability-and-security.md.
package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Claims is the subset of the JWT payload we care about. Standard registered
// claim names (RFC 7519). Extra fields are ignored.
type Claims struct {
	Subject   string `json:"sub"`
	ExpiresAt int64  `json:"exp"` // seconds since epoch
	NotBefore int64  `json:"nbf"`
	IssuedAt  int64  `json:"iat"`
	Issuer    string `json:"iss"`
	// Tier lets us apply per-class limits (max topics, rate) without a DB hit.
	Tier string `json:"tier,omitempty"`
}

var (
	ErrMalformed   = errors.New("auth: malformed token")
	ErrBadAlg      = errors.New("auth: unexpected signing algorithm")
	ErrBadSig      = errors.New("auth: signature verification failed")
	ErrExpired     = errors.New("auth: token expired")
	ErrNotYetValid = errors.New("auth: token not yet valid")
)

type header struct {
	Alg string `json:"alg"`
	Typ string `json:"typ"`
}

// Verifier holds the verification secret and clock leeway. It is safe for
// concurrent use (it is immutable after construction).
type Verifier struct {
	secret []byte
	leeway time.Duration
}

// NewVerifier builds a verifier for HS256 tokens.
func NewVerifier(secret string, leeway time.Duration) *Verifier {
	return &Verifier{secret: []byte(secret), leeway: leeway}
}

// Verify parses and cryptographically verifies an HS256 token, then checks the
// exp/nbf time bounds with the configured leeway. It returns the claims on
// success.
//
// Security notes:
//   - The "alg" header is checked against HS256 explicitly. This blocks the
//     classic "alg: none" forgery and the RS256->HS256 key-confusion attack.
//   - The signature comparison uses hmac.Equal (constant time) to avoid a
//     timing side channel.
func (v *Verifier) Verify(token string, now time.Time) (*Claims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return nil, ErrMalformed
	}
	rawHeader, rawPayload, rawSig := parts[0], parts[1], parts[2]

	hb, err := base64.RawURLEncoding.DecodeString(rawHeader)
	if err != nil {
		return nil, fmt.Errorf("%w: header b64", ErrMalformed)
	}
	var h header
	if err := json.Unmarshal(hb, &h); err != nil {
		return nil, fmt.Errorf("%w: header json", ErrMalformed)
	}
	if !strings.EqualFold(h.Alg, "HS256") {
		return nil, ErrBadAlg
	}

	sig, err := base64.RawURLEncoding.DecodeString(rawSig)
	if err != nil {
		return nil, fmt.Errorf("%w: sig b64", ErrMalformed)
	}

	mac := hmac.New(sha256.New, v.secret)
	// The signing input is the ASCII bytes "header.payload" (RFC 7515).
	mac.Write([]byte(rawHeader))
	mac.Write([]byte{'.'})
	mac.Write([]byte(rawPayload))
	expected := mac.Sum(nil)
	if !hmac.Equal(sig, expected) {
		return nil, ErrBadSig
	}

	pb, err := base64.RawURLEncoding.DecodeString(rawPayload)
	if err != nil {
		return nil, fmt.Errorf("%w: payload b64", ErrMalformed)
	}
	var c Claims
	if err := json.Unmarshal(pb, &c); err != nil {
		return nil, fmt.Errorf("%w: payload json", ErrMalformed)
	}

	if c.ExpiresAt != 0 && now.Add(-v.leeway).Unix() >= c.ExpiresAt {
		return nil, ErrExpired
	}
	if c.NotBefore != 0 && now.Add(v.leeway).Unix() < c.NotBefore {
		return nil, ErrNotYetValid
	}
	return &c, nil
}

// Sign mints an HS256 token. It exists so the publisher/loadgen/tests can create
// valid tokens without pulling in a JWT dependency; production tokens are minted
// by your real auth service.
func Sign(secret string, c Claims) (string, error) {
	hb, _ := json.Marshal(header{Alg: "HS256", Typ: "JWT"})
	pb, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	seg := base64.RawURLEncoding.EncodeToString(hb) + "." + base64.RawURLEncoding.EncodeToString(pb)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(seg))
	return seg + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}
