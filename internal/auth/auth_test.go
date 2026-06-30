package auth

import (
	"encoding/base64"
	"strings"
	"testing"
	"time"
)

func TestSignVerifyRoundTrip(t *testing.T) {
	const secret = "super-secret"
	v := NewVerifier(secret, 30*time.Second)
	now := time.Unix(1_700_000_000, 0)

	tok, err := Sign(secret, Claims{Subject: "user-1", ExpiresAt: now.Add(time.Hour).Unix(), Tier: "pro"})
	if err != nil {
		t.Fatal(err)
	}
	c, err := v.Verify(tok, now)
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	if c.Subject != "user-1" || c.Tier != "pro" {
		t.Fatalf("claims mismatch: %+v", c)
	}
}

func TestExpired(t *testing.T) {
	const secret = "s"
	v := NewVerifier(secret, 0)
	now := time.Unix(1_700_000_000, 0)
	tok, _ := Sign(secret, Claims{Subject: "u", ExpiresAt: now.Add(-time.Minute).Unix()})
	if _, err := v.Verify(tok, now); err != ErrExpired {
		t.Fatalf("want ErrExpired, got %v", err)
	}
}

func TestTamperedSignature(t *testing.T) {
	v := NewVerifier("s", 0)
	now := time.Unix(1_700_000_000, 0)
	tok, _ := Sign("s", Claims{Subject: "u", ExpiresAt: now.Add(time.Hour).Unix()})
	// Flip a character in the payload segment.
	parts := strings.Split(tok, ".")
	parts[1] = parts[1][:len(parts[1])-1] + "A"
	if _, err := v.Verify(strings.Join(parts, "."), now); err != ErrBadSig {
		t.Fatalf("want ErrBadSig, got %v", err)
	}
}

func TestRejectAlgNone(t *testing.T) {
	v := NewVerifier("s", 0)
	enc := base64.RawURLEncoding.EncodeToString
	// The classic forgery: alg=none with an empty signature segment.
	forged := enc([]byte(`{"alg":"none","typ":"JWT"}`)) + "." +
		enc([]byte(`{"sub":"hacker"}`)) + "."
	if _, err := v.Verify(forged, time.Unix(1_700_000_000, 0)); err != ErrBadAlg {
		t.Fatalf("want ErrBadAlg for alg=none, got %v", err)
	}
}

func TestMalformed(t *testing.T) {
	v := NewVerifier("s", 0)
	for _, bad := range []string{"", "a", "a.b", "a.b.c.d"} {
		if _, err := v.Verify(bad, time.Now()); err == nil {
			t.Fatalf("expected error for %q", bad)
		}
	}
}
