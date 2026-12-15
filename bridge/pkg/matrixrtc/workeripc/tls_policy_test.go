package workeripc

import (
	"context"
	"crypto/tls"
	"errors"
	"testing"
)

func TestDefaultTLSProviderPrefersHybridAndPreservesClassicalFallback(t *testing.T) {
	if e := CheckTLSDefaultPolicy(context.Background()); e != nil {
		t.Fatal(e)
	}
	if e := checkTLSDefaultPolicy(context.Background(), []tls.CurveID{tls.X25519}); !errors.Is(e, ErrTLSDefaultPolicy) {
		t.Fatal("classical-only client passed hybrid provider preflight", e)
	}
}
