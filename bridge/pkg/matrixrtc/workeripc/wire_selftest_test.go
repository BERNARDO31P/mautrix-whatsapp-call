package workeripc

import (
	"context"
	"errors"
	"testing"
)

func TestCompiledWorkerWireCheckPreservesDisabledHealthAndBoundedAdmission(t *testing.T) {
	if e := WireSelfTest(context.Background()); e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if e := WireSelfTest(ctx); !errors.Is(e, ErrWorkerWireSelfTest) {
		t.Fatal("a canceled proof was accepted:", e)
	}
}
