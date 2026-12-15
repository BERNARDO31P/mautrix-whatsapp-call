package meowcaller

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRelayConsentTransactions(t *testing.T) {
	var s relayConsentTransactions
	now := time.Unix(100, 0)
	first := [12]byte{1}
	if s.consume(first, 0, now) {
		t.Fatal("unsolicited pong")
	}
	s.remember(first, 0, now)
	if s.consume([12]byte{2}, 0, now) || s.consume(first, 0, now.Add(-time.Second)) {
		t.Fatal("mismatched pong")
	}
	if !s.consume(first, 0, now.Add(time.Second)) || s.consume(first, 0, now.Add(time.Second)) {
		t.Fatal("missing or duplicate pong")
	}
	s.remember(first, 0, now)
	if !s.consume(first, 0, now.Add(relayConsentWindow-time.Nanosecond)) {
		t.Fatal("pong rejected before expiration")
	}
	s.remember(first, 0, now)
	if s.consume(first, 0, now.Add(relayConsentWindow)) {
		t.Fatal("expired pong")
	}
	for i := 0; i < relayConsentCapacity; i++ {
		s.remember([12]byte{byte(i + 2)}, 0, now)
	}
	if s.consume(first, 0, now) {
		t.Fatal("oldest transaction was not evicted")
	}
	for i := 0; i < relayConsentCapacity; i++ {
		if !s.consume([12]byte{byte(i + 2)}, 0, now) {
			t.Fatalf("retained transaction %d missing", i+2)
		}
	}
}

func TestRelayConsentConcurrentConsumption(t *testing.T) {
	var s relayConsentTransactions
	now := time.Unix(100, 0)
	id := [12]byte{7}
	s.remember(id, 0, now)
	var accepted atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if s.consume(id, 0, now) {
				accepted.Add(1)
			}
		}()
	}
	wg.Wait()
	if accepted.Load() != 1 {
		t.Fatalf("accepted %d replies", accepted.Load())
	}
}

func TestRelayConsentTransactionsAreGenerationBound(t *testing.T) {
	var s relayConsentTransactions
	now := time.Unix(100, 0)
	id := [12]byte{9}
	s.remember(id, 2, now)
	if s.consume(id, 1, now) || s.consume(id, 3, now) {
		t.Fatal("consent transaction matched another generation")
	}
	if !s.consume(id, 2, now) || s.consume(id, 2, now) {
		t.Fatal("current transaction was not consumed exactly once")
	}
}
