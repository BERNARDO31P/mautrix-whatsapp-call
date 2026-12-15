package connector

import (
	"context"
	"strings"
	"testing"

	"maunium.net/go/mautrix/bridgev2"
)

// Foreground call ownership must be checked before background sync accesses
// the client, even when the login has no connected client.
func TestRTCForegroundLoginRejectsBackgroundSync(t *testing.T) {
	wa := &WhatsAppClient{callingAttachment: callingAttachment{rtcForegroundCalls: true}}
	err := wa.ConnectBackground(context.Background(), nil)
	if err == nil || !strings.Contains(err.Error(), "foreground calling login") {
		t.Fatalf("expected foreground ownership refusal, got %v", err)
	}
	if wa.offlineSyncWaiter.Load() != nil {
		t.Fatal("background sync installed a waiter on a foreground login")
	}
}

func TestRTCNonForegroundLoginKeepsOriginalNotLoggedInResult(t *testing.T) {
	wa := &WhatsAppClient{}
	if err := wa.ConnectBackground(context.Background(), nil); err != bridgev2.ErrNotLoggedIn {
		t.Fatalf("expected original not-logged-in result, got %v", err)
	}
}
