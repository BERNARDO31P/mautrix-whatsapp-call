package connector

import (
	"testing"

	"maunium.net/go/mautrix/bridgev2/networkid"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/wadb"
)

func TestHistoryCursorPreservesExactSameSecondBoundary(t *testing.T) {
	want := wadb.HistorySyncCursor{Timestamp: 42, SenderJID: "sender:2@lid", MessageID: "message=b"}
	got, legacy, err := parseHistoryCursor(formatHistoryCursor(want))
	if err != nil || legacy != nil || got == nil || *got != want {
		t.Fatalf("cursor round trip: %+v, %v, %v", got, legacy, err)
	}
	got, legacy, err = parseHistoryCursor("42")
	if err != nil || got != nil || legacy == nil || legacy.Unix() != 42 {
		t.Fatalf("legacy cursor: %+v, %v, %v", got, legacy, err)
	}
	if _, _, err = parseHistoryCursor(networkid.PaginationCursor("v1.invalid!")); err == nil {
		t.Fatal("invalid cursor was accepted")
	}
}

func TestHistoryCursorAcceptsExistingUpstreamOnDemandPosition(t *testing.T) {
	for _, cursor := range []networkid.PaginationCursor{"42:true:abc", "42:false:def"} {
		key, boundary, err := parseHistoryCursor(cursor)
		if key != nil || err != nil || boundary == nil || boundary.Unix() != 42 {
			t.Fatalf("upstream position %q: %+v, %v, %v", cursor, key, boundary, err)
		}
	}
	for _, cursor := range []networkid.PaginationCursor{"42:unknown:abc", "42:true:", "-42:false:def"} {
		if _, _, err := parseHistoryCursor(cursor); err == nil {
			t.Fatalf("invalid upstream cursor accepted: %q", cursor)
		}
	}
}
