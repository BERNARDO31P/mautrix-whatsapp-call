package connector

import (
	"context"
	"testing"

	"go.mau.fi/whatsmeow/types/events"
)

func TestCallingAttachmentRespectsIndependentHostOptions(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		config               Config
		background           bool
		tracking, foreground bool
	}{
		{name: "disabled"},
		{name: "notices alone", config: Config{CallStartNotices: true}},
		{name: "tracking alone", config: Config{CallEventTracking: true}, tracking: true},
		{name: "foreground", config: Config{ExperimentalWhatsAppVoIP: true}, tracking: true, foreground: true},
		{name: "background", config: Config{ExperimentalWhatsAppVoIP: true}, background: true, tracking: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newCallingAttachment(&tc.config, tc.background)
			if (a.callManager != nil) != tc.tracking || a.rtcForegroundCalls != tc.foreground ||
				(a.checkBackgroundCallingOwnership() != nil) != tc.foreground || a.voipClient != nil {
				t.Fatal("calling attachment claimed an unauthorized host session")
			}
		})
	}
}

func TestCallingAttachmentLeavesMessagingEventsToHost(t *testing.T) {
	// Call events are consumed successfully even if optional tracking and
	// notices are disabled. This is independent of normal message dispatch.
	wa := &WhatsAppClient{Main: &WhatsAppConnector{}}
	for _, evt := range []any{
		&events.CallOffer{}, &events.CallOfferNotice{}, &events.CallTerminate{},
		&events.CallReject{}, &events.CallAccept{}, &events.CallPreAccept{},
		&events.CallTransport{}, &events.CallRelayLatency{}, &events.UnknownCallEvent{},
	} {
		if !wa.handleWhatsAppCallingEvent(context.Background(), evt) {
			t.Fatalf("call event %T escaped optional adapter", evt)
		}
	}
	for _, evt := range []any{&events.Connected{}, &events.Disconnected{}, &events.PrivacySettings{}, &events.Message{}, &events.Receipt{}} {
		if wa.handleWhatsAppCallingEvent(context.Background(), evt) {
			t.Fatalf("messaging or shared lifecycle event %T was consumed by optional adapter", evt)
		}
	}
}
