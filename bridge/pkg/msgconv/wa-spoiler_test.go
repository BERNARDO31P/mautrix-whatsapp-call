package msgconv

import (
	"strings"
	"testing"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"
	"maunium.net/go/mautrix/event"
)

func TestConvertSpoilerTextUsesSafeFallback(t *testing.T) {
	part, _ := convertSpoilerMessage(&waE2E.Message{Conversation: proto.String("secret <tag>")})
	if part.Content.MsgType != event.MsgText || part.Content.Format != event.FormatHTML || part.Content.Body != spoilerFallback || !strings.Contains(part.Content.FormattedBody, "secret &lt;tag&gt;") {
		t.Fatal("spoiler text lost its protected presentation")
	}
	if len(part.Extra) != 0 || len(part.Content.BeeperLinkPreviews) != 0 {
		t.Fatal("spoiler should not expose extra content or link previews")
	}
}

func TestConvertSpoilerMediaDoesNotExposeAttachment(t *testing.T) {
	part, _ := convertSpoilerMessage(&waE2E.Message{ImageMessage: &waE2E.ImageMessage{Caption: proto.String("secret caption")}})
	if part.Content.MsgType != event.MsgNotice || strings.Contains(part.Content.Body, "secret caption") || part.Content.URL != "" || part.Content.File != nil || len(part.Extra) != 0 {
		t.Fatal("unsupported spoiler media should only produce a notice")
	}
}
