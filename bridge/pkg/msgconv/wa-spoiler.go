package msgconv

import (
	"go.mau.fi/whatsmeow/proto/waE2E"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
)

// Do not pass unwrapped spoiler media to the ordinary media converter:
// clients without media-spoiler support could automatically display it.
// Text spoilers deliberately omit link previews and the original plain fallback.
func convertSpoilerMessage(msg *waE2E.Message) (*bridgev2.ConvertedMessagePart, *waE2E.ContextInfo) {
	content := &event.MessageEventContent{
		MsgType: event.MsgNotice,
		Body:    "You received a spoiler attachment or unsupported spoiler. Please view it on the WhatsApp app.",
	}
	var contextInfo *waE2E.ContextInfo
	switch {
	case msg.Conversation != nil || msg.ExtendedTextMessage != nil:
		text := msg.GetConversation()
		if extended := msg.GetExtendedTextMessage(); extended != nil {
			contextInfo = extended.GetContextInfo()
			if extended.GetText() != "" {
				text = extended.GetText()
			}
		}
		content.MsgType = event.MsgText
		content.Body = spoilerFallback
		content.Format = event.FormatHTML
		content.FormattedBody = formatSpoilerText(text)
	case msg.ImageMessage != nil:
		contextInfo = msg.ImageMessage.GetContextInfo()
	case msg.VideoMessage != nil:
		contextInfo = msg.VideoMessage.GetContextInfo()
	case msg.AudioMessage != nil:
		contextInfo = msg.AudioMessage.GetContextInfo()
	case msg.DocumentMessage != nil:
		contextInfo = msg.DocumentMessage.GetContextInfo()
	case msg.StickerMessage != nil:
		contextInfo = msg.StickerMessage.GetContextInfo()
	}
	return &bridgev2.ConvertedMessagePart{Type: event.EventMessage, Content: content}, contextInfo
}
