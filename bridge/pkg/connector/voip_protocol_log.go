package connector

import (
	"errors"
	"slices"

	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// The pinned provider logger formats decoded call stanzas with their raw
// nested relay credentials. Redact those arguments, not the message or level:
// timings and parser failures are useful without exposing keys and tokens.
type rtcProtocolLogger struct{ waLog.Logger }

func (l rtcProtocolLogger) Sub(module string) waLog.Logger {
	return rtcProtocolLogger{l.Logger.Sub(module)}
}

const (
	rtcRedactedProtocolNode = "<WhatsApp call payload redacted>"
	rtcRedactedDecodeFrame  = "WhatsApp frame payload omitted after decoding failure"
)

func isSensitiveRTCTag(node *waBinary.Node) bool {
	if node == nil {
		return false
	}
	if _, hasCallID := node.Attrs["call-id"]; hasCallID {
		return true
	}
	switch node.Tag {
	case "call", "link_create", "link_query", "link_join", "waiting_room", "waiting_room_update", "enc_rekey":
		return true
	case "ack":
		if class, _ := node.Attrs["class"].(string); class == "call" {
			return true
		}
		switch typ, _ := node.Attrs["type"].(string); typ {
		case "link_create", "link_query", "link_join":
			return true
		}
	}
	return false
}

func sensitiveRTCLogNode(node *waBinary.Node) bool {
	if node == nil {
		return false
	}
	if isSensitiveRTCTag(node) {
		return true
	}
	switch node.Tag {
	case "ack", "iq", "notification", "error":
		// Call-link replies can include another wrapper; do not inspect
		// ordinary encrypted message trees. A very large call-capable
		// envelope gets a generic diagnostic instead of raw logging.
		remaining := 128
		return sensitiveRTCEnvelope(node, 0, &remaining)
	default:
		return false
	}
}

func sensitiveRTCEnvelope(node *waBinary.Node, depth int, remaining *int) bool {
	if *remaining <= 0 || depth >= 16 || isSensitiveRTCTag(node) {
		return true
	}
	*remaining = *remaining - 1
	children := node.GetChildren()
	for i := range children {
		if sensitiveRTCEnvelope(&children[i], depth+1, remaining) {
			return true
		}
	}
	return false
}

func sensitiveRTCLogArg(arg any) bool {
	switch value := arg.(type) {
	case waBinary.Node:
		return sensitiveRTCLogNode(&value)
	case *waBinary.Node:
		return sensitiveRTCLogNode(value)
	case error:
		var iq *whatsmeow.IQError
		return errors.As(value, &iq) && iq != nil &&
			(sensitiveRTCLogNode(iq.RawNode) || sensitiveRTCLogNode(iq.ErrorNode))
	default:
		return false
	}
}

func sanitizeRTCProtocolLog(format string, arguments []any) (string, []any) {
	// Used by the pinned receive path when decompression or parsing fails.
	// These are decrypted transport bytes and cannot be safely classified.
	if format == "Errored frame hex: %s" {
		return rtcRedactedDecodeFrame, nil
	}
	sanitized := arguments
	changed := false
	for i, arg := range arguments {
		if sensitiveRTCLogArg(arg) {
			if !changed {
				sanitized = slices.Clone(arguments)
				changed = true
			}
			sanitized[i] = rtcRedactedProtocolNode
		}
	}
	return format, sanitized
}

func (l rtcProtocolLogger) Debugf(format string, args ...any) {
	format, args = sanitizeRTCProtocolLog(format, args)
	l.Logger.Debugf(format, args...)
}
func (l rtcProtocolLogger) Infof(format string, args ...any) {
	format, args = sanitizeRTCProtocolLog(format, args)
	l.Logger.Infof(format, args...)
}
func (l rtcProtocolLogger) Warnf(format string, args ...any) {
	format, args = sanitizeRTCProtocolLog(format, args)
	l.Logger.Warnf(format, args...)
}
func (l rtcProtocolLogger) Errorf(format string, args ...any) {
	format, args = sanitizeRTCProtocolLog(format, args)
	l.Logger.Errorf(format, args...)
}
