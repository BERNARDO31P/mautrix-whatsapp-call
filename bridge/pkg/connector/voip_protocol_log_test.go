package connector

import (
	"fmt"

	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	waLog "go.mau.fi/whatsmeow/util/log"
	"strings"
	"testing"
	"time"
)

type rtcCaptureProtocolLogger struct{ lines *[]string }

func (l rtcCaptureProtocolLogger) Sub(string) waLog.Logger { return l }
func (l rtcCaptureProtocolLogger) Debugf(msg string, args ...any) {
	*l.lines = append(*l.lines, fmt.Sprintf(msg, args...))
}
func (l rtcCaptureProtocolLogger) Infof(msg string, args ...any)  { l.Debugf(msg, args...) }
func (l rtcCaptureProtocolLogger) Warnf(msg string, args ...any)  { l.Debugf(msg, args...) }
func (l rtcCaptureProtocolLogger) Errorf(msg string, args ...any) { l.Debugf(msg, args...) }

func TestRTCCallLinkRawLoggerRedaction(t *testing.T) {
	var lines []string
	l := rtcProtocolLogger{rtcCaptureProtocolLogger{&lines}}.Sub("Send")
	call := waBinary.Node{Tag: "call", Content: []waBinary.Node{{Tag: "link_query", Attrs: waBinary.Attrs{"token": "SecretToken"}}}}
	ack := waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"type": "link_create"}, Content: []waBinary.Node{{Tag: "link_create", Attrs: waBinary.Attrs{"token": "SecretToken"}}}}
	ordinary := waBinary.Node{Tag: "message", Attrs: waBinary.Attrs{"id": "OrdinaryMessage"}}
	l.Debugf("%s", &call)
	l.Warnf("%v", ack)
	l.Infof("%s", &ordinary)
	l.Errorf("unrelated %s", "diagnostic")
	if len(lines) != 4 || lines[0] != rtcRedactedProtocolNode || lines[1] != rtcRedactedProtocolNode || !strings.Contains(lines[2], "OrdinaryMessage") || lines[3] != "unrelated diagnostic" {
		t.Fatal(lines)
	}
}

func TestRTCSensitiveNestedReplyAndErrorAreRedacted(t *testing.T) {
	var lines []string
	l := rtcProtocolLogger{rtcCaptureProtocolLogger{&lines}}.Sub("Provider")
	iq := waBinary.Node{Tag: "iq", Content: []waBinary.Node{{Tag: "result", Content: []waBinary.Node{{
		Tag: "enc_rekey", Attrs: waBinary.Attrs{"value": "SyntheticEncryptedMaterial"},
	}}}}}
	err := fmt.Errorf("prepare response: %w", &whatsmeow.IQError{RawNode: &iq})
	l.Warnf("call setup failed after %d ms: %v", 132, err)
	l.Debugf("%s", &iq)
	l.Debugf("message ACK: %s", &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"class": "message", "id": "RegularMessage"}})
	if len(lines) != 3 || !strings.Contains(lines[0], "132 ms") ||
		strings.Contains(strings.Join(lines, "\n"), "Synthetic") ||
		!strings.Contains(lines[2], "RegularMessage") {
		t.Fatal("a nested call response leaked or ordinary log detail was suppressed")
	}
}

func TestRTCSensitiveSignalingLoggerPreservesTiming(t *testing.T) {
	var lines []string
	logger := rtcProtocolLogger{rtcCaptureProtocolLogger{&lines}}.Sub("Recv")
	relay := waBinary.Node{Tag: "relay", Content: []waBinary.Node{
		{Tag: "key", Content: "SyntheticRelaySecret"},
		{Tag: "hbh_key", Content: "SyntheticHBHSecret"},
		{Tag: "auth_token", Content: "SyntheticAuthSecret"},
	}}
	call := waBinary.Node{Tag: "call", Content: []waBinary.Node{{Tag: "offer", Content: []waBinary.Node{relay}}}}
	ack := waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"class": "call"}, Content: []waBinary.Node{relay}}
	logger.Warnf("Node handling took %s for %s", 617*time.Millisecond, &call)
	logger.Debugf("%s", ack)
	logger.Debugf("Errored frame hex: %s", "SyntheticUndecodedSecret")
	logger.Debugf("Intentional non-frame diagnostic: %s", "ordinary")
	all := strings.Join(lines, "\n")
	if strings.Contains(all, "Synthetic") {
		t.Fatal("call credentials or undecoded provider bytes leaked into the log")
	}
	if len(lines) != 4 || !strings.Contains(lines[0], "617ms") || !strings.Contains(lines[3], "ordinary") {
		t.Fatal("log sanitization hid unrelated diagnostics or call timing")
	}
}
