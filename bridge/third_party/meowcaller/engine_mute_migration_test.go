package meowcaller

import (
	"context"
	"errors"
	"testing"

	waBinary "go.mau.fi/whatsmeow/binary"
)

func TestMuteSignalFailureKeepsLocalGateClosed(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	failure := errors.New("fixture: ambiguous send failure")
	eng.sendCallNode = func(context.Context, waBinary.Node) error { return failure }
	if err := call.SetMuted(true); !errors.Is(err, failure) || !call.IsMuted() {
		t.Fatalf("failed mute: err=%v muted=%v", err, call.IsMuted())
	}
	if err := call.SetMuted(false); !errors.Is(err, failure) || !call.IsMuted() {
		t.Fatalf("failed unmute: err=%v muted=%v", err, call.IsMuted())
	}
	eng.sendCallNode = func(context.Context, waBinary.Node) error { return nil }
	if err := call.SetMuted(false); err != nil || call.IsMuted() {
		t.Fatalf("successful unmute: err=%v muted=%v", err, call.IsMuted())
	}
}

func TestStaleCallCannotAnnounceMuteForReplacement(t *testing.T) {
	eng, old := testEngineWithOutgoingCall()
	current := &Call{eng: eng, id: old.ID(), peer: peerJID(), phase: CallPhaseCalling}
	eng.calls[old.ID()] = &engineCall{
		call: current, direction: CallDirectionOutgoing, from: peerJID(), creator: creatorJID(), peerPreaccepted: true,
	}
	eng.sendCallNode = func(context.Context, waBinary.Node) error {
		t.Fatal("stale call submitted mute signalling for replacement")
		return nil
	}
	eng.markMediaFlowing(old.ID(), old)
	if eng.calls[old.ID()].mediaFlowing {
		t.Fatal("stale media loop marked replacement as flowing")
	}
	if err := old.SetMuted(true); err == nil {
		t.Fatal("stale mute succeeded")
	}
	if current.IsMuted() {
		t.Fatal("stale call changed replacement local microphone state")
	}
}
