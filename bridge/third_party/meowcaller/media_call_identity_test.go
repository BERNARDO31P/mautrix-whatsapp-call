package meowcaller

import (
	"context"
	"errors"
	"testing"
)

func TestMediaCallIdentity(t *testing.T) {
	first, second := &Call{}, &Call{}
	e := &engine{calls: map[string]*engineCall{"id": {call: first}}}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.mediaCallLocked("id", first) == nil || e.mediaCallLocked("id", nil) != nil || e.mediaCallLocked("missing", first) != nil {
		t.Fatal("incorrect initial registry match")
	}
	replacement := &engineCall{call: second}
	e.calls["id"] = replacement
	if e.mediaCallLocked("id", first) != nil || e.mediaCallLocked("id", second) != replacement {
		t.Fatal("stale media loop matched replacement")
	}
	delete(e.calls, "id")
	if e.mediaCallLocked("id", second) != nil {
		t.Fatal("removed call matched")
	}
}

func TestPublishMediaSendersAtReconciledSnapshot(t *testing.T) {
	ctx := context.Background()
	call := &Call{phase: CallPhaseConnecting}
	oldSnapshot, newSnapshot := &groupCallUpdate{}, &groupCallUpdate{}
	owner := &engineCall{call: call, group: true, groupUpdate: newSnapshot, localVideo: true, videoGate: true}
	e := &engine{calls: map[string]*engineCall{"id": owner}}
	video, app := &videoSender{}, &appDataSender{}
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.publishMediaSendersLocked(ctx, "id", owner, oldSnapshot, video, app); !errors.Is(err, errGroupRelaySnapshotSuperseded) {
		t.Fatalf("superseded startup returned %v", err)
	}
	if owner.videoTx != nil || owner.appDataTx != nil {
		t.Fatal("superseded startup published senders")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := e.publishMediaSendersLocked(cancelled, "id", owner, newSnapshot, video, app); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled startup returned %v", err)
	}
	if owner.videoTx != nil || owner.appDataTx != nil {
		t.Fatal("cancelled startup published senders")
	}
	if err := e.publishMediaSendersLocked(ctx, "id", owner, nil, video, app); !errors.Is(err, errGroupRelaySnapshotSuperseded) {
		t.Fatalf("direct startup after group promotion returned %v", err)
	}
	if err := e.publishMediaSendersLocked(ctx, "id", owner, newSnapshot, video, app); err != nil {
		t.Fatal(err)
	}
	if owner.videoTx != video || owner.appDataTx != app || !video.active || !video.sendGated {
		t.Fatal("publication did not preserve current camera state and both sender identities")
	}
	if err := e.publishMediaSendersLocked(ctx, "id", owner, newSnapshot, &videoSender{}, &appDataSender{}); err == nil {
		t.Fatal("duplicate publication succeeded")
	}
	if owner.videoTx != video || owner.appDataTx != app {
		t.Fatal("duplicate publication replaced live senders")
	}
	e.withdrawMediaSendersLocked("id", owner, &videoSender{}, &appDataSender{})
	if owner.videoTx != video || owner.appDataTx != app {
		t.Fatal("unpublished candidates withdrew live senders")
	}
	e.withdrawMediaSendersLocked("id", owner, video, app)
	if owner.videoTx != nil || owner.appDataTx != nil {
		t.Fatal("owned senders were not withdrawn")
	}
}

func TestMediaSenderPublicationRejectsReplacedOwner(t *testing.T) {
	old := &engineCall{call: &Call{phase: CallPhaseConnecting}}
	replacement := &engineCall{call: &Call{phase: CallPhaseConnecting}, localVideo: true}
	e := &engine{calls: map[string]*engineCall{"id": replacement}}
	video, app := &videoSender{}, &appDataSender{}
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.publishMediaSendersLocked(context.Background(), "id", old, nil, video, app); err == nil {
		t.Fatal("retired owner published senders")
	}
	if err := e.publishMediaSendersLocked(context.Background(), "id", replacement, nil, video, app); err != nil {
		t.Fatal(err)
	}
	e.withdrawMediaSendersLocked("id", old, video, app)
	if replacement.videoTx != video || replacement.appDataTx != app || !video.active || video.sendGated {
		t.Fatal("retired owner disturbed replacement direct-call senders")
	}
}
