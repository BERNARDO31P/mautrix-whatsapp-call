package workeripc

import (
	"context"
	"io"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

func TestGroupReplacementPreservesControlsWithoutCarryingTracks(t *testing.T) {
	ctx := context.Background()
	var mutes []*muteProbe
	f := ghostPublisherFactories{
		audio: func(ghostAudioSpec) (groupMic, error) { t.Fatal("retired audio was recreated"); return nil, nil },
		video: func(ghostVideoSpec) (groupCamera, error) { t.Fatal("retired video was recreated"); return nil, nil },
		mute: func(ok func() bool) (io.Closer, error) {
			m := &muteProbe{current: ok}
			mutes = append(mutes, m)
			return m, nil
		},
		request: func(context.Context, rtcwire.Message, func() bool) error { return nil },
	}
	guard := func() bool { return true }
	cfg := ghostPublisherConfig{CallID: "call-group", Ghost: testA.GhostMXID, Generation: testGroupEpoch,
		Sources: []rtcwire.ParticipantBinding{testA}, Current: guard}
	newPublisher := func(cfg ghostPublisherConfig) *ghostPublisher {
		g, err := newGhostPublisher(ctx, cfg, f)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = g.Close() })
		return g
	}
	old := newPublisher(cfg)
	for _, control := range []struct {
		n    int
		role uint64
	}{{1, 0}, {3, 0}, {5, 8}} {
		m := groupProbe("whatsapp_participant_state", testA)
		m.State, m.Timestamp = control.n, control.role
		if err := old.HandleGroupFrame(ctx, m, guard); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := old.retiredControls(); err == nil {
		t.Fatal("captured state from a live publisher")
	}
	id := groupSourceID{testA.ParticipantID, testA.Device}
	old.source[id].headerSSRC = 12
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	snapshot, err := old.retiredControls()
	if err != nil {
		t.Fatal(err)
	}
	wrong := cfg
	wrong.Generation++
	if err := newPublisher(wrong).restoreControls(snapshot); err == nil {
		t.Fatal("copied controls into another provider generation")
	}
	next := newPublisher(cfg)
	if err := next.restoreControls(snapshot); err != nil {
		t.Fatal(err)
	}
	state := next.source[id]
	if !state.micKnown || !state.muted || !state.cameraOff || !state.screen || state.role != 8 ||
		state.headerSSRC != 0 || next.microphone != nil || next.camera != nil || len(mutes) != 2 ||
		!mutes[0].closed || !mutes[1].current() {
		t.Fatal("replacement did not retain exact controls, or copied media state")
	}
}

func TestGroupControlJournalCannotStoreAControlFromAnotherBinding(t *testing.T) {
	key := groupSourceID{testA.ParticipantID, testA.Device}
	j := groupControlJournal{state: retiredGroupControls{sources: map[groupSourceID]groupPublisherControls{
		key: {binding: testA},
	}}}
	wrong := groupPublisherControls{binding: testB, micKnown: true, muted: true}
	if j.record(key, wrong) || j.record(groupSourceID{testB.ParticipantID, testB.Device}, wrong) || j.state.sources[key].micKnown {
		t.Fatal("unapproved group source changed the control journal")
	}
}
