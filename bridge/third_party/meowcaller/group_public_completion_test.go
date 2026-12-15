package meowcaller

import "testing"

func TestPublicGroupCompletionPreservesCommittedMedia(t *testing.T) {
	current, offered := completionFixture()
	state, update := groupCallStateFromUpdate(current), groupCallStateFromUpdate(offered)
	state.Participants[0].Devices[0].Media.Microphone = "muted"
	update.Participants[0].Devices[0].PID = 9
	update.Participants[0].Devices[0].Media.Microphone = "unmuted"
	update.RekeyRequested = true
	got, ok := completePublicGroupState(state, update)
	if !ok || !got.RekeyRequested || got.Participants[0].Devices[0].PID != 1 || got.Participants[0].Devices[0].Media.Microphone != "muted" || !got.Participants[1].Devices[0].HasPID || got.Participants[1].Devices[0].PID != 2 {
		t.Fatalf("unexpected completed state: %+v", got)
	}
	if _, ok := completePublicGroupState(got, state); ok {
		t.Fatal("old equal snapshot changed state")
	}
	if state.Participants[1].Devices[0].HasPID {
		t.Fatal("completion mutated original state")
	}
}
