package meowcaller

import (
	"testing"
)

type failingCleanupAudioSink struct{}

func (failingCleanupAudioSink) WriteFrame([]float32) error { return nil }
func (failingCleanupAudioSink) Close() error               { panic("synthetic sink cleanup failure") }

func TestTerminalSinkAndStateCallbackFailuresDoNotSkipEnd(t *testing.T) {
	engine, call := testEngineWithOutgoingCall()
	call.sink = failingCleanupAudioSink{}
	var sequence []string
	call.OnStateChange(func(phase CallPhase) {
		if phase != CallPhaseEnded {
			t.Errorf("phase = %v", phase)
		}
		sequence = append(sequence, "state")
		panic("synthetic state observer failure")
	})
	call.OnEnd(func(reason string) { sequence = append(sequence, reason) })

	// Keep this fixture isolated on the baseline even if cleanup still
	// lets an application panic escape.
	var escaped any
	func() {
		defer func() { escaped = recover() }()
		engine.finishCallIfCurrent(call, "peer-ended")
	}()
	if escaped != nil || len(sequence) != 2 || sequence[0] != "state" || sequence[1] != "peer-ended" {
		t.Fatalf("application cleanup interrupted terminal notification: escaped=%t sequence=%v", escaped != nil, sequence)
	}
	if call.State() != CallPhaseEnded || engine.lookup(call.ID()) != nil {
		t.Fatal("failed callback resurrected the retired owner")
	}
	late := ""
	call.OnEnd(func(reason string) { late = reason })
	if late != "peer-ended" {
		t.Fatal("late observer did not get the terminal reason")
	}
}
