package voipbridge

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

func TestParticipantRosterWaitsForSameTransactionCompletion(t *testing.T) {
	bus := NewMediaBus(2)
	defer bus.Close()
	a := ParticipantRosterDevice{Device: "a", ParticipantID: "id-a", PID: 1, HasPID: true}
	b := ParticipantRosterDevice{Device: "b", ParticipantID: "id-b"}
	bus.ReconcileParticipantRoster(7, 1, []ParticipantRosterDevice{a, b})
	bus.ReconcileParticipantEpoch(7, 7, true)
	_, _, _, changed, ok := bus.ParticipantRosterSnapshot()
	if ok || bus.participantEpochSnapshot().generation != 0 {
		t.Fatal("partial roster admitted")
	}
	if !bus.NeedsParticipantRoster(7, 2) || bus.NeedsParticipantRoster(7, 1) {
		t.Fatal("incorrect revision gate")
	}
	key := ParticipantMediaKey{Device: "a", ParticipantID: "id-a", SSRC: 1}
	bus.PublishParticipantMedia(7, 7, 1, true, key, ParticipantMediaPacket{ClockRate: 16000, PCM: []float32{0.5}})
	if _, err := bus.SubscribeParticipantMedia(key); err == nil {
		t.Fatal("partial roster opened media")
	}
	b.PID, b.HasPID = 2, true
	bus.ReconcileParticipantRoster(7, 2, []ParticipantRosterDevice{a, b})
	generation, revision, devices, _, ok := bus.ParticipantRosterSnapshot()
	if !ok || generation != uint64(7)<<32|7 || len(devices) != 2 {
		t.Fatal("complete roster not admitted")
	}
	select {
	case <-changed:
	default:
		t.Fatal("completion did not notify observers")
	}
	if !bus.ParticipantRosterCurrent(generation, revision) {
		t.Fatal("new scope invalid")
	}
	bus.ReconcileParticipantRoster(7, 1, []ParticipantRosterDevice{a})
	bus.ReconcileParticipantRoster(7, 3, []ParticipantRosterDevice{a})
	if !bus.ParticipantRosterCurrent(generation, revision) || bus.NeedsParticipantRoster(7, 4) {
		t.Fatal("sealed scope changed")
	}
	bus.ReconcileParticipantRoster(8, 4, []ParticipantRosterDevice{a})
	if bus.ParticipantRosterCurrent(generation, revision) {
		t.Fatal("old scope survived new transaction")
	}
	if bus.participantEpochSnapshot().generation != 0 {
		t.Fatal("new roster admitted without matching epoch")
	}
}

func TestParticipantPendingRosterRejectsNonMonotonicChanges(t *testing.T) {
	a := ParticipantRosterDevice{Device: "a", ParticipantID: "id-a", PID: 1, HasPID: true}
	b := ParticipantRosterDevice{Device: "b", ParticipantID: "id-b"}
	for _, tc := range []struct {
		name   string
		change func([]ParticipantRosterDevice) []ParticipantRosterDevice
	}{
		{"removed device", func(r []ParticipantRosterDevice) []ParticipantRosterDevice { return r[:1] }},
		{"added device", func(r []ParticipantRosterDevice) []ParticipantRosterDevice {
			return append(r, ParticipantRosterDevice{Device: "c", ParticipantID: "id-c", PID: 3, HasPID: true})
		}},
		{"changed identity", func(r []ParticipantRosterDevice) []ParticipantRosterDevice { r[1].ParticipantID = "other"; return r }},
		{"changed PID", func(r []ParticipantRosterDevice) []ParticipantRosterDevice { r[0].PID = 5; return r }},
		{"lost PID", func(r []ParticipantRosterDevice) []ParticipantRosterDevice { r[0].HasPID = false; return r }},
		{"duplicate PID", func(r []ParticipantRosterDevice) []ParticipantRosterDevice { r[1].PID = 1; return r }},
		{"duplicate identity", func(r []ParticipantRosterDevice) []ParticipantRosterDevice {
			r[1].ParticipantID = r[0].ParticipantID
			return r
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bus := NewMediaBus(1)
			defer bus.Close()
			bus.ReconcileParticipantRoster(4, 1, []ParticipantRosterDevice{a, b})
			bus.ReconcileParticipantEpoch(4, 4, true)
			completed := b
			completed.PID, completed.HasPID = 2, true
			bus.ReconcileParticipantRoster(4, 2, tc.change([]ParticipantRosterDevice{a, completed}))
			if _, _, _, _, ok := bus.ParticipantRosterSnapshot(); ok {
				t.Fatal("invalid roster admitted")
			}
			bus.ReconcileParticipantRoster(4, 3, []ParticipantRosterDevice{a, completed})
			if _, _, _, _, ok := bus.ParticipantRosterSnapshot(); ok {
				t.Fatal("invalid transaction resurrected")
			}
			bus.ReconcileParticipantRoster(5, 4, []ParticipantRosterDevice{a, completed})
			bus.ReconcileParticipantEpoch(5, 5, true)
			if _, _, _, _, ok := bus.ParticipantRosterSnapshot(); !ok {
				t.Fatal("new transaction failed to recover")
			}
		})
	}
}

func TestParticipantRosterCompletionAfterNewerSnapshotArrivesFirst(t *testing.T) {
	bus := NewMediaBus(1)
	defer bus.Close()
	a := ParticipantRosterDevice{Device: "a", ParticipantID: "id-a", PID: 1, HasPID: true}
	b := ParticipantRosterDevice{Device: "b", ParticipantID: "id-b", PID: 2, HasPID: true}
	bus.ReconcileParticipantEpoch(3, 3, true)
	bus.ReconcileParticipantRoster(3, 2, []ParticipantRosterDevice{a, b})
	b.HasPID = false
	bus.ReconcileParticipantRoster(3, 1, []ParticipantRosterDevice{a, b})
	_, _, devices, _, ok := bus.ParticipantRosterSnapshot()
	if !ok || len(devices) != 2 {
		t.Fatal("late incomplete roster replaced completed roster")
	}
}

type participantEpochAtWrite struct {
	bytes.Buffer
	beforeWrite func()
}

func (w *participantEpochAtWrite) SetWriteDeadline(deadline time.Time) error {
	if !deadline.IsZero() && w.beforeWrite != nil {
		f := w.beforeWrite
		w.beforeWrite = nil
		f()
	}
	return nil
}

func TestParticipantRetirementFencesMediaAndStateAtWireWrite(t *testing.T) {
	for _, variant := range []string{"audio", "screen_share_state"} {
		t.Run(variant, func(t *testing.T) {
			bus := NewMediaBus(2)
			defer bus.Close()
			d := ParticipantRosterDevice{Device: "a", ParticipantID: "id-a", PID: 1, HasPID: true}
			bus.ReconcileParticipantRoster(7, 1, []ParticipantRosterDevice{d})
			bus.ReconcileParticipantEpoch(7, 6, true)
			generation, revision, _, _, _ := bus.ParticipantRosterSnapshot()
			pcm := make([]float32, AudioFrameSamples)
			pcm[0] = 0.25
			pkt := ParticipantMediaPacket{ClockRate: 16000, PCM: pcm}
			key := ParticipantMediaKey{Device: d.Device, ParticipantID: d.ParticipantID, SSRC: 9}
			bus.PublishParticipantMedia(7, 6, 1, true, key, pkt)
			track, err := bus.SubscribeParticipantMedia(key)
			if err != nil {
				t.Fatal(err)
			}
			w := &participantEpochAtWrite{}
			peer := rtcwire.NewPeer(w, w)
			transport, err := NewScopedParticipantTransport(bus, peer, "call", generation, revision)
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			send := func() error {
				if variant == "audio" {
					return transport.Send(ctx, key, track, pkt)
				}
				return transport.SendState(ctx, rtcwire.ParticipantBinding{
					Device: d.Device, ParticipantID: d.ParticipantID, GhostMXID: "@ghost:example.invalid",
				}, 5, 2)
			}
			if err := send(); err != nil {
				t.Fatal(err)
			}
			opened, err := peer.Read()
			if err != nil || opened.Type != "whatsapp_participant_epoch" || opened.Generation != generation || opened.State != 1 {
				t.Fatalf("scope did not open: %+v, %v", opened, err)
			}
			current, err := peer.Read()
			if err != nil || current.Generation != generation || w.Len() != 0 {
				t.Fatalf("current payload missing: %+v, %v", current, err)
			}
			w.beforeWrite = func() { bus.ReconcileParticipantEpoch(7, 7, true) }
			if err := send(); !errors.Is(err, ErrParticipantEpochRetired) || w.Len() != 0 {
				t.Fatalf("expired payload reached wire: error=%v, bytes=%d", err, w.Len())
			}
			if err := transport.RetireScope(ctx); err != nil {
				t.Fatalf("local expiry poisoned retirement barrier: %v", err)
			}
			retired, err := peer.Read()
			if err != nil || retired.Type != "whatsapp_participant_epoch" || retired.State != 0 || retired.Generation != generation || w.Len() != 0 {
				t.Fatalf("bad retirement barrier: %+v, %v", retired, err)
			}
		})
	}
}

func TestIndependentActivationDoesNotOpenRetiredEpochAtWireWrite(t *testing.T) {
	bus := NewMediaBus(2)
	defer bus.Close()
	bus.ReconcileParticipantRoster(7, 1, []ParticipantRosterDevice{{Device: "a", ParticipantID: "id-a", PID: 1, HasPID: true}})
	bus.ReconcileParticipantEpoch(7, 6, true)
	generation, revision, _, _, _ := bus.ParticipantRosterSnapshot()
	w := &participantEpochAtWrite{beforeWrite: func() { bus.ReconcileParticipantEpoch(7, 7, true) }}
	peer := rtcwire.NewPeer(w, w)
	transport, err := NewScopedParticipantTransport(bus, peer, "call", generation, revision)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := transport.Watch(ctx); !errors.Is(err, ErrParticipantEpochRetired) {
		t.Fatalf("opening an expired scope should report retirement, got %v", err)
	}
	if w.Len() != 0 {
		msg, err := peer.Read()
		t.Fatalf("expired activation escaped to wire: type=%s state=%d error=%v", msg.Type, msg.State, err)
	}
	if err := transport.RetireScope(ctx); err != nil {
		t.Fatal(err)
	}
	msg, err := peer.Read()
	if err != nil || msg.Type != "whatsapp_participant_epoch" || msg.State != 0 || msg.Generation != generation || w.Len() != 0 {
		t.Fatalf("worker did not get the sole terminal barrier: %+v %v", msg, err)
	}
	if err := transport.Watch(ctx); !errors.Is(err, ErrParticipantEpochRetired) || w.Len() != 0 {
		t.Fatal("retired transport reopened on new provider epoch")
	}
}
