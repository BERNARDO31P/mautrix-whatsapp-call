package workeripc

import (
	"errors"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

func TestGroupIngressPreservesControlAndPerSourceGapUnderFullBurst(t *testing.T) {
	b := newGroupIngressBuffer()
	a := participantAudioForTest(t, testA)
	other := participantAudioForTest(t, testB)
	for range groupIngressCapacity - groupIngressControlReserve {
		if e := b.submit(a); e != nil {
			t.Fatal(e)
		}
	}
	if e := b.submit(a); e != nil {
		t.Fatal("ordinary overload killed the whole group:", e)
	}
	control := rtcwire.ParticipantEpochFrame(a.CallID, a.Generation, true)
	if e := b.submit(control); e != nil {
		t.Fatal("media filled the control reserve:", e)
	}
	drain := func() (rtcwire.Message, bool) {
		t.Helper()
		x := <-b.in
		m, keep, e := b.take(x)
		b.bytes.Add(-x.bytes)
		if e != nil {
			t.Fatal(e)
		}
		return m, keep
	}
	for range groupIngressCapacity - groupIngressControlReserve {
		if _, keep := drain(); keep {
			t.Fatal("stale prefix of overloaded source was still delivered")
		}
	}
	if m, keep := drain(); !keep || m.Type != control.Type || m.State != control.State {
		t.Fatal("ordered group barrier was lost")
	}
	if e := b.submit(other); e != nil {
		t.Fatal(e)
	}
	if m, keep := drain(); !keep || m.ParticipantSource.Discontinuity {
		t.Fatal("a different talker's stream was incorrectly reset")
	}
	if e := b.submit(a); e != nil {
		t.Fatal(e)
	}
	if m, keep := drain(); !keep || !m.ParticipantSource.Discontinuity || a.ParticipantSource.Discontinuity {
		t.Fatal("new packet did not tell the publisher to reset, or mutated the previous packet")
	}
	if b.bytes.Load() != 0 {
		t.Fatal("group media byte budget leaked after draining")
	}
}

func TestGroupIngressNeverDeliversAnOldFrameOrMalformedMedia(t *testing.T) {
	b := newGroupIngressBuffer()
	m := participantAudioForTest(t, testA)
	if e := b.submit(m); e != nil {
		t.Fatal(e)
	}
	f := <-b.in
	f.arrived = time.Now().Add(-2 * groupFrameBudget)
	if _, keep, e := b.take(f); keep || e != nil {
		t.Fatal("stale aggregate frame reached the independent media lane")
	}
	fake := m
	fake.ParticipantSource = nil
	if e := b.submit(fake); !errors.Is(e, ErrGatewayProtocol) {
		t.Fatal("unparseable provider payload entered the group queue:", e)
	}
}
