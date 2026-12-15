//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

func TestGoGroupUplinkOpensOnlyAfterPriorVideoStopOnWire(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	l, r := net.Pipe()
	defer l.Close()
	defer r.Close()
	_ = r.SetReadDeadline(time.Now().Add(time.Second))
	var now atomic.Bool
	u := &groupConnectedUplink{callID: "group", current: now.Load, open: make(chan struct{})}
	u.video.Store(&GoHumanVideo{})
	peer := rtcwire.NewPeer(l, l)
	if e := u.afterReady(ctx, peer); e == nil || u.opened.Load() {
		t.Fatal("transport may not open before authenticated READY")
	}
	now.Store(true)
	done := make(chan error, 1)
	go func() { done <- u.afterReady(ctx, peer) }()
	select {
	case <-u.open:
		t.Fatal("new media could race the old decoder's stop")
	default:
	}
	msg, e := rtcwire.Read(r)
	if e != nil || !msg.Group || msg.Type != "matrix_video_stop" || msg.CallID != "group" {
		t.Fatalf("unexpected first wire frame: %s, %v", msg.Type, e)
	}
	if e = <-done; e != nil {
		t.Fatal(e)
	}
	select {
	case <-u.open:
	default:
		t.Fatal("wire acknowledged retirement but replacement stayed gated")
	}
}

func TestGroupRecipientGridDeclinesAliasDeviceKeyAndKeepsExactAudience(t *testing.T) {
	proof := func(u string, n byte) admission.DeviceProof {
		return admission.DeviceProof{User: u, Device: "KEY", Confirmed: true, SigningKey: [32]byte{n}, IdentityKey: [32]byte{n + 1}}
	}
	human, ctl, child := proof("@caller:example.org", 2), proof("@control:example.org", 3), proof("@child:example.org", 4)
	got, e := selectedGroupRecipients(human, ctl, map[string]admission.DeviceProof{child.User: child})
	if e != nil || len(got) != 3 || got[0] != human || got[1] != child || got[2] != ctl {
		t.Fatalf("unstable/changed group key audience: %v", e)
	}
	alias := child
	alias.IdentityKey = human.IdentityKey
	if _, e = selectedGroupRecipients(human, ctl, map[string]admission.DeviceProof{alias.User: alias}); e == nil {
		t.Fatal("the same encryption key was linked to different approved devices")
	}
}

func TestIndependentGroupHumanRecoveryRetiresProviderAudioAndVideoBeforeResuming(t *testing.T) {
	for _, valid := range []bool{true, false} {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		l, r := net.Pipe()
		_ = r.SetReadDeadline(time.Now().Add(time.Second))
		u := &groupConnectedUplink{callID: "group"}
		old := &GoHumanVideo{}
		old.sequence.Store(62)
		u.video.Store(old)
		fresh := &GoHumanVideo{}
		answer := make(chan error, 1)
		go func() {
			sid, _, e := u.resumeHuman(ctx, rtcwire.NewPeer(l, l), groupHumanLanes{video: old}, func() bool { return true }, func() bool { return true },
				func() (sfuroom.PeerManifest, error) { return sfuroom.PeerManifest{ParticipantSID: "new-sid"}, nil },
				func(sid string) bool { return valid && sid == "new-sid" },
				func(seq uint64) (groupHumanLanes, error) {
					if seq != 62 {
						return groupHumanLanes{}, ErrIndependentGroupTransition
					}
					fresh.sequence.Store(seq)
					return groupHumanLanes{video: fresh}, nil
				}, nil)
			if valid && sid != "new-sid" {
				e = errors.Join(e, ErrIndependentGroupTransition)
			}
			answer <- e
		}()
		for _, kind := range []string{"matrix_audio_mute", "matrix_video_stop"} {
			msg, e := rtcwire.Read(r)
			if e != nil || msg.Type != kind || msg.CallID != "group" || (kind == "matrix_video_stop") != msg.Group {
				t.Errorf("wire control %q: %v", msg.Type, e)
			}
		}
		select {
		case e := <-answer:
			if valid && (e != nil || u.video.Load() != fresh || fresh.sequence.Load() != 62) ||
				!valid && (e == nil || u.video.Load() != old) {
				t.Errorf("invalid same-peer recovery cutover: %v", e)
			}
		case <-ctx.Done():
			t.Error(ctx.Err())
		}
		cancel()
		_ = l.Close()
		_ = r.Close()
	}
}

func TestIndependentGroupHumanOnlyRetriesAnExactPhysicalReappearance(t *testing.T) {
	old := sfuroom.PeerManifest{ParticipantSID: "same"}
	next := sfuroom.PeerManifest{ParticipantSID: "changed"}
	if groupRemoteNeedsReplacement("same", old, nil, ErrConnectedMedia) ||
		groupRemoteNeedsReplacement("same", next, sfuroom.ErrPeerManifest, sfuroom.ErrPeerAbsent) ||
		!groupRemoteNeedsReplacement("same", next, nil, ErrConnectedMedia) ||
		!groupRemoteNeedsReplacement("same", old, sfuroom.ErrPeerAbsent, ErrConnectedMedia) ||
		!groupRemoteNeedsReplacement("same", old, nil, sfuroom.ErrPeerAbsent) {
		t.Fatal("non-transport failure was retried, or physical retirement was ignored")
	}
}

func TestIndependentGroupControllerStopsOldProviderLanesBeforePhysicalRejoin(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	l, r := net.Pipe()
	defer l.Close()
	defer r.Close()
	_ = r.SetReadDeadline(time.Now().Add(time.Second))
	u := &groupConnectedUplink{callID: "group"}
	old := &GoHumanVideo{}
	old.sequence.Store(70)
	var restored atomic.Bool
	done := make(chan error, 1)
	go func() {
		_, _, err := u.resumeHuman(ctx, rtcwire.NewPeer(l, l), groupHumanLanes{video: old},
			func() bool { return true }, restored.Load,
			func() (sfuroom.PeerManifest, error) {
				if !restored.Load() {
					return sfuroom.PeerManifest{}, ErrIndependentGroupTransition
				}
				return sfuroom.PeerManifest{ParticipantSID: "same-human-new-sid"}, nil
			},
			func(sid string) bool { return restored.Load() && sid == "same-human-new-sid" },
			func(seq uint64) (groupHumanLanes, error) {
				if seq != 70 || !restored.Load() {
					return groupHumanLanes{}, ErrIndependentGroupTransition
				}
				return groupHumanLanes{video: &GoHumanVideo{}}, nil
			},
			func(context.Context) error { restored.Store(true); return nil })
		done <- err
	}()
	if msg, err := rtcwire.Read(r); err != nil || msg.Type != "matrix_audio_mute" || restored.Load() {
		t.Fatalf("rejoin raced ahead of old uplink retirement: %+v %v", msg, err)
	}
	if msg, err := rtcwire.Read(r); err != nil || msg.Type != "matrix_video_stop" || !msg.Group {
		t.Fatalf("old group video was not retired: %+v %v", msg, err)
	}
	select {
	case err := <-done:
		if err != nil || !restored.Load() {
			t.Fatal("exact old controller rejoin did not proceed after retirement", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
