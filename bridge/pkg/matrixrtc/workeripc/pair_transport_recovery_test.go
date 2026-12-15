//go:build linux && goolm && livekit_pinned

package workeripc

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

func TestPairRecoveryKeepsExactReceiveNamespace(t *testing.T) {
	for _, primary := range []focus.Flow{focus.LegacyOpenID, focus.MSC4195} {
		other := focus.LegacyOpenID
		if primary == other {
			other = focus.MSC4195
		}
		target := focus.Target{Flow: other, URL: "https://matrix.example.invalid/livekit/jwt"}
		room := &sfuroom.Room{}
		lease := &focus.TokenLease{}
		sender := &sfuroom.Room{}
		r := &JoinedGoRoom{plan: PreparedRoomPlan{Membership: prepared.OwnedMembershipPlan{
			Target: focus.Target{Flow: primary},
		}}, receiveLinks: map[focus.Flow]peerReceiveLink{other: {target: target, room: room, lease: lease}}}
		r.primary.Store(&primaryTransport{room: sender})
		leg := r.recoveryPlan(other)
		if leg.sender.room != sender || leg.receiver.target != target || leg.receiver.room != room || leg.receiver.lease != lease {
			t.Fatal("independently pinned receive route was lost or changed")
		}
		if r.recoveryPlan(primary).primary != nil {
			t.Fatal("primary cannot retarget receiving, even if the alias is down")
		}
		r.receiveLinks[other] = peerReceiveLink{target: focus.Target{Flow: primary}, room: room, lease: lease}
		if r.recoveryPlan(other).primary != nil {
			t.Fatal("an alias cannot reconnect under another namespace")
		}
	}
}

func TestPairedTransportPlansDistinguishHealthyAndTerminalLegs(t *testing.T) {
	for _, c := range []struct {
		s, r pairTransportStatus
		two  bool
		want pairLegSet
	}{
		{pairInterrupted, pairTerminal, false, replaceSender},
		{pairHealthy, pairInterrupted, true, replaceReceiver},
		{pairInterrupted, pairHealthy, true, replaceSender},
		{pairInterrupted, pairInterrupted, true, replaceSender | replaceReceiver},
		{pairHealthy, pairHealthy, true, 0},
		{pairInterrupted, pairTerminal, true, 0},
		{pairTerminal, pairInterrupted, true, 0},
	} {
		if got := pairReplacementLegs(c.s, c.r, c.two); got != c.want {
			t.Fatalf("wrong legs for %+v: %v", c, got)
		}
	}
}

func TestPairStagesBothInterruptedTargetsBeforeSelectingEither(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()
	s := pairRecoveryTransport{room: &sfuroom.Room{}, target: focus.Target{Flow: focus.LegacyOpenID}}
	r := pairRecoveryTransport{room: &sfuroom.Room{}, target: focus.Target{Flow: focus.MSC4195}}
	newSender, newReceiver := &sfuroom.Room{}, &sfuroom.Room{}
	progress := make(chan focus.Flow, 2)
	release := make(chan struct{})
	out := make(chan error, 1)
	go func() {
		sender, receiver, err := stagePairedCandidates(ctx, pairReplacementPlan{sender: s, receiver: r, replace: replaceSender | replaceReceiver},
			func(ctx context.Context, exact pairRecoveryTransport) (pairedCandidate, error) {
				progress <- exact.target.Flow
				select {
				case <-release:
				case <-ctx.Done():
					return pairedCandidate{}, ctx.Err()
				}
				if exact == s {
					return pairedCandidate{newSender, &focus.TokenLease{}}, nil
				}
				if exact == r {
					return pairedCandidate{newReceiver, &focus.TokenLease{}}, nil
				}
				return pairedCandidate{}, ErrJoinedGoRoom
			})
		if err == nil && (sender.room != newSender || receiver.room != newReceiver) {
			err = ErrJoinedGoRoom
		}
		out <- err
	}()
	seen := make(map[focus.Flow]bool)
	for range 2 {
		select {
		case flow := <-progress:
			seen[flow] = true
		case <-ctx.Done():
			t.Fatal("expected both pinned attempts concurrently")
		}
	}
	if !seen[s.target.Flow] || !seen[r.target.Flow] {
		t.Fatal("the same namespace was dialed twice")
	}
	select {
	case <-out:
		t.Fatal("returned a candidate before both legs settled")
	default:
	}
	close(release)
	if err := <-out; err != nil {
		t.Fatal(err)
	}

	denied := errors.New("typed terminal decision")
	var done atomic.Bool
	a, b, err := stagePairedCandidates(ctx, pairReplacementPlan{sender: s, receiver: r, replace: replaceSender | replaceReceiver},
		func(ctx context.Context, exact pairRecoveryTransport) (pairedCandidate, error) {
			if exact == s {
				return pairedCandidate{}, denied
			}
			<-ctx.Done()
			done.Store(true)
			return pairedCandidate{}, ctx.Err()
		})
	if !errors.Is(err, denied) || !done.Load() || a.room != nil || b.room != nil {
		t.Fatal("terminal failure did not join and discard both candidates", err)
	}
}

func TestPairStageLeavesHealthyReceiveRoomUntouched(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	s, r := pairRecoveryTransport{room: &sfuroom.Room{}}, pairRecoveryTransport{room: &sfuroom.Room{}}
	var wrong atomic.Bool
	sender, receiver, err := stagePairedCandidates(ctx, pairReplacementPlan{sender: s, receiver: r, replace: replaceSender},
		func(_ context.Context, target pairRecoveryTransport) (pairedCandidate, error) {
			wrong.Store(target != s)
			return pairedCandidate{room: &sfuroom.Room{}, lease: &focus.TokenLease{}}, nil
		})
	if err != nil || wrong.Load() || sender.room == s.room || receiver.room != r.room || receiver.lease != nil {
		t.Fatal("changed the retained receive room", err)
	}
}
