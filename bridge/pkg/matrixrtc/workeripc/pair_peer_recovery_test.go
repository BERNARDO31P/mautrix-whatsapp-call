//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

func TestPeerReappearanceWaitsOnlyForAuthenticatedAbsence(t *testing.T) {
	for _, c := range []struct {
		name  string
		first error
		stale bool
		want  bool
		calls int
	}{
		{"exact-peer-returns", sfuroom.ErrPeerAbsent, false, true, 2},
		{"malformed-manifest", sfuroom.ErrPeerManifest, false, false, 1},
		{"admission-revoked", sfuroom.ErrPeerAbsent, true, false, 1},
		{"empty-sid-is-not-a-peer", nil, false, false, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()
			count := 0
			p := peerReappearance{current: func() bool { return !c.stale || count == 0 }, observe: func() (sfuroom.PeerManifest, error) {
				count++
				if count == 1 {
					return sfuroom.PeerManifest{}, c.first
				}
				return sfuroom.PeerManifest{ParticipantSID: "fresh-pinned-participant"}, nil
			}}
			got, err := p.wait(ctx)
			if c.want && (err != nil || got.ParticipantSID != "fresh-pinned-participant") || !c.want && !errors.Is(err, ErrUnverifiedPickup) || count != c.calls {
				t.Fatalf("manifest %q, error %v, observations %d", got.ParticipantSID, err, count)
			}
		})
	}
}
