package admission

import (
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
)

func (g *Gate) ownedRingLiveLocked(own Peer) bool {
	if g.dead || g.ringBlocked || !g.cfg.Incoming || g.view == nil ||
		!time.Now().Before(g.view.expires) || (g.cfg.Format == membership.MSC && !g.view.slotOpen) || len(g.view.primary) != 1 ||
		own.User != g.cfg.ControllerUser || own.Device != g.cfg.ControllerDevice || !g.onlyPinnedAlternate(own) {
		return false
	}
	r := g.view.primary[0]
	return r.peer == own && (r.kind == membership.Decrypted || g.cfg.Format == membership.RoomState && r.kind == membership.Claimed && r.peer.JoinMS != 0) && r.application == "m.call" && g.validRow(r)
}

// PinOwnedRing seals a one-time invitation's local-only authority. Once
// another RTC user appears or the owned join disappears, delayed workers
// can never send a ring from this gate, even if the room looks quiet again.
func (g *Gate) PinOwnedRing(own Peer, target string) (func() bool, error) {
	p, e := g.BeginOwnedRing(own, target)
	if e != nil {
		return nil, e
	}
	return p.Current, nil
}

func (g *Gate) BeginOwnedRing(own Peer, target string) (OwnedRingPermit, error) {
	if g == nil {
		return OwnedRingPermit{}, ErrNoLiveViews
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if target != g.cfg.RemoteUser || g.ringOwner.valid() || !g.ownedRingLiveLocked(own) {
		return OwnedRingPermit{}, ErrTopology
	}
	g.ringOwner = own
	return OwnedRingPermit{g, own, target, g.view.revision, time.Now()}, nil
}
