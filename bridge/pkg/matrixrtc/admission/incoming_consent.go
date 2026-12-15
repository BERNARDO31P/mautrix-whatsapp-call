package admission

import (
	"encoding/json"
	"strings"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
)

const incomingNoticeLifetime = 90 * time.Second

// OwnedRingPermit is a one-shot invitation for the exact originally observed
// owned MSC member. The operator, wire or LiveKit cannot manufacture it.
type OwnedRingPermit struct {
	g        *Gate
	owner    Peer
	target   string
	revision uint64
	issued   time.Time
}

func (r OwnedRingPermit) Current() bool {
	if r.g == nil {
		return false
	}
	r.g.mu.Lock()
	defer r.g.mu.Unlock()
	return r.g.ownedRingLiveLocked(r.owner) && time.Since(r.issued) < incomingNoticeLifetime
}

// RingInvite ties a homeserver-acknowledged Matrix invite/notification to
// its sole locally owned participation and bounded receiving window.
type RingInvite struct {
	parent OwnedRingPermit
	event  string
}

func (r RingInvite) Event() string       { return r.event }
func (r RingInvite) Revision() uint64    { return r.parent.revision }
func (r RingInvite) IssuedAt() time.Time { return r.parent.issued }
func (r RingInvite) Current() bool {
	g := r.parent.g
	if g == nil || r.event == "" {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return r.currentLocked()
}
func (r RingInvite) currentLocked() bool {
	g := r.parent.g
	if g.dead || g.view == nil || g.ringEvent != r.event || !time.Now().Before(g.view.expires) ||
		time.Since(r.parent.issued) >= incomingNoticeLifetime || (g.cfg.Format == membership.MSC && !g.view.slotOpen) {
		return false
	}
	for _, candidate := range g.view.primary {
		if candidate.peer == r.parent.owner && g.inviteDeviceKind(candidate) && g.validRow(candidate) {
			return true
		}
	}
	return false
}

// Acknowledge records the exact event returned by the authenticated send.
// The recipient may already have acted during the response; being no
// longer alone is not a reason to forget an acknowledged invitation.
func (r OwnedRingPermit) Acknowledge(event string) (RingInvite, error) {
	g := r.g
	if g == nil || !strings.HasPrefix(event, "$") || len(event) > 512 {
		return RingInvite{}, ErrTopology
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.dead || g.view == nil || g.ringEvent != "" || g.ringOwner != r.owner || (g.cfg.Format == membership.MSC && !g.view.slotOpen) ||
		!time.Now().Before(g.view.expires) || time.Since(r.issued) >= incomingNoticeLifetime {
		return RingInvite{}, ErrNoLiveViews
	}
	g.ringEvent = event
	result := RingInvite{r, event}
	if !result.currentLocked() {
		g.ringEvent = ""
		return RingInvite{}, ErrNoLiveViews
	}
	return result, nil
}

type IncomingAcceptance struct {
	invite    RingInvite
	peer      Peer
	local     Peer
	transport TransportCommit
}

func (i IncomingAcceptance) Peer() Peer { return i.peer }

func (i IncomingAcceptance) Transports() ([]json.RawMessage, error) {
	g := i.invite.parent.g
	if g == nil {
		return nil, ErrNoLiveViews
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if !i.liveLocked() {
		return nil, ErrNoLiveViews
	}
	for _, r := range g.view.primary {
		if r.peer == i.peer {
			return cloneOffers(r.offers), nil
		}
	}
	return nil, ErrTopology
}

func (i IncomingAcceptance) Current() bool {
	g := i.invite.parent.g
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return i.liveLocked()
}
func (i IncomingAcceptance) liveLocked() bool {
	g := i.invite.parent.g
	if !i.invite.currentLocked() || g.acceptanceRevoked || g.acceptedPeer != i.peer || g.acceptedTransport != i.transport || g.checkPair(i.local, i.peer) != nil {
		return false
	}
	for _, candidate := range g.view.primary {
		if candidate.peer == i.peer && candidate.transport == i.transport && candidate.offersOK {
			return true
		}
	}
	return false
}

// AcceptingJoin follows the MSC invite convention: a new authenticated join
// of that slot by the targeted user acts on their invite. Older state,
// provider frames, transport presence, and uncorrelated other users do not.
func (r RingInvite) AcceptingJoin() (IncomingAcceptance, error) {
	g := r.parent.g
	if g == nil {
		return IncomingAcceptance{}, ErrNoLiveViews
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if !r.currentLocked() || g.acceptanceRevoked || g.view.revision <= r.parent.revision || len(g.view.primary) != 2 {
		return IncomingAcceptance{}, ErrNoLiveViews
	}
	for _, candidate := range g.view.primary {
		if candidate.peer.User != r.parent.target || !g.inviteDeviceKind(candidate) || !candidate.offersOK ||
			candidate.observedMS == 0 || candidate.observedMS < uint64(r.parent.issued.Add(-2*time.Second).UnixMilli()) ||
			g.checkPair(r.parent.owner, candidate.peer) != nil {
			continue
		}
		if g.acceptedPeer.valid() && (g.acceptedPeer != candidate.peer || g.acceptedTransport != candidate.transport) {
			g.acceptanceRevoked = true
			return IncomingAcceptance{}, ErrTopology
		}
		g.acceptedPeer, g.acceptedTransport = candidate.peer, candidate.transport
		return IncomingAcceptance{invite: r, peer: candidate.peer, local: r.parent.owner, transport: candidate.transport}, nil
	}
	return IncomingAcceptance{}, ErrTopology
}

func (i IncomingAcceptance) PinMedia(own, peer DeviceProof) (CallMediaPlan, error) {
	g := i.invite.parent.g
	if g == nil {
		return CallMediaPlan{}, ErrNoLiveViews
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if !i.liveLocked() {
		return CallMediaPlan{}, ErrTopology
	}
	return g.pinPairMedia(i.local, i.peer, own, peer)
}

// Capture brief membership changes before waiting tasks see them. The next
// locally observed revision cannot promote a replacement into acceptance.
func (g *Gate) observeIncomingRingLocked() {
	own := g.ringOwner
	if g.acceptedPeer.valid() {
		if g.checkPair(own, g.acceptedPeer) != nil {
			g.acceptanceRevoked = true
			return
		}
		for _, r := range g.view.primary {
			if r.peer == g.acceptedPeer && r.offersOK && r.transport == g.acceptedTransport {
				return
			}
		}
		g.acceptanceRevoked = true
		return
	}
	for _, r := range g.view.alternate {
		if r.peer.User != own.User && (r.peer.User != g.cfg.RemoteUser || !g.cfg.allowsIncomingDevice(r.peer.Device)) {
			g.acceptanceRevoked = true
			return
		}
	}
	for _, r := range g.view.primary {
		if r.peer == own {
			continue
		}
		if r.peer.User != g.cfg.RemoteUser || !g.cfg.allowsIncomingDevice(r.peer.Device) || !g.inviteDeviceKind(r) ||
			!r.offersOK || g.checkPair(own, r.peer) != nil {
			g.acceptanceRevoked = true
			return
		}
		g.acceptedPeer, g.acceptedTransport = r.peer, r.transport
		return
	}
}

func (g *Gate) inviteDeviceKind(r row) bool {
	return r.kind == membership.Decrypted || g.cfg.Format == membership.RoomState && r.kind == membership.Claimed && r.peer.JoinMS != 0
}
