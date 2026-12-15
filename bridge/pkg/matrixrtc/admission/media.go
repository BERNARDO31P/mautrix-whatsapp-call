package admission

import (
	"slices"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
)

// CallMediaPlan is an immutable admission capability. Its snapshot only
// contains metadata; Live is tied to the same original exact memberships.
type CallMediaPlan struct {
	snapshot MediaSnapshot
	current  func() bool
}

type MediaSnapshot struct {
	Room, Slot string
	Format     membership.Format
	Epoch      uint64
	Local      GroupMember
	Peers      []GroupMember
}

func (p CallMediaPlan) Snapshot() MediaSnapshot {
	s := p.snapshot
	s.Peers = slices.Clone(s.Peers)
	return s
}

func (p CallMediaPlan) Live() bool { return p.current != nil && p.current() }

type boundPair struct {
	local, remote Peer
	own, peer     DeviceProof
	transport     TransportCommit
}

func matchesDevice(p Peer, d DeviceProof) bool {
	return d.Confirmed && p.User == d.User && p.Device == d.Device &&
		d.SigningKey != ([32]byte{}) && d.IdentityKey != ([32]byte{})
}

// PinOutgoingMedia binds the originally authenticated dial to the observed
// post-join membership. Incoming media uses a separate consent-bound path.
func (g *Gate) PinOutgoingMedia(local, remote Peer, own, peer DeviceProof) (CallMediaPlan, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.cfg.Incoming || g.dialPeer != remote || g.verifiedDial != peer {
		return CallMediaPlan{}, ErrDevice
	}
	return g.pinPairMedia(local, remote, own, peer)
}

// pinPairMedia runs with the gate lock held. Every later observation must
// retain the pair; a transient membership change cannot silently resume media.
func (g *Gate) pinPairMedia(local, remote Peer, own, peer DeviceProof) (CallMediaPlan, error) {
	if err := g.checkPair(local, remote); err != nil {
		return CallMediaPlan{}, err
	}
	if !matchesDevice(local, own) || !matchesDevice(remote, peer) {
		return CallMediaPlan{}, ErrDevice
	}
	var transport TransportCommit
	for _, row := range g.view.primary {
		if row.peer == remote {
			transport = row.transport
			if !row.offersOK {
				return CallMediaPlan{}, ErrTopology
			}
		}
	}
	b := boundPair{local, remote, own, peer, transport}
	if g.media != nil && *g.media != b {
		return CallMediaPlan{}, ErrDevice
	}
	g.media = &b
	return CallMediaPlan{MediaSnapshot{
		Room: g.cfg.Room, Slot: g.cfg.Slot, Format: g.cfg.Format, Epoch: g.cfg.FeedEpoch,
		Local: GroupMember{Peer: local, Device: own}, Peers: []GroupMember{{Peer: remote, Device: peer}},
	}, func() bool { return g.CheckPair(local, remote) == nil }}, nil
}
