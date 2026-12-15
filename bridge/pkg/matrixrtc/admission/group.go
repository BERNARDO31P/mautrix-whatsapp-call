package admission

import (
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
)

type GroupMember struct {
	Peer   Peer
	Device DeviceProof
}

// GroupGhostBinding comes from the canonical approved provider-to-ghost
// mapping and the ghost's prepared device, not from an untrusted proposal.
type GroupGhostBinding struct {
	Participant, ProviderDevice string
	Ghost                       GroupMember
}

type GroupConfig struct {
	CallID, Room, Slot       string
	Format                   membership.Format
	FeedEpoch, ProviderEpoch uint64
	Human, Controller        GroupMember
	Ghosts                   []GroupGhostBinding
}

type GroupGate struct {
	mu         sync.RWMutex
	cfg        GroupConfig
	expected   map[string]GroupMember
	byProvider map[[2]string]string
	transports map[string]TransportCommit
	offers     map[string][]json.RawMessage
	revision   uint64
	expires    time.Time
	dead       bool
}

func validGroupMember(m GroupMember) bool {
	return m.Peer.valid() && m.Device.Confirmed && m.Device.User == m.Peer.User && m.Device.Device == m.Peer.Device &&
		m.Device.SigningKey != ([32]byte{}) && m.Device.IdentityKey != ([32]byte{})
}

// CaptureGroup requires one Matrix human, the exact controller, and every
// independently prepared child on the same presently observed RTC slot.
// This is a locally fenced admission, not a server roster guarantee.
func CaptureGroup(config GroupConfig, view Views, joinedRoom map[string]bool, now time.Time) (*GroupGate, error) {
	r, k := uint32(config.ProviderEpoch>>32), uint32(config.ProviderEpoch)
	if config.CallID == "" || len(config.CallID) > 256 || config.Room == "" || config.Slot == "" || config.FeedEpoch == 0 || r == 0 || k == 0 || k > r ||
		(config.Format != membership.MSC && config.Format != membership.RoomState) || len(config.Ghosts) == 0 || len(config.Ghosts) > 32 ||
		!validGroupMember(config.Human) || !validGroupMember(config.Controller) || config.Human.Peer.User == config.Controller.Peer.User {
		return nil, ErrTopology
	}
	config.Ghosts = append([]GroupGhostBinding(nil), config.Ghosts...)
	g := &GroupGate{cfg: config, expected: map[string]GroupMember{config.Human.Peer.User: config.Human, config.Controller.Peer.User: config.Controller},
		byProvider: make(map[[2]string]string), transports: make(map[string]TransportCommit), offers: make(map[string][]json.RawMessage)}
	participant, providerDev, idSeen := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, b := range config.Ghosts {
		p := b.Ghost.Peer
		if !validGroupMember(b.Ghost) || p.User == config.Human.Peer.User || p.User == config.Controller.Peer.User ||
			b.Participant == "" || b.ProviderDevice == "" || participant[b.Participant] || providerDev[b.ProviderDevice] {
			return nil, ErrTopology
		}
		participant[b.Participant], providerDev[b.ProviderDevice] = true, true
		if old, ok := g.expected[p.User]; ok && old != b.Ghost {
			return nil, ErrTopology
		}
		g.expected[p.User] = b.Ghost
		g.byProvider[[2]string{b.Participant, b.ProviderDevice}] = p.User
	}
	for u, m := range g.expected {
		if !joinedRoom[u] || idSeen[m.Peer.Member] ||
			config.Format == membership.MSC && m.Peer.JoinMS != 0 || config.Format == membership.RoomState && m.Peer.JoinMS == 0 {
			return nil, ErrTopology
		}
		idSeen[m.Peer.Member] = true
	}
	for _, row := range view.Primary {
		digest, ok := commitOffers(row.Published)
		if !ok {
			return nil, ErrTopology
		}
		g.transports[row.Sender] = digest
		g.offers[row.Sender] = cloneOffers(row.Published)
	}
	if e := g.Observe(view, joinedRoom, now); e != nil {
		return nil, e
	}
	return g, nil
}

func (g *GroupGate) checkRows(c []membership.Candidate, primary bool) bool {
	if len(c) > len(g.expected) || primary && len(c) != len(g.expected) {
		return false
	}
	seen := map[string]bool{}
	for _, v := range c {
		if v.Room != g.cfg.Room || v.Slot != g.cfg.Slot || v.Left || v.Application != "m.call" || seen[v.Sender] {
			return false
		}
		m, ok := g.expected[v.Sender]
		if !ok || m.Peer.Device != v.Device || m.Peer.Member != v.MemberID {
			return false
		}
		if primary {
			digest, ok := commitOffers(v.Published)
			if !ok || g.transports[v.Sender] != digest {
				return false
			}
			if m.Peer.JoinMS != v.JoinedAtMS || v.DeviceKind != membership.Decrypted &&
				!(g.cfg.Format == membership.RoomState && v.DeviceKind == membership.Claimed) {
				return false
			}
		} else if v.DeviceKind == membership.NoDevice {
			return false
		}
		seen[v.Sender] = true
	}
	return true
}

// Observe cannot repin a changed group. An obsolete completion is ignored;
// feed loss, new participants or departed room memberships revoke exactly
// this provider epoch even if the original participants later return.
func (g *GroupGate) Observe(v Views, joined map[string]bool, now time.Time) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.dead {
		return ErrNoLiveViews
	}
	if v.Epoch == g.cfg.FeedEpoch && v.Revision <= g.revision {
		return ErrObsoleteView
	}
	g.revision = v.Revision
	invalid := func(e error) error { g.dead = true; g.expires = time.Time{}; return e }
	if v.Epoch != g.cfg.FeedEpoch || now.IsZero() || !now.Before(v.ExpiresAt) ||
		!g.expires.IsZero() && !now.Before(g.expires) || !v.PrimarySeeded || !v.AlternateSeeded ||
		!v.PrimaryLive || !v.AlternateLive || !v.RoomJoined || !v.RoomEncrypted ||
		(g.cfg.Format == membership.MSC && !v.SlotOpenForPerMemberCall) {
		return invalid(ErrNoLiveViews)
	}
	for user := range g.expected {
		if !joined[user] {
			return invalid(ErrTopology)
		}
	}
	if !g.checkRows(v.Primary, true) || !g.checkRows(v.Alternate, false) {
		return invalid(ErrTopology)
	}
	g.expires = v.ExpiresAt
	return nil
}

func (g *GroupGate) Revoke() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.dead = true
	g.expires = time.Time{}
}

func (g *GroupGate) Live(epoch uint64, now time.Time) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return !g.dead && epoch == g.cfg.ProviderEpoch && !now.IsZero() && now.Before(g.expires)
}

// AuthorizeProvider resolves only an exact already admitted provider
// participant/device into the prepared Matrix identity used by the router.
func (g *GroupGate) AuthorizeProvider(epoch uint64, participant, providerDevice string, now time.Time) (GroupMember, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.dead || epoch != g.cfg.ProviderEpoch || now.IsZero() || !now.Before(g.expires) {
		return GroupMember{}, false
	}
	ghost, ok := g.byProvider[[2]string{participant, providerDevice}]
	if !ok {
		return GroupMember{}, false
	}
	return g.expected[ghost], true
}

func (g *GroupGate) VerifyDevice(epoch uint64, proof DeviceProof, now time.Time) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.dead || epoch != g.cfg.ProviderEpoch || now.IsZero() || !now.Before(g.expires) {
		return ErrNoLiveViews
	}
	if m, ok := g.expected[proof.User]; !ok || m.Device != proof {
		g.dead = true
		g.expires = time.Time{}
		return ErrDevice
	}
	return nil
}

// MatchesCall ties the group gate to the exact wire call and controller/human
// topology, not just a reusable room/slot or a coincident provider epoch.
func (g *GroupGate) MatchesCall(call, room, slot, controller, human string, format membership.Format, epoch uint64, providers int) bool {
	return g != nil && call == g.cfg.CallID && room == g.cfg.Room && slot == g.cfg.Slot &&
		controller == g.cfg.Controller.Peer.User && human == g.cfg.Human.Peer.User && format == g.cfg.Format &&
		epoch == g.cfg.ProviderEpoch && providers == len(g.byProvider)
}

// PinLocalSender grants no key directly. The child has to use an exact
// joined receipt and distribute the staged key only to Peers.
// TransportOffers returns only the current independently admitted member's
// exact SFU offers. The supplied slice cannot modify the proof's digest.
func (g *GroupGate) TransportOffers(epoch uint64, peer Peer) ([]json.RawMessage, error) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	want, ok := g.expected[peer.User]
	if g.dead || epoch != g.cfg.ProviderEpoch || !time.Now().Before(g.expires) || !ok || want.Peer != peer {
		return nil, ErrTopology
	}
	return cloneOffers(g.offers[peer.User]), nil
}

func (g *GroupGate) PinLocalSender(epoch uint64, local Peer) (CallMediaPlan, error) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.dead || epoch != g.cfg.ProviderEpoch || !time.Now().Before(g.expires) {
		return CallMediaPlan{}, ErrNoLiveViews
	}
	m, ok := g.expected[local.User]
	if !ok || m.Peer != local {
		return CallMediaPlan{}, ErrTopology
	}
	snapshot := MediaSnapshot{Room: g.cfg.Room, Slot: g.cfg.Slot, Format: g.cfg.Format, Epoch: epoch, Local: m,
		Peers: make([]GroupMember, 0, len(g.expected)-1)}
	for name, m := range g.expected {
		if name != local.User {
			snapshot.Peers = append(snapshot.Peers, m)
		}
	}
	slices.SortFunc(snapshot.Peers, func(a, b GroupMember) int { return strings.Compare(a.Peer.User, b.Peer.User) })
	return CallMediaPlan{snapshot, func() bool { return g.Live(epoch, time.Now()) }}, nil
}
