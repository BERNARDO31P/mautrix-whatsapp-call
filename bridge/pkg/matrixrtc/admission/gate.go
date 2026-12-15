// Package admission validates the bridge's one-Matrix-human call topology
// against two current local Matrix views. It does not infer that a homeserver
// delivered an authoritative roster, even when both views agree.
package admission

import (
	"encoding/json"
	"errors"
	"math"
	"slices"
	"sync"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
)

var (
	ErrNoLiveViews  = errors.New("MatrixRTC admission feeds are not live")
	ErrObsoleteView = errors.New("obsolete MatrixRTC admission observation")
	ErrTopology     = errors.New("unexpected MatrixRTC call membership")
	ErrDevice       = errors.New("MatrixRTC device proof does not match the pinned invitation")
)

type Peer struct {
	User, Device, Member string
	JoinMS               uint64
}

func (p Peer) valid() bool { return p.User != "" && p.Device != "" && p.Member != "" }

type Invitation struct {
	User, Device string
	EventID      string
	// JoinID, when present, comes from the gateway's independently
	// authenticated referenced membership. Legacy must also pin JoinMS.
	JoinID                  string
	JoinMS                  uint64
	SigningKey, IdentityKey [32]byte
}

func (i Invitation) valid() bool {
	return i.User != "" && i.Device != "" && i.SigningKey != ([32]byte{}) && i.IdentityKey != ([32]byte{}) &&
		(i.JoinID == "" && i.JoinMS == 0 || i.JoinID != "" && i.EventID != "")
}

type Config struct {
	Room, Slot                       string
	Format                           membership.Format
	ControllerUser, ControllerDevice string
	RemoteUser, RemoteDevice         string
	ApprovedIncomingDevice           string
	ApprovedIncomingDevices          []string
	FeedEpoch                        uint64
	Incoming                         bool
}

func (c Config) valid() bool {
	if len(c.ApprovedIncomingDevices) != 0 {
		if !c.Incoming || len(c.ApprovedIncomingDevices) > 8 || c.ApprovedIncomingDevice != "" {
			return false
		}
		seen := make(map[string]bool, len(c.ApprovedIncomingDevices))
		for _, d := range c.ApprovedIncomingDevices {
			if d == "" || d == "*" || len(d) > 255 || seen[d] || c.RemoteDevice != "" && c.RemoteDevice != d {
				return false
			}
			seen[d] = true
		}
	}
	return c.Room != "" && c.Slot != "" && c.ControllerUser != "" && c.ControllerDevice != "" &&
		c.RemoteUser != "" && (c.RemoteDevice != "" || c.Incoming) && c.ControllerUser != c.RemoteUser && c.FeedEpoch != 0 &&
		(c.Format == membership.MSC || c.Format == membership.RoomState) &&
		(c.ApprovedIncomingDevice == "" || c.Incoming && (c.RemoteDevice == "" || c.RemoteDevice == c.ApprovedIncomingDevice))
}

func (c Config) allowsIncomingDevice(d string) bool {
	if c.RemoteDevice != "" && c.RemoteDevice != d || c.ApprovedIncomingDevice != "" && c.ApprovedIncomingDevice != d {
		return false
	}
	return len(c.ApprovedIncomingDevices) == 0 || slices.Contains(c.ApprovedIncomingDevices, d)
}

// Views carries liveness observed by the trusted feed adapter, not values
// obtained from member-event content. Limited/history-gap information must
// invalidate the relevant feed separately rather than continue from cache.
type Views struct {
	Epoch, Revision                uint64
	ExpiresAt                      time.Time
	PrimarySeeded, AlternateSeeded bool
	PrimaryLive, AlternateLive     bool
	RoomJoined, RoomEncrypted      bool
	SlotOpenForPerMemberCall       bool
	Primary, Alternate             []membership.Candidate
}

type row struct {
	room, slot, eventID, application, intent string
	peer                                     Peer
	kind                                     membership.DeviceKind
	left                                     bool
	offers                                   []json.RawMessage
	transport                                TransportCommit
	offersOK                                 bool
	observedMS                               uint64
}

func rows(values []membership.Candidate) []row {
	out := make([]row, 0, len(values))
	for _, v := range values {
		var intent string
		if json.Unmarshal(v.Intent, &intent) != nil {
			intent = ""
		}
		digest, ok := commitOffers(v.Published)
		var offered []json.RawMessage
		if ok {
			offered = cloneOffers(v.Published)
		}
		out = append(out, row{room: v.Room, slot: v.Slot, eventID: v.EventID, application: v.Application, intent: intent,
			peer: Peer{v.Sender, v.Device, v.MemberID, v.JoinedAtMS}, kind: v.DeviceKind, left: v.Left, offers: offered, transport: digest, offersOK: ok, observedMS: v.ObservedAtMS})
	}
	return out
}

type observation struct {
	revision           uint64
	expires            time.Time
	slotOpen           bool
	primary, alternate []row
}

type Gate struct {
	mu                sync.Mutex
	cfg               Config
	view              *observation
	lastRevision      uint64
	dead              bool
	verifiedDial      DeviceProof
	dialInvite        Invitation
	dialTransport     TransportCommit
	dialPeer          Peer
	media             *boundPair
	ringOwner         Peer
	ringBlocked       bool
	ringEvent         string
	acceptedPeer      Peer
	acceptedTransport TransportCommit
	acceptanceRevoked bool
}

func New(c Config) (*Gate, error) {
	if !c.valid() {
		return nil, ErrTopology
	}
	c.ApprovedIncomingDevices = slices.Clone(c.ApprovedIncomingDevices)
	return &Gate{cfg: c}, nil
}

// Observe accepts a fresh local observation from both dialect readers.
// A previously live gate cannot be revived in place after a sync break, an
// account-generation change, or room encryption loss.
func (g *Gate) Observe(v Views) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.dead || g.view != nil && !time.Now().Before(g.view.expires) {
		g.dead = true
		g.view = nil
		return ErrNoLiveViews
	}
	if v.Epoch < g.cfg.FeedEpoch || v.Epoch == g.cfg.FeedEpoch && v.Revision <= g.lastRevision {
		return ErrObsoleteView
	}
	if v.Epoch != g.cfg.FeedEpoch {
		g.dead = true
		g.view = nil
		return ErrNoLiveViews
	}
	g.lastRevision = v.Revision
	if !time.Now().Before(v.ExpiresAt) || !v.PrimarySeeded || !v.AlternateSeeded || !v.PrimaryLive || !v.AlternateLive ||
		!v.RoomJoined || !v.RoomEncrypted || len(v.Primary) > 128 || len(v.Alternate) > 128 {
		if g.view != nil {
			g.dead = true
		}
		g.view = nil
		return ErrNoLiveViews
	}
	g.view = &observation{v.Revision, v.ExpiresAt, v.SlotOpenForPerMemberCall, rows(v.Primary), rows(v.Alternate)}
	if g.cfg.Incoming && !g.ringBlocked {
		for _, projection := range [][]row{g.view.primary, g.view.alternate} {
			for _, r := range projection {
				if r.peer.User != g.cfg.ControllerUser || r.peer.Device != g.cfg.ControllerDevice {
					g.ringBlocked = true
				}
			}
		}
		if g.ringOwner.valid() && !g.ownedRingLiveLocked(g.ringOwner) {
			g.ringBlocked = true
		}
	}
	if g.cfg.Incoming && g.ringOwner.valid() && !g.acceptanceRevoked {
		g.observeIncomingRingLocked()
	}
	if g.media != nil {
		if err := g.checkPair(g.media.local, g.media.remote); err != nil {
			g.dead, g.view = true, nil
			return err
		}
	} else if g.dialPeer.valid() && !g.dialContinuesLocked() {
		g.dead, g.view = true, nil
		return ErrTopology
	}
	return nil
}

// A fully authenticated dial can tolerate the local join arriving, but
// cannot adopt another remote participant or ignore a transient extra peer.
func (g *Gate) dialContinuesLocked() bool {
	if len(g.view.primary) < 1 || len(g.view.primary) > 2 || (g.cfg.Format == membership.MSC && !g.view.slotOpen) {
		return false
	}
	var allowed []Peer
	seenRemote, seenOwn := false, false
	for _, r := range g.view.primary {
		if g.matchInvitedJoin(r, g.dialInvite) && r.peer == g.dialPeer && r.offersOK && r.transport == g.dialTransport && !seenRemote {
			seenRemote = true
		} else if r.peer.User == g.cfg.ControllerUser && r.peer.Device == g.cfg.ControllerDevice && !seenOwn &&
			g.validRow(r) && r.application == "m.call" &&
			(r.kind == membership.Decrypted || (g.cfg.Format == membership.RoomState && r.kind == membership.Claimed)) {
			seenOwn = true
		} else {
			return false
		}
		allowed = append(allowed, r.peer)
	}
	return seenRemote && g.onlyPinnedAlternate(allowed...)
}

func (g *Gate) Invalidate() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.dead = true
	g.view = nil
}

// MayPresentIncomingRing is not a media grant. A visible occupant in either
// dialect blocks incoming slot creation; no negative response proves that an
// unseen occupant does not exist.
func (g *Gate) MayPresentIncomingRing() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.dead || g.view == nil || !time.Now().Before(g.view.expires) {
		return ErrNoLiveViews
	}
	if g.ringBlocked || len(g.view.primary) != 0 || len(g.view.alternate) != 0 {
		return ErrTopology
	}
	return nil
}

func (g *Gate) validRow(r row) bool {
	return !r.left && r.room == g.cfg.Room && r.slot == g.cfg.Slot && r.peer.valid()
}

func sameTransportMembership(a, b Peer) bool {
	return a.User == b.User && a.Device == b.Device && a.Member == b.Member
}

func (g *Gate) onlyPinnedAlternate(allowed ...Peer) bool {
	if len(g.view.alternate) > len(allowed) {
		return false
	}
	seen := make([]bool, len(allowed))
	for _, r := range g.view.alternate {
		if !g.validRow(r) {
			return false
		}
		match := -1
		for i, p := range allowed {
			if !seen[i] && sameTransportMembership(r.peer, p) {
				match = i
				break
			}
		}
		if match < 0 {
			return false
		}
		seen[match] = true
	}
	return true
}

func (g *Gate) matchInvitedJoin(r row, i Invitation) bool {
	if !i.valid() || !g.validRow(r) || r.application != "m.call" ||
		i.User != g.cfg.RemoteUser || i.Device != g.cfg.RemoteDevice ||
		r.peer.User != i.User || r.peer.Device != i.Device {
		return false
	}
	if r.kind != membership.Decrypted &&
		!(g.cfg.Format == membership.RoomState && r.kind == membership.Claimed && i.EventID != "") {
		return false
	}
	if i.JoinID != "" {
		if r.peer.Member != i.JoinID {
			return false
		}
		switch g.cfg.Format {
		case membership.MSC:
			return i.JoinMS == 0 && r.peer.JoinMS == 0
		case membership.RoomState:
			return i.JoinMS != 0 && r.peer.JoinMS == i.JoinMS
		default:
			return false
		}
	}
	return i.EventID == "" || r.eventID == i.EventID
}

type Check struct {
	origin     *Gate
	revision   uint64
	invite     Invitation
	peer       Peer
	intent     string
	transports []json.RawMessage
	commit     TransportCommit
}

// MatchesCall prevents binding a gate that was opened for a different wire request.
func (g *Gate) MatchesControllerDevice(device string) bool {
	return device != "" && g.cfg.ControllerDevice == device
}

func (g *Gate) MatchesCall(room, slot, controller, remote, device string, format membership.Format) bool {
	c := g.cfg
	return c.Room == room && c.Slot == slot && c.ControllerUser == controller &&
		c.RemoteUser == remote && c.RemoteDevice == device && c.Format == format
}

// ObservedIntent is the authenticated member's application field at the revision
// checked by BeginDial and FinishDial; unknown values state no preference.
func (c Check) ObservedIntent() string { return c.intent }

func (g *Gate) BeginDial(invite Invitation) (Check, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.dead || g.view == nil || !time.Now().Before(g.view.expires) {
		return Check{}, ErrNoLiveViews
	}
	if g.cfg.Incoming || g.view.revision == math.MaxUint64 || len(g.view.primary) != 1 || g.cfg.Format == membership.MSC && !g.view.slotOpen {
		return Check{}, ErrTopology
	}
	peer := g.view.primary[0]
	if !peer.offersOK || !g.matchInvitedJoin(peer, invite) || !g.onlyPinnedAlternate(peer.peer) {
		return Check{}, ErrTopology
	}
	return Check{g, g.view.revision, invite, peer.peer, peer.intent, cloneOffers(peer.offers), peer.transport}, nil
}

// DeviceProof is produced by a fresh Matrix keys query and trust validation.
// Confirmed is an output of that validator and is never read from event JSON.
// The crypto SDK integration that makes this proof is a separate boundary.
type DeviceProof struct {
	User, Device            string
	SigningKey, IdentityKey [32]byte
	Confirmed               bool
}

// FinishDial rechecks the feed after device-key I/O. It releases a pin for
// this exact current local view, not an assertion of universal room authority.
func (g *Gate) FinishDial(check Check, proof DeviceProof) (Peer, error) {
	return g.checkSolo(check, proof, false)
}

// RecheckDial allows a new local observation only if it still identifies the
// same original remote participation, proof and both-source topology.
func (g *Gate) RecheckDial(check Check, proof DeviceProof) (Peer, error) {
	return g.checkSolo(check, proof, true)
}

func (g *Gate) checkSolo(check Check, proof DeviceProof, observeNewer bool) (Peer, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.dead || g.view == nil || !time.Now().Before(g.view.expires) {
		return Peer{}, ErrNoLiveViews
	}
	if check.origin != g || check.revision > g.view.revision || !observeNewer && check.revision != g.view.revision || len(g.view.primary) != 1 ||
		(g.cfg.Format == membership.MSC && !g.view.slotOpen) || g.view.primary[0].peer != check.peer ||
		!g.view.primary[0].offersOK || g.view.primary[0].transport != check.commit || !g.matchInvitedJoin(g.view.primary[0], check.invite) || !g.onlyPinnedAlternate(check.peer) {
		return Peer{}, ErrObsoleteView
	}
	if !proof.Confirmed || proof.User != check.peer.User || proof.Device != check.peer.Device ||
		proof.SigningKey != check.invite.SigningKey || proof.IdentityKey != check.invite.IdentityKey {
		return Peer{}, ErrDevice
	}
	if !observeNewer {
		if g.dialPeer.valid() && (g.dialPeer != check.peer || g.verifiedDial != proof || g.dialInvite != check.invite || g.dialTransport != check.commit) {
			return Peer{}, ErrDevice
		}
		g.dialPeer, g.verifiedDial, g.dialInvite, g.dialTransport = check.peer, proof, check.invite, check.commit
	}
	return check.peer, nil
}

// CheckPair checks the originally pinned pair after pickup. It has no logic
// that chooses new devices or changes the pin based on observed names.
func (g *Gate) CheckPair(controller, peer Peer) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.checkPair(controller, peer)
}

func (g *Gate) checkPair(controller, peer Peer) error {
	if g.dead || g.view == nil || !time.Now().Before(g.view.expires) {
		return ErrNoLiveViews
	}
	if !controller.valid() || !peer.valid() || controller.User != g.cfg.ControllerUser ||
		controller.Device != g.cfg.ControllerDevice || peer.User != g.cfg.RemoteUser ||
		(g.cfg.RemoteDevice != "" && peer.Device != g.cfg.RemoteDevice) ||
		!g.cfg.allowsIncomingDevice(peer.Device) ||
		len(g.view.primary) != 2 || (g.cfg.Format == membership.MSC && !g.view.slotOpen) || !g.onlyPinnedAlternate(controller, peer) {
		return ErrTopology
	}
	foundOwn, foundPeer := false, false
	for _, r := range g.view.primary {
		if !g.validRow(r) || r.application != "m.call" ||
			(r.kind != membership.Decrypted && !(g.cfg.Format == membership.RoomState && r.kind == membership.Claimed)) {
			return ErrTopology
		}
		switch r.peer {
		case controller:
			if foundOwn {
				return ErrTopology
			}
			foundOwn = true
		case peer:
			if g.media != nil && g.media.remote == peer && (!r.offersOK || g.media.transport != r.transport) {
				return ErrTopology
			}
			if foundPeer {
				return ErrTopology
			}
			foundPeer = true
		default:
			return ErrTopology
		}
	}
	if !foundOwn || !foundPeer {
		return ErrTopology
	}
	return nil
}

// PickupCheck captures the exact primary and alternate observation used to
// test the remote media path. An updated observation requires a fresh probe.
type PickupCheck struct {
	gate          *Gate
	revision      uint64
	local, remote Peer
}

func (g *Gate) IncomingMode() bool { return g.cfg.Incoming }

func (g *Gate) PinPickup(controller, peer Peer) (PickupCheck, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.cfg.Incoming {
		return PickupCheck{}, ErrTopology
	}
	if err := g.checkPair(controller, peer); err != nil {
		return PickupCheck{}, err
	}
	return PickupCheck{g, g.view.revision, controller, peer}, nil
}

func (p PickupCheck) Current(proof DeviceProof) bool {
	g := p.gate
	if g == nil || !proof.Confirmed || proof.User != p.remote.User || proof.Device != p.remote.Device ||
		proof.SigningKey == ([32]byte{}) || proof.IdentityKey == ([32]byte{}) {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.checkPair(p.local, p.remote) == nil && g.view.revision == p.revision
}

// ExclusiveDM is one check over an independently fetched joined_members
// response. It does not accept an absent/cached response as exclusive.
func ExclusiveDM(joined []string, expected, controller, bot string) bool {
	if expected == "" || controller == "" || expected == controller {
		return false
	}
	foundRemote, foundController, foundBot := false, false, false
	for _, member := range joined {
		switch {
		case member == expected && !foundRemote:
			foundRemote = true
		case member == controller && !foundController:
			foundController = true
		case bot != "" && member == bot && bot != expected && bot != controller && !foundBot:
			foundBot = true
		default:
			return false
		}
	}
	return foundRemote && foundController
}
