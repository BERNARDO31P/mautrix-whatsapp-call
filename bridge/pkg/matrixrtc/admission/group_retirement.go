package admission

import (
	"maps"
	"sync"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
)

const groupRetirementWindow = 15 * time.Second
const retainedPairOfferWindow = 41 * time.Second

// GroupRetirement observes a shrinking roster after an explicit provider
// epoch retirement. It cannot grant media or restore an expired group.
// Only the previously authenticated human and controller may remain at
// completion, and they must retain their original devices and transports.
type GroupRetirement struct {
	mu          sync.Mutex
	cfg         GroupConfig
	expected    map[string]GroupMember
	transports  map[string]TransportCommit
	removed     map[string]bool
	revision    uint64
	deadline    time.Time
	lastExpires time.Time
	pairOnly    bool
	extended    bool
	dead        bool
}

func (g *GroupGate) BeginRetirement(epoch uint64, now time.Time) (*GroupRetirement, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.dead || epoch != g.cfg.ProviderEpoch || now.IsZero() || !now.Before(g.expires) {
		return nil, ErrNoLiveViews
	}
	r := &GroupRetirement{cfg: g.cfg, expected: maps.Clone(g.expected), transports: maps.Clone(g.transports), removed: make(map[string]bool),
		revision: g.revision, deadline: now.Add(groupRetirementWindow), lastExpires: g.expires}
	g.dead, g.expires = true, time.Time{}
	return r, nil
}

func (r *GroupRetirement) keep(user string) bool {
	return user == r.cfg.Human.Peer.User || user == r.cfg.Controller.Peer.User
}

func (r *GroupRetirement) present(rows []membership.Candidate, joined map[string]bool, primary bool) (map[string]bool, bool) {
	if len(rows) > len(r.expected) {
		return nil, false
	}
	seen := make(map[string]bool, len(rows))
	for _, row := range rows {
		m, found := r.expected[row.Sender]
		if !found || seen[row.Sender] || !joined[row.Sender] || primary && r.removed[row.Sender] ||
			row.Room != r.cfg.Room || row.Slot != r.cfg.Slot || row.Left || row.Application != "m.call" ||
			row.Device != m.Peer.Device || row.MemberID != m.Peer.Member {
			return nil, false
		}
		if primary {
			commit, valid := commitOffers(row.Published)
			if !valid || commit != r.transports[row.Sender] || row.JoinedAtMS != m.Peer.JoinMS ||
				row.DeviceKind != membership.Decrypted && !(r.cfg.Format == membership.RoomState && row.DeviceKind == membership.Claimed) {
				return nil, false
			}
		} else if row.DeviceKind == membership.NoDevice {
			return nil, false
		}
		seen[row.Sender] = true
	}
	return seen, true
}

func (r *GroupRetirement) Observe(v Views, joined map[string]bool, now time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.dead {
		return ErrNoLiveViews
	}
	fail := func(err error) error { r.dead, r.pairOnly = true, false; return err }
	if v.Epoch == r.cfg.FeedEpoch && v.Revision <= r.revision {
		return ErrObsoleteView
	}
	if v.Epoch != r.cfg.FeedEpoch || r.revision == ^uint64(0) || v.Revision != r.revision+1 ||
		now.IsZero() || !now.Before(r.deadline) || !now.Before(r.lastExpires) || !now.Before(v.ExpiresAt) ||
		!v.PrimarySeeded || !v.AlternateSeeded || !v.PrimaryLive || !v.AlternateLive || !v.RoomJoined || !v.RoomEncrypted ||
		(r.cfg.Format == membership.MSC && !v.SlotOpenForPerMemberCall) {
		return fail(ErrNoLiveViews)
	}
	main, valid := r.present(v.Primary, joined, true)
	if !valid || !main[r.cfg.Human.Peer.User] || !main[r.cfg.Controller.Peer.User] {
		return fail(ErrTopology)
	}
	alt, valid := r.present(v.Alternate, joined, false)
	if !valid {
		return fail(ErrTopology)
	}
	r.pairOnly = len(main) == 2
	for u := range r.expected {
		if r.keep(u) {
			continue
		}
		if !main[u] {
			r.removed[u] = true
		}
		if alt[u] {
			r.pairOnly = false
		}
	}
	r.revision, r.lastExpires = v.Revision, v.ExpiresAt
	return nil
}

// OnlyOriginalPair is a no-media continuity check for the same uninterrupted
// feed. It is not a claim that a homeserver replay was complete.
func (r *GroupRetirement) OnlyOriginalPair(now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return !r.dead && r.pairOnly && !now.IsZero() && now.Before(r.deadline) && now.Before(r.lastExpires)
}

func (r *GroupRetirement) Revoke() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.dead, r.pairOnly = true, false
}

// Live means only that the bounded non-media observer can still track the
// old roster's departures. It does not require or imply an observed pair.
func (r *GroupRetirement) Live(now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return !r.dead && !now.IsZero() && now.Before(r.deadline) && now.Before(r.lastExpires)
}

// ReserveNextOffer keeps only the already-observed exact pair current for a
// single bounded reoffer. No network silence or stale roster grants more time.
func (r *GroupRetirement) ReserveNextOffer(now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.dead || r.extended || !r.pairOnly || now.IsZero() || !now.Before(r.deadline) || !now.Before(r.lastExpires) {
		return false
	}
	r.extended = true
	r.deadline = now.Add(retainedPairOfferWindow)
	return true
}

// HasExactDepartedPeer anchors a local withdrawal receipt to an exact child
// of the retired roster and a positively observed original pair. It cannot
// certify any event or evidence from a different device, room or slot.
func (r *GroupRetirement) HasExactDepartedPeer(room, slot string, peer Peer, now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	known, ok := r.expected[peer.User]
	return !r.dead && r.pairOnly && !r.keep(peer.User) && r.removed[peer.User] && ok && known.Peer == peer &&
		room == r.cfg.Room && slot == r.cfg.Slot && !now.IsZero() && now.Before(r.deadline) && now.Before(r.lastExpires)
}
