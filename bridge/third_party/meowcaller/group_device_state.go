package meowcaller

import (
	"github.com/purpshell/meowcaller/signaling"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

// GroupDeviceMediaState represents a provider observation, not a guess from
// silence or from the aggregate Matrix track. Empty fields mean unknown.
type GroupDeviceMediaState struct {
	Microphone string // muted, unmuted
	Camera     string // on, off
}

// Only one exact roster device may own an observation. Do not treat a bare
// address as a wildcard for all devices, nor accept a phone alias as a LID.
func groupMediaDeviceIndex(g *GroupCallState, jid types.JID) (int, int, bool) {
	if g == nil || g.TransactionID == 0 || jid.IsEmpty() || jid.User == "" {
		return 0, 0, false
	}
	if !boundedGroupMediaRoster(g) {
		return 0, 0, false
	}
	pi, di := -1, -1
	for i, p := range g.Participants {
		for j, d := range p.Devices {
			if d.JID != jid {
				continue
			}
			if pi >= 0 || p.State != "connected" || !connectedHandParticipant(g, p.JID.ToNonAD()) || jid.ToNonAD() != p.JID.ToNonAD() {
				return 0, 0, false
			}
			pi, di = i, j
		}
	}
	return pi, di, pi >= 0
}

// Preserve observations only over continuous presence of the same exact device
// and PID. A new or ambiguous roster device starts unknown.
func boundedGroupMediaRoster(g *GroupCallState) bool {
	if g == nil || len(g.Participants) > 256 {
		return false
	}
	count := 0
	for _, p := range g.Participants {
		count += len(p.Devices)
		if len(p.Devices) > 32 || count > 256 {
			return false
		}
	}
	return true
}

type groupDevicePosition struct {
	participant, device int
	valid               bool
}

// Build once per roster reconciliation, rather than scanning both rosters
// for every device. A duplicate exact device invalidates both occurrences.
func groupMediaDevicePositions(g *GroupCallState) map[types.JID]groupDevicePosition {
	if !boundedGroupMediaRoster(g) || g.TransactionID == 0 {
		return nil
	}
	claims := groupIdentityClaims(g)
	positions := make(map[types.JID]groupDevicePosition)
	for i, participant := range g.Participants {
		key := participant.JID.ToNonAD()
		connected := indexedConnectedHandParticipant(g, claims, key)
		for j, device := range participant.Devices {
			jid := device.JID
			if _, exists := positions[jid]; exists {
				positions[jid] = groupDevicePosition{}
				continue
			}
			positions[jid] = groupDevicePosition{i, j, connected && !jid.IsEmpty() && jid.User != "" && jid.ToNonAD() == key}
		}
	}
	return positions
}

func preserveGroupDeviceMedia(previous, next *GroupCallState) {
	var previousPositions, nextPositions map[types.JID]groupDevicePosition
	if boundedGroupMediaRoster(next) && boundedGroupMediaRoster(previous) && previous.TransactionID != 0 && next.TransactionID != 0 {
		previousPositions = groupMediaDevicePositions(previous)
		nextPositions = groupMediaDevicePositions(next)
	}
	for i := range next.Participants {
		for j := range next.Participants[i].Devices {
			d := &next.Participants[i].Devices[j]
			d.Media = GroupDeviceMediaState{}
			current, oldPosition := nextPositions[d.JID], previousPositions[d.JID]
			if !current.valid || current.participant != i || current.device != j || !oldPosition.valid {
				continue
			}
			old := previous.Participants[oldPosition.participant].Devices[oldPosition.device]
			if old.HasPID && d.HasPID && old.PID == d.PID {
				d.Media = old.Media
			}
		}
	}
}

// Capture the engine's committed roster transaction, then apply only if the
// public roster still refers to that transaction. No aggregate media control
// or direct-call pickup state is changed here.
func (e *engine) observeGroupDeviceMedia(outer *waBinary.Node, expected *engineCall, transaction uint32, kind, value string) {
	envelope, err := signaling.ParseCallControlEnvelope(outer)
	if err != nil || envelope.Action.Tag != kind {
		return
	}
	sender := envelope.From
	if sender == types.NewJID(envelope.CallID, "call") {
		sender = envelope.Participant
	} else if !envelope.Participant.IsEmpty() && envelope.Participant != sender {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	m := e.calls[envelope.CallID]
	if m == nil || m != expected || !m.group || m.call == nil || m.groupUpdate == nil || transaction == 0 || m.groupUpdate.TransactionID != transaction || !sameDirectControlIdentity(m.creator, envelope.CallCreator) {
		return
	}
	m.call.observeGroupDeviceMedia(transaction, sender, kind, value)
}

func (c *Call) observeGroupDeviceMedia(transaction uint32, sender types.JID, kind, value string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	g := c.groupState
	if c.phase == CallPhaseEnded || transaction == 0 || g == nil || g.TransactionID != transaction {
		return false
	}
	i, j, ok := groupMediaDeviceIndex(g, sender)
	if !ok {
		return false
	}
	state := &g.Participants[i].Devices[j].Media
	switch kind {
	case "mute_v2":
		if value != "muted" && value != "unmuted" {
			return false
		}
		if state.Microphone == value {
			return true
		}
		state.Microphone = value
	case "video":
		if value != "on" && value != "off" {
			return false
		}
		if state.Camera == value {
			return true
		}
		state.Camera = value
	default:
		return false
	}
	g.MediaRevision++
	return true
}

// GroupVideoWithdrawn reports whether a previously authenticated aggregate
// source should be unpublished. An authoritative newer roster can revoke the
// exact device/PID even without a camera-off stanza. Incomplete snapshots are
// not negative evidence, nor is a camera-off observation for an active share.
func (c *Call) GroupVideoWithdrawn(transaction uint32, device types.JID, pid uint32) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	g := c.groupState
	if c.phase == CallPhaseEnded || g == nil || transaction == 0 || device.IsEmpty() || device.User == "" || g.TransactionID < transaction {
		return false
	}
	i, j, ok := groupMediaDeviceIndex(g, device)
	if !ok {
		return g.TransactionID > transaction && groupVideoRosterProvesDeparture(g)
	}
	p := g.Participants[i]
	current := p.Devices[j]
	if !current.HasPID {
		return false
	}
	if current.PID != pid {
		return g.TransactionID > transaction && groupVideoRosterProvesDeparture(g)
	}
	if g.TransactionID != transaction || current.Media.Camera != "off" {
		return false
	}
	share, exists := c.screenShares[p.JID.ToNonAD()]
	return !exists || !share.Active || !share.HasPID || share.Device != device || share.PID != pid
}

// The provider publishes a roster snapshot, not a delta. Only an addressable,
// unambiguous connected roster proves that the old device binding is gone.
func groupVideoRosterProvesDeparture(g *GroupCallState) bool {
	if !boundedGroupMediaRoster(g) || len(g.Participants) == 0 {
		return false
	}
	positions := groupMediaDevicePositions(g)
	users := make(map[types.JID]struct{}, len(g.Participants))
	pids := make(map[uint32]struct{}, len(positions))
	for i, participant := range g.Participants {
		identity := participant.JID.ToNonAD()
		if identity.IsEmpty() || identity.User == "" {
			return false
		}
		if _, duplicate := users[identity]; duplicate {
			return false
		}
		users[identity] = struct{}{}
		if participant.State != "connected" {
			continue
		}
		if len(participant.Devices) == 0 {
			return false
		}
		for j, d := range participant.Devices {
			position := positions[d.JID]
			if !d.HasPID || !position.valid || position.participant != i || position.device != j {
				return false
			}
			if _, duplicate := pids[d.PID]; duplicate {
				return false
			}
			pids[d.PID] = struct{}{}
		}
	}
	return len(pids) != 0
}
