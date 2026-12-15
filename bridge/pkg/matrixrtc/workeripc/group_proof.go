package workeripc

import (
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
)

// BindVerifiedGroupPublishers links the router's output to a captured exact
// local Matrix membership and device gate. A gateway proposal can never add
// an unexpected provider source or repoint an authorized ghost.
func BindVerifiedGroupPublishers(req, proposal rtcwire.Message, gate *admission.GroupGate, publishers map[string]GroupPublisher, live func() bool) (AdmittedGroupPublications, error) {
	var format membership.Format
	switch req.MembershipFormat {
	case "msc":
		format = membership.MSC
	case "room_state":
		format = membership.RoomState
	default:
		return AdmittedGroupPublications{}, ErrGroupPublication
	}

	if gate == nil || live == nil || !live() || !validCall(req) || !req.Group || req.BridgeBotMXID == "" ||
		req.GhostMXID != req.BridgeBotMXID || proposal.CallID != req.CallID ||
		!gate.MatchesCall(req.CallID, req.RoomID, req.SlotID, req.GhostMXID, req.ExpectedUserMXID, format,
			proposal.Generation, len(proposal.ParticipantBindings)) {
		return AdmittedGroupPublications{}, ErrGroupPublication
	}
	ready := proposal
	ready.Type = "matrix_participant_ready"
	if !rtcwire.MatchesParticipantReady(proposal, ready) {
		return AdmittedGroupPublications{}, ErrGroupPublication
	}
	at := time.Now()
	copyPublishers := make(map[string]GroupPublisher)
	for _, b := range proposal.ParticipantBindings {
		m, ok := gate.AuthorizeProvider(proposal.Generation, b.ParticipantID, b.Device, at)
		p := publishers[b.GhostMXID]
		if !ok || m.Peer.User != b.GhostMXID || p == nil || p.GhostIdentity() != b.GhostMXID {
			return AdmittedGroupPublications{}, ErrGroupPublication
		}
		copyPublishers[b.GhostMXID] = p
	}
	if len(copyPublishers) != len(publishers) {
		return AdmittedGroupPublications{}, ErrGroupPublication
	}
	return AdmittedGroupPublications{
		CallID: req.CallID, Generation: proposal.Generation,
		Bindings: append([]rtcwire.ParticipantBinding(nil), proposal.ParticipantBindings...), Publishers: copyPublishers,
		Current:    func() bool { return live() && gate.Live(proposal.Generation, time.Now()) },
		continuity: func() bool { return gate.Live(proposal.Generation, time.Now()) },
	}, nil
}
