//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"strings"

	"github.com/purpshell/meowcaller/rtp"
	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/whatsmeow/types"
)

// GroupPublisherPrincipal is pinned by the independently approved
// portal/device configuration, not derived from the gateway proposal.
type GroupPublisherPrincipal struct {
	Login, Room, Slot, GroupJID, ProviderUser string
	Ghost, MatrixDevice                       string
}

type GroupPublisherApproval struct {
	Principal GroupPublisherPrincipal
	Current   func() bool
}

// CanonicalGroupProviderUser follows the exact mapping used by the
// connector when it proposes a WhatsApp participant, including hosted
// account variants. Device and participant IDs are still checked on use.
func CanonicalGroupProviderUser(providerDevice string) (string, bool) {
	if providerDevice == "" || len(providerDevice) > 512 {
		return "", false
	}
	jid, e := types.ParseJID(providerDevice)
	if e != nil || jid.User == "" || jid.String() != providerDevice {
		return "", false
	}
	jid = jid.ToNonAD()
	switch jid.Server {
	case types.HostedServer:
		jid.Server = types.DefaultUserServer
	case types.HostedLIDServer:
		jid.Server = types.HiddenUserServer
	case types.DefaultUserServer, types.HiddenUserServer:
	default:
		return "", false
	}
	return jid.String(), true
}

// PreflightGroupPublisherApprovals validates the authenticated provider
// binding against host authorizations. It cannot join any Matrix member,
// qualify a roster as complete, or read key material from another login.
func PreflightGroupPublisherApprovals(ctx context.Context, req, proposal rtcwire.Message, controller GoBridgeRoomGrant,
	lookup func(context.Context, GroupPublisherPrincipal) (GroupPublisherApproval, error)) (map[string]GroupPublisherApproval, error) {
	if ctx == nil || ctx.Err() != nil || lookup == nil || !validCall(req) || !req.Group || req.GhostMXID != req.BridgeBotMXID ||
		!controller.matches(requestRoute(req)) || proposal.CallID != req.CallID {
		return nil, ErrIndependentGroupTransition
	}
	ready := proposal
	ready.Type = "matrix_participant_ready"
	if !rtcwire.MatchesParticipantReady(proposal, ready) {
		return nil, ErrIndependentGroupTransition
	}
	byGhost := make(map[string]GroupPublisherApproval)
	users := make(map[string]string)
	for _, b := range proposal.ParticipantBindings {
		if ctx.Err() != nil || !controller.Current() {
			return nil, ErrIndependentGroupTransition
		}
		canonical, ok := CanonicalGroupProviderUser(b.Device)
		if !ok || b.ParticipantID != rtp.FormatE2ESrtpParticipantID(b.Device) || b.GhostMXID == req.GhostMXID || b.GhostMXID == req.ExpectedUserMXID {
			return nil, ErrIndependentGroupTransition
		}
		if ghost, ok := users[canonical]; ok && ghost != b.GhostMXID {
			return nil, ErrIndependentGroupTransition
		}
		users[canonical] = b.GhostMXID
		want := GroupPublisherPrincipal{Login: req.LoginID, Room: req.RoomID, Slot: req.SlotID, GroupJID: req.GroupJID,
			ProviderUser: canonical, Ghost: b.GhostMXID}
		if got, exists := byGhost[b.GhostMXID]; exists {
			match := got.Principal
			match.MatrixDevice = ""
			if want != match || !got.Current() {
				return nil, ErrIndependentGroupTransition
			}
			continue
		}
		got, e := lookup(ctx, want)
		if e != nil {
			return nil, errors.Join(ErrIndependentGroupUnavailable, e)
		}
		pin := got.Principal
		if pin.MatrixDevice == "" || pin.MatrixDevice == "*" || len(pin.MatrixDevice) > 255 || strings.TrimSpace(pin.MatrixDevice) != pin.MatrixDevice ||
			got.Current == nil || !got.Current() {
			return nil, ErrIndependentGroupTransition
		}
		pin.MatrixDevice = ""
		if pin != want {
			return nil, ErrIndependentGroupTransition
		}
		byGhost[b.GhostMXID] = got
	}
	if ctx.Err() != nil || !controller.Current() {
		return nil, ErrIndependentGroupTransition
	}
	for _, got := range byGhost {
		if !got.Current() {
			return nil, ErrIndependentGroupTransition
		}
	}
	return byGhost, nil
}
