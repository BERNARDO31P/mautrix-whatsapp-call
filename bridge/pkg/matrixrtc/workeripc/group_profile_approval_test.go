//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/purpshell/meowcaller/rtp"
	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

func TestGroupPreflightRequiresCanonicalProviderAndExactPortalProfile(t *testing.T) {
	ctx := context.Background()
	req := rtcwire.Message{Type: "incoming", CallID: "group", LoginID: "login", RoomID: "!group:example.org", SlotID: "m.call#room",
		GhostMXID: "@bridge:example.org", BridgeBotMXID: "@bridge:example.org", ExpectedUserMXID: "@human:example.org",
		MembershipFormat: "msc", Peer: "123@g.us", GroupJID: "123@g.us", Group: true}
	controller := requestRoute(req)
	controller.Device = "HUMAN"
	yes := func() bool { return true }
	grant := GoBridgeRoomGrant{Route: controller, Current: yes, CleanupCurrent: yes}
	const ghost = "@known:example.org"
	makeBinding := func(device, mxid string) rtcwire.ParticipantBinding {
		return rtcwire.ParticipantBinding{Device: device, ParticipantID: rtp.FormatE2ESrtpParticipantID(device), GhostMXID: mxid}
	}
	bindings := []rtcwire.ParticipantBinding{makeBinding("9955:1@s.whatsapp.net", ghost), makeBinding("9955:2@s.whatsapp.net", ghost)}
	proposal := groupProbe("whatsapp_participant_roster", bindings[0])
	proposal.ParticipantBindings = bindings
	proposal.CallID = req.CallID
	principal := GroupPublisherPrincipal{Login: req.LoginID, Room: req.RoomID, Slot: req.SlotID, GroupJID: req.GroupJID,
		ProviderUser: "9955@s.whatsapp.net", Ghost: ghost}
	calls := 0
	lookup := func(_ context.Context, want GroupPublisherPrincipal) (GroupPublisherApproval, error) {
		calls++
		if want != principal {
			return GroupPublisherApproval{}, fmt.Errorf("unapproved portal participant")
		}
		got := want
		got.MatrixDevice = "PREPARED"
		return GroupPublisherApproval{Principal: got, Current: yes}, nil
	}
	got, e := PreflightGroupPublisherApprovals(ctx, req, proposal, grant, lookup)
	if e != nil || calls != 1 || len(got) != 1 || got[ghost].Principal.MatrixDevice != "PREPARED" {
		t.Fatalf("same canonical user was not bound to one exact profile: %v", e)
	}
	for _, v := range []struct {
		name     string
		bindings []rtcwire.ParticipantBinding
		err      error
	}{
		{"participant identity substituted", []rtcwire.ParticipantBinding{{Device: bindings[0].Device, ParticipantID: "fake", GhostMXID: ghost}}, ErrIndependentGroupTransition},
		{"different provider same ghost", []rtcwire.ParticipantBinding{bindings[0], makeBinding("5559:2@s.whatsapp.net", ghost)}, ErrIndependentGroupTransition},
		{"different ghost same provider", []rtcwire.ParticipantBinding{bindings[0], makeBinding(bindings[1].Device, "@other:example.org")}, ErrIndependentGroupTransition},
		{"unknown holder", []rtcwire.ParticipantBinding{makeBinding("5559:2@s.whatsapp.net", "@unknown:example.org")}, ErrIndependentGroupUnavailable},
	} {
		t.Run(v.name, func(t *testing.T) {
			bad := proposal
			bad.ParticipantBindings = v.bindings
			if _, e := PreflightGroupPublisherApprovals(ctx, req, bad, grant, lookup); !errors.Is(e, v.err) {
				t.Fatalf("wanted %v, got %v", v.err, e)
			}
		})
	}
	if _, e = PreflightGroupPublisherApprovals(ctx, req, proposal, grant, func(context.Context, GroupPublisherPrincipal) (GroupPublisherApproval, error) {
		p := principal
		p.Login = "another-login"
		p.MatrixDevice = "PREPARED"
		return GroupPublisherApproval{Principal: p, Current: yes}, nil
	}); !errors.Is(e, ErrIndependentGroupTransition) {
		t.Fatal("alternate portal identity accepted:", e)
	}
}

func TestGroupReofferCanChangeProviderDeviceButNotTheApprovedMatrixPublisher(t *testing.T) {
	old := []rtcwire.ParticipantBinding{{Device: "555:1@s.whatsapp.net", GhostMXID: "@known:example.org"}}
	another := []rtcwire.ParticipantBinding{{Device: "555:2@s.whatsapp.net", GhostMXID: "@known:example.org"},
		{Device: "555:3@s.whatsapp.net", GhostMXID: "@known:example.org"}}
	if !sameExistingGroupPublishers(old, another) {
		t.Fatal("same authorized publisher could not change provider device")
	}
	another[0].Device = "666:2@s.whatsapp.net"
	if sameExistingGroupPublishers(old, another) {
		t.Fatal("another provider account took over the known Matrix ghost")
	}
	another[0].Device, another[0].GhostMXID = old[0].Device, "@unseen:example.org"
	if sameExistingGroupPublishers(old, another) {
		t.Fatal("retirement continuity authorized a new Matrix ghost")
	}
}
