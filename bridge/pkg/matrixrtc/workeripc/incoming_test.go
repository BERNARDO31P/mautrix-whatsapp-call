package workeripc

import (
	"context"
	"errors"
	"io"
	"os"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/replay"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
)

type incomingCallFixture struct {
	*connectedFixture
	own    admission.Peer
	decide func(context.Context) (PickupDecision, error)
}

func (c incomingCallFixture) InvitationID() string       { return "$real-invite" }
func (c incomingCallFixture) Controller() admission.Peer { return c.own }
func (c incomingCallFixture) WaitPickup(ctx context.Context) (PickupDecision, error) {
	return c.decide(ctx)
}

func incomingFixture(t *testing.T) (rtcwire.Message, *signedDeviceFixture, IncomingSetup, admission.Peer, admission.Peer) {
	t.Helper()
	req := request("incoming", "incoming-script")
	req.MembershipFormat = "room_state"
	f := signedOutgoing(t)
	fresh, err := trust.Check(f.local, f.response)
	if err != nil || !fresh.Proof.Confirmed || fresh.Proof.User != req.ExpectedUserMXID {
		t.Fatal("fixture identity does not match incoming call")
	}
	controller := admission.Peer{User: req.GhostMXID, Device: "GHOST", Member: req.GhostMXID + ":GHOST", JoinMS: 10}
	remote := admission.Peer{User: req.ExpectedUserMXID, Device: f.request.ExpectedDevice, Member: req.ExpectedUserMXID + ":" + f.request.ExpectedDevice, JoinMS: 20}
	g, err := admission.New(admission.Config{Room: req.RoomID, Slot: req.SlotID, Format: membership.RoomState, ControllerUser: controller.User,
		ControllerDevice: controller.Device, RemoteUser: remote.User, Incoming: true, FeedEpoch: 3})
	if err != nil {
		t.Fatal(err)
	}
	if err = g.Observe(testRoomView(1, nil)); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err = os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	r, err := replay.OpenExisting(dir, replay.DefaultRetention)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	setup := IncomingSetup{Gate: g, Replay: r, DeviceQuery: f, ValidatedDevices: f, Current: func() bool { return true }}
	return req, f, setup, controller, remote
}

func testRoomView(revision uint64, who []membership.Candidate) admission.Views {
	return admission.Views{Epoch: 3, Revision: revision, ExpiresAt: time.Now().Add(time.Minute), PrimarySeeded: true, AlternateSeeded: true,
		PrimaryLive: true, AlternateLive: true, RoomJoined: true, RoomEncrypted: true, SlotOpenForPerMemberCall: true, Primary: who}
}

func incomingMembers(req rtcwire.Message, pins ...admission.Peer) []membership.Candidate {
	out := make([]membership.Candidate, 0, len(pins))
	for _, p := range pins {
		out = append(out, membership.Candidate{Room: req.RoomID, Slot: req.SlotID, Sender: p.User, Device: p.Device, MemberID: p.Member,
			StickyKey: p.Member, JoinedAtMS: p.JoinMS, Application: "m.call", DeviceKind: membership.Decrypted})
	}
	return out
}

func TestIncomingCallRequiresActualAcceptanceActivatedMediaAndExactPeerProof(t *testing.T) {
	for _, which := range []string{"accepted", "missing-decoded-video", "wrong-invite", "updated-observation", "declined"} {
		t.Run(which, func(t *testing.T) {
			req, f, setup, local, remote := incomingFixture(t)
			proof, err := trust.Check(f.local, f.response)
			if err != nil {
				t.Fatal(err)
			}
			currentRows := incomingMembers(req, local, remote)
			if which == "updated-observation" {
				f.afterQuery = func() {
					rows := incomingMembers(req, local, remote)
					if err := setup.Gate.Observe(testRoomView(3, rows)); err != nil {
						panic(err)
					}
				}
			}
			session := &connectedFixture{run: func(ctx context.Context, g *GatewayIngress, _ *rtcwire.Peer) error {
				_, err := g.Read(ctx)
				return err
			}}
			decisionReady := make(chan struct{})
			c := CallLoop{Incoming: IncomingHooks{
				Ready: func() bool { return true },
				Setup: func(context.Context, context.Context, rtcwire.Message) (IncomingSetup, error) { return setup, nil },
				Join: func(context.Context, context.Context, rtcwire.Message) (IncomingCall, error) {
					seen, err := setup.Replay.Contains(req.LoginID, req.CallID)
					if err != nil || !seen {
						return nil, errors.New("room joined before durable request admission")
					}
					return incomingCallFixture{connectedFixture: session, own: local, decide: func(ctx context.Context) (PickupDecision, error) {
						select {
						case <-ctx.Done():
							return PickupDecision{}, ctx.Err()
						case <-decisionReady:
						}
						if which != "declined" {
							if err := setup.Gate.Observe(testRoomView(2, currentRows)); err != nil {
								return PickupDecision{}, err
							}
						}
						decision := PickupDecision{Room: req.RoomID, Slot: req.SlotID, Invitation: "$real-invite", Peer: remote,
							Device: proof, ExplicitAccept: which != "declined", ExplicitDecline: which == "declined", TransportReady: true, LocalPublicationsReady: true,
							PeerKeyReady: true, MicActive: true, MicDecoded: true, CameraActive: true, CameraDecoded: which != "missing-decoded-video", Current: func() bool { return true }}
						if which == "wrong-invite" {
							decision.Invitation = "$previous"
						}
						return decision, nil
					}}, nil
				},
			}}
			if !c.IncomingReady() {
				t.Fatal("complete fixture not ready")
			}
			wire, done := openOutgoing(t, req, c)
			// Only releasing the exact authenticated acceptance lets this fixture
			// send any answer/reject frame to the existing WhatsApp connector.
			close(decisionReady)
			msg, err := rtcwire.Read(wire)
			switch which {
			case "accepted":
				if err != nil || msg.Type != "answer" || msg.CallID != req.CallID {
					t.Fatal("authorized peer did not answer")
				}
				if err = rtcwire.Write(wire, rtcwire.Message{Type: "ended", CallID: req.CallID}); err != nil {
					t.Fatal(err)
				}
				if err = <-done; err != nil {
					t.Fatal(err)
				}
			case "declined":
				if err != nil || msg.Type != "reject" || msg.CallID != req.CallID {
					t.Fatal("confirmed explicit decline was not propagated")
				}
				if err = <-done; err != nil {
					t.Fatal(err)
				}
			default:
				if !errors.Is(err, io.EOF) {
					t.Fatal("invalid pickup emitted a provider action")
				}
				if err = <-done; !errors.Is(err, ErrUnverifiedPickup) {
					t.Fatalf("pickup guard did not explain rejection: %v", err)
				}
			}
			if session.closed.Load() != 1 {
				t.Fatal("incoming setup owner not closed")
			}
		})
	}
}
