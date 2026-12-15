package workeripc

import (
	"context"
	"errors"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
)

const incomingAnswerBudget = 110 * time.Second

var ErrIncomingUnavailable = errors.New("incoming MatrixRTC call setup is not available")
var ErrUnverifiedPickup = errors.New("incoming MatrixRTC pickup evidence is not current")

type IncomingSetup struct {
	Gate             *admission.Gate
	Replay           ReplayBarrier
	DeviceQuery      trust.Query
	ValidatedDevices trust.Store
	Current          func() bool
	// Slots/SlotBackend are mandatory for MSC. They are not used in the
	// legacy room-state dialect, which owns its own membership leave journal.
	Slots       *SlotJournal
	SlotBackend SlotBackend
	StableSlot  bool
	Join        IncomingJoin
}

type PickupDecision struct {
	// The trusted Matrix adapter validated the exact invite/response relation
	// and the accepting device, never wire fields from the WhatsApp connector.
	Room, Slot, Invitation                               string
	Peer                                                 admission.Peer
	Device                                               trust.Result
	ExplicitAccept, ExplicitDecline                      bool
	TransportReady, LocalPublicationsReady, PeerKeyReady bool
	// Muted/not published media is not required. Actively advertised media
	// has to yield actual decoded samples after authentication, not PLC only.
	MicActive, MicDecoded, CameraActive, CameraDecoded bool
	// True while the same tracks and transport used for this probe are live.
	Current func() bool
}

type IncomingCall interface {
	ConnectedCall
	InvitationID() string
	Controller() admission.Peer
	WaitPickup(context.Context) (PickupDecision, error)
}

type IncomingJoin func(task, lifetime context.Context, req rtcwire.Message) (IncomingCall, error)

type IncomingHooks struct {
	// Ready is a local fast check of actual supported runtime/device state.
	Ready func() bool
	Setup func(task, lifetime context.Context, req rtcwire.Message) (IncomingSetup, error)
	// Join is the authorized Matrix preparation path, including ring and exact
	// invitation correlation. It must return any partial owner for cleanup.
	Join IncomingJoin
}

func (c CallLoop) IncomingReady() bool {
	return c.Incoming.Ready != nil && c.Incoming.Setup != nil && c.Incoming.Ready()
}

func (p PickupDecision) forInvite(req rtcwire.Message, invitation string) bool {
	return invitation != "" && p.Invitation == invitation && p.Room == req.RoomID && p.Slot == req.SlotID &&
		p.Peer.User == req.ExpectedUserMXID && p.Peer.Device != "" &&
		(req.ExpectedDevice == "" || req.ExpectedDevice == p.Peer.Device) && p.Current != nil && p.Current() &&
		p.ExplicitAccept != p.ExplicitDecline
}

func (p PickupDecision) mediaReady() bool {
	return p.TransportReady && p.LocalPublicationsReady && p.PeerKeyReady &&
		(!p.MicActive || p.MicDecoded) && (!p.CameraActive || p.CameraDecoded)
}

func (c CallLoop) incoming(ctx context.Context, req rtcwire.Message, peer *rtcwire.Peer, interrupt func()) (err error) {
	if !validCall(req) || req.Type != "incoming" || !c.IncomingReady() || peer == nil || interrupt == nil {
		return ErrIncomingUnavailable
	}
	g := startGateway(ctx, req.CallID, peer.Read, interrupt)
	defer g.Close()
	var cleanup, slotCleanup error
	defer func() {
		if !g.Live() && errors.Is(g.failure(), ErrGatewayEnded) {
			err = nil
		}
		err = errors.Join(err, cleanup, slotCleanup)
	}()
	task, cancel := context.WithTimeout(g.Context(), incomingAnswerBudget)
	defer cancel()
	setup, err := c.Incoming.Setup(task, g.Context(), req)
	if err != nil {
		return err
	}
	if setup.Gate == nil || !setup.Gate.IncomingMode() || setup.Replay == nil || setup.Current == nil ||
		setup.DeviceQuery == nil || setup.ValidatedDevices == nil {
		return ErrIncomingUnavailable
	}
	format := membership.RoomState
	if req.MembershipFormat == "msc" {
		format = membership.MSC
	}
	if !setup.Gate.MatchesCall(req.RoomID, req.SlotID, req.GhostMXID, req.ExpectedUserMXID, req.ExpectedDevice, format) {
		return ErrIncomingUnavailable
	}
	live := func() bool { return g.Live() && setup.Current() }
	empty := func() bool { return live() && setup.Gate.MayPresentIncomingRing() == nil }
	if !empty() {
		return ErrUnverifiedPickup
	}
	seen, err := setup.Replay.Contains(req.LoginID, req.CallID)
	if err != nil {
		return err
	}
	if seen {
		return ErrReplayed
	}
	answered := false
	if format == membership.MSC {
		if setup.Slots == nil || setup.SlotBackend == nil {
			return ErrIncomingUnavailable
		}
		if err = setup.Slots.Recover(task, setup.SlotBackend, req.RoomID, req.SlotID, req.GhostMXID); err != nil {
			return err
		}
		owned, createErr := setup.Slots.PrepareIncomingSlot(task, setup.SlotBackend, req, setup.StableSlot, empty)
		if owned {
			defer func() {
				now := time.Now()
				deadline := now.Add(30 * time.Second)
				if !answered {
					if remaining, _ := task.Deadline(); remaining.Before(deadline) {
						deadline = remaining
					}
				}
				recoverCtx, stop := context.WithDeadline(context.WithoutCancel(ctx), deadline)
				defer stop()
				slotCleanup = setup.Slots.Recover(recoverCtx, setup.SlotBackend, req.RoomID, req.SlotID, req.GhostMXID)
			}()
		}
		if createErr != nil {
			return createErr
		}
	}
	if !empty() || task.Err() != nil {
		return ErrUnverifiedPickup
	}
	fresh, err := setup.Replay.Register(task, req.LoginID, req.CallID)
	if err != nil {
		return err
	}
	if !fresh {
		return ErrReplayed
	}
	if !empty() || task.Err() != nil {
		return ErrUnverifiedPickup
	}
	join := setup.Join
	if join == nil {
		join = c.Incoming.Join
	}
	if join == nil {
		return ErrIncomingUnavailable
	}
	call, err := join(task, g.Context(), req)
	if call != nil {
		defer func() { cleanup = call.Close() }()
	}
	if err != nil {
		return err
	}
	if call == nil || !live() || task.Err() != nil {
		return ErrUnverifiedPickup
	}
	invitation := call.InvitationID()
	decision, err := call.WaitPickup(task)
	if err != nil {
		return err
	}
	if !decision.forInvite(req, invitation) || task.Err() != nil || !live() {
		return ErrUnverifiedPickup
	}
	var check admission.PickupCheck
	if decision.ExplicitAccept {
		if !decision.mediaReady() {
			return ErrUnverifiedPickup
		}
		check, err = setup.Gate.PinPickup(call.Controller(), decision.Peer)
		if err != nil {
			return err
		}
	}
	// The separately approved device and master pin are checked again after
	// the acceptance/probe, never inferred by an already connected SFU.
	proof, err := trust.Refresh(task, setup.DeviceQuery, setup.ValidatedDevices, decision.Peer.User, decision.Peer.Device)
	if err != nil {
		return err
	}
	if !decision.Device.Same(proof) {
		return ErrUnverifiedPickup
	}
	current := func() bool {
		if !live() || !decision.Current() || task.Err() != nil {
			return false
		}
		return decision.ExplicitDecline || check.Current(proof.Proof)
	}
	if decision.ExplicitDecline {
		sent, err := peer.SendContextIfCurrent(task, rtcwire.Message{CallID: req.CallID, Type: "reject"}, current)
		if err != nil {
			return err
		}
		if !sent {
			return ErrUnverifiedPickup
		}
		return nil
	}
	// Intake may buffer connected media from the provider once the answer is
	// sent. We do not call the forwarding loop until the actual answer write.
	if !g.advance(ingressBeforeDial, ingressConnected) {
		return g.failure()
	}
	sent, err := peer.SendContextIfCurrent(task, rtcwire.Message{CallID: req.CallID, Type: "answer"}, current)
	if err != nil {
		return err
	}
	if !sent {
		return ErrUnverifiedPickup
	}
	answered = true
	cancel()
	return call.Run(g.Context(), g, peer)
}
