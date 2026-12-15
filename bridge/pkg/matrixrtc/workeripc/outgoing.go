package workeripc

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
)

const admissionBudget = 50 * time.Second

var (
	ErrOutgoingUnavailable = errors.New("outgoing MatrixRTC admission is unavailable")
	ErrReplayed            = errors.New("duplicate or replayed call")
	ErrDialFence           = errors.New("MatrixRTC call changed before dial")
)

type ReplayBarrier interface {
	Contains(login, call string) (bool, error)
	Register(ctx context.Context, login, call string) (bool, error)
}

// OutgoingSetup prepares a dial in the existing connector protocol. It does not
// send it. Live identity/gateway callbacks come from the owning worker, not
// the request; they are local generation guards, safe on the IPC write path.
type OutgoingSetup struct {
	Gate             *admission.Gate
	DeviceQuery      trust.Query
	ValidatedDevices trust.Store
	Replay           ReplayBarrier
	Current          func() bool
	PrepareVideo     func(context.Context) error
	CheckTransport   func([]json.RawMessage) error
	Join             OutgoingJoin
}

// Outgoing owns the permit for exactly one login/call and expected membership
// observation. A durable marker was written before this permit was returned.
type Outgoing struct {
	dial          rtcwire.Message
	remote        admission.Peer
	gate          *admission.Gate
	check         admission.Check
	proof         admission.DeviceProof
	trustEvidence trust.Result
	current       func() bool
	deadline      time.Time
	parent        context.Context
	used          *atomic.Bool
}

func (o Outgoing) Peer() admission.Peer { return o.remote }

// WriteDial is for the owning call loop only, once. The IPC peer rechecks
// the observation and identity at the point of writing the dial frame. Bytes
// already submitted cannot be recalled; a live call must watch for revocation.
func (o Outgoing) WriteDial(ctx context.Context, peer *rtcwire.Peer) error {
	if peer == nil || o.gate == nil || o.current == nil || o.used == nil {
		return ErrOutgoingUnavailable
	}
	if !o.used.CompareAndSwap(false, true) {
		return ErrReplayed
	}
	if err := o.parent.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithDeadline(ctx, o.deadline)
	defer cancel()
	stop := context.AfterFunc(o.parent, cancel)
	defer stop()
	sent, err := peer.SendContextIfCurrent(ctx, o.dial, func() bool {
		return o.parent.Err() == nil && o.isCurrent()
	})
	if err != nil {
		return err
	}
	if !sent {
		return ErrDialFence
	}
	return nil
}

func (o Outgoing) isCurrent() bool {
	if !o.current() {
		return false
	}
	peer, err := o.gate.FinishDial(o.check, o.proof)
	return err == nil && peer == o.remote
}

func (s OutgoingSetup) Prepare(parent context.Context, req rtcwire.Message) (Outgoing, error) {
	if req.Type != "outgoing" || !validCall(req) || s.Gate == nil || s.DeviceQuery == nil ||
		s.ValidatedDevices == nil || s.Replay == nil || s.Current == nil {
		return Outgoing{}, ErrOutgoingUnavailable
	}
	ctx, cancel := context.WithTimeout(parent, admissionBudget)
	defer cancel()
	deadline, _ := ctx.Deadline()
	if err := ctx.Err(); err != nil {
		return Outgoing{}, err
	}
	if !s.Current() {
		return Outgoing{}, ErrDialFence
	}
	format := membership.MSC
	if req.MembershipFormat == "room_state" {
		format = membership.RoomState
	}
	if !s.Gate.MatchesCall(req.RoomID, req.SlotID, req.GhostMXID, req.ExpectedUserMXID, req.ExpectedDevice, format) {
		return Outgoing{}, admission.ErrTopology
	}
	seen, err := s.Replay.Contains(req.LoginID, req.CallID)
	if err != nil {
		return Outgoing{}, err
	}
	if seen {
		return Outgoing{}, ErrReplayed
	}
	signing, err := base64.RawStdEncoding.Strict().DecodeString(req.ExpectedSigningKey)
	if err != nil || len(signing) != 32 {
		return Outgoing{}, admission.ErrDevice
	}
	identity, err := base64.RawStdEncoding.Strict().DecodeString(req.ExpectedIdentityKey)
	if err != nil || len(identity) != 32 {
		return Outgoing{}, admission.ErrDevice
	}
	check, err := s.Gate.BeginDial(admission.Invitation{User: req.ExpectedUserMXID, Device: req.ExpectedDevice,
		EventID: req.MemberEvent, JoinID: req.MemberJoinID, JoinMS: req.MemberJoinTS,
		SigningKey: [32]byte(signing), IdentityKey: [32]byte(identity)})
	if err != nil {
		return Outgoing{}, err
	}
	if s.CheckTransport != nil {
		if e := s.CheckTransport(check.ObservedTransports()); e != nil {
			return Outgoing{}, e
		}
	}
	r, err := trust.Refresh(ctx, s.DeviceQuery, s.ValidatedDevices, req.ExpectedUserMXID, req.ExpectedDevice)
	if err != nil {
		return Outgoing{}, err
	}
	remote, err := s.Gate.FinishDial(check, r.Proof)
	if err != nil {
		return Outgoing{}, err
	}
	out := Outgoing{
		dial:   rtcwire.Message{Type: "dial", CallID: req.CallID, Video: outgoingVideo(req, check.ObservedIntent()), Intent: "audio"},
		remote: remote, gate: s.Gate, check: check, proof: r.Proof, trustEvidence: r, current: s.Current, deadline: deadline, parent: parent, used: new(atomic.Bool),
	}
	if out.dial.Video {
		out.dial.Intent = "video"
		if s.PrepareVideo == nil {
			return Outgoing{}, ErrOutgoingUnavailable
		}
		if err := s.PrepareVideo(ctx); err != nil {
			return Outgoing{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return Outgoing{}, err
	}
	if !out.isCurrent() {
		return Outgoing{}, ErrDialFence
	}
	recorded, err := s.Replay.Register(ctx, req.LoginID, req.CallID)
	if err != nil {
		return Outgoing{}, err
	}
	if !recorded {
		return Outgoing{}, ErrReplayed
	}
	if err := ctx.Err(); err != nil {
		return Outgoing{}, err
	}
	if !out.isCurrent() {
		return Outgoing{}, ErrDialFence
	}
	return out, nil
}

func outgoingVideo(req rtcwire.Message, memberIntent string) bool {
	switch req.Intent {
	case "audio":
		return false
	case "video":
		return true
	case "auto":
		return memberIntent != "audio" && memberIntent != "m.audio"
	default:
		return req.Video
	}
}
