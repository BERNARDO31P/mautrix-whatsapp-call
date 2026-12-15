// Package workeripc is the Go candidate's front door for the existing bridge
// wire. An actual authenticated MatrixRTC backend must be bound before calls
// are enabled. Health and readiness never reserve slots or record replay.
package workeripc

import (
	"context"
	"errors"
	"net"
	"strings"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

const firstFrameBudget = 5 * time.Second
const replyBudget = 2 * time.Second

// CutoverReadinessID is specific to the Go worker; a native socket's
// generic health response cannot satisfy a Go switch preflight.
const CutoverReadinessID = "go-cutover-readiness-v1"

var ErrFirstFrame = errors.New("invalid first MatrixRTC worker frame")

type Backend interface {
	// IncomingReady must be a bounded local check only; it is not room
	// admission and must not mutate state.
	IncomingReady() bool
	// Handle owns authorization, replay persistence at its boundary, and
	// teardown of any call action it undertakes. The peer already consumed
	// one request. It must watch ctx and must not allow a second owner.
	Handle(context.Context, rtcwire.Message, *rtcwire.Peer) error
}

// streamBackend can interrupt a private connection's sole blocking reader
// without mutating another call or enabling remote access.
type streamBackend interface {
	Backend
	HandleStream(context.Context, rtcwire.Message, *rtcwire.Peer, func()) error
}

type Frontend struct {
	CallsEnabled bool
	Backend      Backend
	CutoverReady func() bool
}

// Serve handles one accepted, trusted local connection and closes it on
// return. The development frontend intentionally has no live backend by
// default and cannot be represented as a working replacement daemon.
func (f Frontend) Serve(ctx context.Context, stream net.Conn) error {
	defer stream.Close()
	if err := ctx.Err(); err != nil {
		return err
	}
	// Closing cannot be overwritten by a setup or per-frame deadline.
	stop := context.AfterFunc(ctx, func() { _ = stream.Close() })
	defer stop()
	deadline := time.Now().Add(firstFrameBudget)
	if end, ok := ctx.Deadline(); ok && end.Before(deadline) {
		deadline = end
	}
	if err := stream.SetReadDeadline(deadline); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	req, err := rtcwire.Read(stream)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := stream.SetReadDeadline(time.Time{}); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// If cancellation raced clearing the initial read deadline above,
	// neither diagnostics nor a backend may proceed past the checks below.
	peer := rtcwire.NewPeer(stream, stream)
	reply := func(kind, reason string) error {
		replyCtx, cancel := context.WithTimeout(ctx, replyBudget)
		defer cancel()
		return peer.SendContext(replyCtx, rtcwire.Message{Type: kind, CallID: req.CallID, Reason: reason})
	}
	if req.Type == "ping" && req.CallID == "health" {
		return reply("pong", "")
	}
	if req.Type == "ping" && req.CallID == CutoverReadinessID {
		if f.CallsEnabled && f.Backend != nil && f.CutoverReady != nil && f.CutoverReady() {
			return reply(rtcwire.IncomingReady, "")
		}
		return reply("error", "")
	}
	if req.Type == "ping" && req.CallID == rtcwire.IncomingReadinessID {
		if f.CallsEnabled && f.Backend != nil && f.Backend.IncomingReady() {
			return reply(rtcwire.IncomingReady, "")
		}
		return reply("error", "")
	}
	if !validCall(req) {
		return ErrFirstFrame
	}
	if !f.CallsEnabled {
		return reply("error", "RTC calls disabled by configuration")
	}
	if f.Backend == nil {
		return reply("error", "Go MatrixRTC call backend is not configured")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if b, ok := f.Backend.(streamBackend); ok {
		return b.HandleStream(ctx, req, peer, func() { _ = stream.SetReadDeadline(time.Now()) })
	}
	return f.Backend.Handle(ctx, req, peer)
}

func validCall(req rtcwire.Message) bool {
	if (req.Type != "incoming" && req.Type != "outgoing") || req.CallID == "" || req.LoginID == "" ||
		!strings.HasPrefix(req.RoomID, "!") || !strings.HasPrefix(req.GhostMXID, "@") || !strings.HasPrefix(req.ExpectedUserMXID, "@") ||
		req.GhostMXID == req.ExpectedUserMXID || req.SlotID == "" || (req.MembershipFormat != "msc" && req.MembershipFormat != "room_state") ||
		req.Peer == "" || len(req.Data) != 0 {
		return false
	}
	if req.Type == "outgoing" && (req.ExpectedDevice == "" || !rtcwire.ValidDeviceKey(req.ExpectedSigningKey) || !rtcwire.ValidDeviceKey(req.ExpectedIdentityKey)) {
		return false
	}
	if req.Peer == "call-link" {
		// A link is an exclusive room opened using a one-use reservation.
		// The connector supplies a concrete authenticated invite/join,
		// never an unscoped provider token or a group portal identifier.
		return req.Type == "outgoing" && !req.Group && req.GroupJID == "" &&
			req.BridgeBotMXID == req.GhostMXID && req.SlotID == "m.call#room" &&
			strings.HasPrefix(req.MemberEvent, "$") && req.MemberJoinID != ""
	}
	if req.Group {
		return len(req.GroupJID) >= 6 && strings.HasSuffix(req.GroupJID, "@g.us") && req.Peer == req.GroupJID
	}
	return req.GroupJID == ""
}
