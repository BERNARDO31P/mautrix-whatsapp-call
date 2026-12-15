package workeripc

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"strings"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

var ErrWorkerWireSelfTest = errors.New("compiled Go MatrixRTC worker did not satisfy the local wire checks")

// WireSelfTest exercises the linked executable's real frontend over local
// in-memory connections. It does not open a Unix listener, read profile
// state, serve a real call, or establish live client interoperability.
func WireSelfTest(parent context.Context) error {
	if parent == nil || parent.Err() != nil {
		return ErrWorkerWireSelfTest
	}
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	netResult := func(f Frontend, request rtcwire.Message, want, reason string) error {
		left, right := net.Pipe()
		defer left.Close()
		defer right.Close()
		_ = right.SetDeadline(time.Now().Add(time.Second))
		completed := make(chan error, 1)
		go func() { completed <- f.Serve(ctx, left) }()
		if err := rtcwire.Write(right, request); err != nil {
			return errors.Join(ErrWorkerWireSelfTest, err)
		}
		m, err := rtcwire.Read(right)
		if err != nil || m.Type != want || m.CallID != request.CallID || !strings.Contains(m.Reason, reason) {
			return errors.Join(ErrWorkerWireSelfTest, err)
		}
		if _, err := rtcwire.Read(right); !errors.Is(err, io.EOF) {
			return errors.Join(ErrWorkerWireSelfTest, err)
		}
		select {
		case err := <-completed:
			return err
		case <-ctx.Done():
			return errors.Join(ErrWorkerWireSelfTest, ctx.Err())
		}
	}
	encode := base64.RawStdEncoding.EncodeToString
	key := [32]byte{1}
	public := encode(key[:])
	for _, enabled := range []bool{false, true, false} {
		front := Frontend{CallsEnabled: enabled}
		if err := netResult(front, rtcwire.Message{Type: "ping", CallID: "health"}, "pong", ""); err != nil {
			return err
		}
		if err := netResult(front, rtcwire.Message{Type: "ping", CallID: rtcwire.IncomingReadinessID}, "error", ""); err != nil {
			return err
		}
		reason := "RTC calls disabled by configuration"
		if enabled {
			reason = "Go MatrixRTC call backend is not configured"
		}
		for _, direction := range []string{"incoming", "outgoing"} {
			for _, format := range []string{"msc", "room_state"} {
				msg := rtcwire.Message{Type: direction, CallID: "self-test-call", LoginID: "self-test-login", RoomID: "!fixture:example.invalid",
					SlotID: "m.call#room", MembershipFormat: format, GhostMXID: "@ghost:example.invalid", ExpectedUserMXID: "@fixture:example.invalid",
					Peer: "123@s.whatsapp.net"}
				if direction == "outgoing" {
					msg.ExpectedDevice, msg.ExpectedSigningKey, msg.ExpectedIdentityKey = "SYNTHETIC", public, public
				}
				for range 2 {
					if err := netResult(front, msg, "error", reason); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}
