package connector

import (
	"context"
	"net"
	"os"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

// This is only a negative admission check, not proof that a worker is listening. The
// separate readiness handshake runs before provider preaccept.
func incomingRTCSocketPresent(path string) bool {
	if path == "" {
		return false
	}
	info, err := os.Stat(path)
	return err == nil && info.Mode()&os.ModeSocket != 0
}

func incomingRTCWorkerReady(parent context.Context, path string) bool {
	if parent.Err() != nil || !incomingRTCSocketPresent(path) {
		return false
	}
	// Fail closed on overload without making the provider's ordered call
	// queue wait on local IPC.
	select {
	case incomingRTCReadinessSlots <- struct{}{}:
		defer func() { <-incomingRTCReadinessSlots }()
	default:
		return false
	}
	return probeIncomingRTCWorker(parent, func(ctx context.Context) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", path)
	}, incomingRTCReadinessBudget)
}

const (
	incomingRTCReadinessBudget = 750 * time.Millisecond
)

var incomingRTCReadinessSlots = make(chan struct{}, 16)

// Unlike the health ping, readiness is affirmative only for an RTC-enabled
// worker with call handling switched on. Use the same deadline for dialing
// and framed I/O; a stale Unix socket, old worker or unanswered read denies.
func probeIncomingRTCWorker(parent context.Context, dial func(context.Context) (net.Conn, error), budget time.Duration) bool {
	ctx, cancel := context.WithTimeout(parent, budget)
	defer cancel()
	if ctx.Err() != nil {
		return false
	}
	conn, err := dial(ctx)
	if err != nil {
		return false
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	deadline, _ := ctx.Deadline()
	if conn.SetDeadline(deadline) != nil {
		return false
	}
	wire := rtcwire.NewPeer(conn, conn)
	if err := wire.SendContext(ctx, rtcwire.Message{Type: "ping", CallID: rtcwire.IncomingReadinessID}); err != nil {
		return false
	}
	reply, err := wire.Read()
	return err == nil && ctx.Err() == nil && reply.Type == rtcwire.IncomingReady && reply.CallID == rtcwire.IncomingReadinessID
}
