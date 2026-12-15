package connector

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

func TestProbeIncomingRTCWorkerRequiresAffirmativeReadiness(t *testing.T) {
	for _, tc := range []struct {
		kind, callID string
		want         bool
	}{
		{rtcwire.IncomingReady, rtcwire.IncomingReadinessID, true},
		{"pong", "health", false},
		{"error", rtcwire.IncomingReadinessID, false},
		{rtcwire.IncomingReady, "wrong-readiness-id", false},
		{"", "", false},
	} {
		t.Run(tc.kind+"-"+tc.callID, func(t *testing.T) {
			local, worker := net.Pipe()
			done := make(chan struct{})
			go func() {
				defer close(done)
				defer worker.Close()
				msg, err := rtcwire.Read(worker)
				if err != nil || msg.Type != "ping" || msg.CallID != rtcwire.IncomingReadinessID {
					t.Errorf("worker request = %+v, %v", msg, err)
					return
				}
				if tc.kind != "" {
					if err := rtcwire.Write(worker, rtcwire.Message{Type: tc.kind, CallID: tc.callID}); err != nil {
						t.Error(err)
					}
				}
			}()
			if got := probeIncomingRTCWorker(context.Background(), func(context.Context) (net.Conn, error) {
				return local, nil
			}, time.Second); got != tc.want {
				t.Fatalf("readiness = %v, want %v", got, tc.want)
			}
			<-done
		})
	}
	if probeIncomingRTCWorker(context.Background(), func(context.Context) (net.Conn, error) {
		return nil, errors.New("stale socket")
	}, time.Second) {
		t.Fatal("unreachable worker admitted")
	}
}

func TestProbeIncomingRTCWorkerRetiresBlockedRead(t *testing.T) {
	local, worker := net.Pipe()
	defer worker.Close()
	read := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_, _ = rtcwire.Read(worker)
		close(read)
		cancel()
	}()
	if probeIncomingRTCWorker(ctx, func(context.Context) (net.Conn, error) {
		return local, nil
	}, time.Second) {
		t.Fatal("canceled readiness admitted")
	}
	<-read
}
