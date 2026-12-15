package signalling

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/livekit/protocol/logger"
	"github.com/pion/webrtc/v4"
)

func TestPinnedWebSocketRefusalPreservesOriginalStatus(t *testing.T) {
	for _, tc := range []struct {
		status    int
		temporary bool
	}{{302, false}, {401, false}, {403, false}, {404, false}, {429, false}, {500, false}, {502, true}, {503, true}, {504, true}} {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			listener, err := net.Listen("tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			server := &httptest.Server{Listener: listener, Config: &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.Header.Get("Authorization") != "Bearer local-fixture" {
					t.Error("request lost its scoped fixture credential")
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte("opaque-fixture-response-body"))
			})}}
			server.Start()
			defer server.Close()
			tr := NewSignalTransportWebSocket(SignalTransportWebSocketParams{
				Logger: logger.GetLogger(), Signalling: NewSignalling(SignallingParams{}),
			})
			task, stop := context.WithTimeout(context.Background(), 2*time.Second)
			defer stop()
			err = tr.Join(task, server.URL, "local-fixture", ConnectParams{PinSignallingURL: true}, nil, webrtc.SessionDescription{})
			var failure *PinnedHandshakeFailure
			if !errors.As(err, &failure) || failure.status != tc.status || failure.TemporaryHTTPFailure() != tc.temporary ||
				strings.Contains(err.Error(), "fixture") {
				t.Fatalf("incorrect classification for %d: %v", tc.status, err)
			}
		})
	}
}
