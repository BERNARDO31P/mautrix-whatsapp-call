package relay

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/pion/datachannel"
	"github.com/pion/dtls/v3"
	"github.com/pion/dtls/v3/pkg/crypto/selfsign"
	"github.com/pion/sctp"
)

// This is a synthetic loopback path using the production relay client and real
// UDP, DTLS, SCTP and DataChannel, including a blocked read during local
// cancellation. It does not certify WhatsApp relay behavior.
func TestRelayMediaLoopbackRoundTrip(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	cert, err := selfsign.GenerateSelfSignedWithDNS("relay-fixture")
	if err != nil {
		t.Fatal(err)
	}
	listener, err := dtls.ListenWithOptions("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)},
		dtls.WithCertificates(cert), dtls.WithClientAuth(dtls.RequireAnyClientCert))
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	request, response, finished := []byte("synthetic relay packet"), []byte("synthetic relay reply"), []byte("ok")
	result := make(chan error, 1)
	acknowledged := make(chan struct{})
	releasePeer := make(chan struct{})
	defer func() {
		select {
		case <-releasePeer:
		default:
			close(releasePeer)
		}
	}()
	go func() {
		result <- func() error {
			raw, err := listener.Accept()
			if err != nil {
				return fmt.Errorf("accept synthetic relay: %w", err)
			}
			defer raw.Close()
			if err = raw.SetDeadline(deadline); err != nil {
				return err
			}
			if err = raw.(*dtls.Conn).HandshakeContext(ctx); err != nil {
				return fmt.Errorf("server DTLS handshake: %w", err)
			}
			assoc, err := sctp.ServerWithOptions(sctp.WithNetConn(raw))
			if err != nil {
				return fmt.Errorf("server SCTP association: %w", err)
			}
			defer assoc.Close()
			stream, err := assoc.OpenStream(0, sctp.PayloadTypeWebRTCBinary)
			if err != nil {
				return err
			}
			applyMediaReliability(stream)
			dc, err := datachannel.Client(stream, mediaDataChannelConfig())
			if err != nil {
				return err
			}
			if err := dc.SetReadDeadline(deadline); err != nil {
				return err
			}
			got := make([]byte, 64)
			n, isText, err := dc.ReadDataChannel(got)
			if err != nil {
				return err
			}
			if isText || !bytes.Equal(got[:n], request) {
				return fmt.Errorf("wrong client payload or message type")
			}
			if _, err = dc.WriteDataChannel(response, false); err != nil {
				return err
			}
			// Wait for the client to read the asynchronous SCTP send before
			// closing the association.
			n, isText, err = dc.ReadDataChannel(got)
			if err != nil {
				return err
			}
			if isText || !bytes.Equal(got[:n], finished) {
				return fmt.Errorf("wrong acknowledgement or message type")
			}
			close(acknowledged)
			// Keep a silent but still connected peer until the client has
			// demonstrated that its own lifetime cancellation interrupts I/O.
			select {
			case <-releasePeer:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}()
	}()
	channel, err := ConnectRelayMediaContext(ctx, listener.Addr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer channel.Abort()
	callCtx, endCall := context.WithCancel(ctx)
	defer endCall()
	channel.BindLifetime(callCtx)
	if err := channel.dc.SetReadDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if _, err := channel.Send(request); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 64)
	if n, err := channel.Recv(buf); err != nil || !bytes.Equal(buf[:n], response) {
		t.Fatalf("relay read got %q, %v", buf[:n], err)
	}
	if _, err := channel.Send(finished); err != nil {
		t.Fatal(err)
	}
	select {
	case <-acknowledged:
	case err := <-result:
		t.Fatalf("relay peer stopped before final acknowledgement: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	pendingRead := make(chan error, 1)
	go func() {
		_, err := channel.Recv(make([]byte, 64))
		pendingRead <- err
	}()
	endCall()
	select {
	case err := <-pendingRead:
		if err == nil {
			t.Fatal("canceled relay read returned a packet")
		}
	case <-time.After(time.Second):
		t.Fatal("canceling the established relay did not interrupt its read")
	}
	close(releasePeer)
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
