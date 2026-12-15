package relay

import (
	"errors"
	"net"
	"testing"
	"time"
)

func TestDefaultMediaSocketAddressFamily(t *testing.T) {
	for _, ip := range []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback} {
		t.Run(ip.String(), func(t *testing.T) {
			socket, err := openMediaSocket(nil, &net.UDPAddr{IP: ip, Port: 3478})
			if err != nil {
				t.Fatal(err)
			}
			defer socket.Close()
			bound := socket.LocalAddr().(*net.UDPAddr).IP
			if (bound.To4() != nil) != (ip.To4() != nil) {
				t.Fatalf("bound %v for relay %v", bound, ip)
			}
		})
	}
}

func TestMediaSocketFactoryOwnership(t *testing.T) {
	addr := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 3478}
	if conn, err := openMediaSocket(func(*net.UDPAddr) (net.PacketConn, error) { return nil, nil }, addr); conn != nil || err == nil {
		t.Fatal("nil factory result accepted")
	}
	if conn, err := openMediaSocket(nil, nil); conn != nil || err == nil {
		t.Fatal("nil address accepted")
	}
	for _, fail := range []bool{false, true} {
		socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = socket.Close() })
		failure := errors.New("factory failed")
		calls := 0
		conn, err := openMediaSocket(func(a *net.UDPAddr) (net.PacketConn, error) {
			calls++
			if a != addr {
				t.Fatal("incorrect relay address")
			}
			if fail {
				return socket, failure
			}
			return socket, nil
		}, addr)
		if calls != 1 {
			t.Fatalf("factory called %d times", calls)
		}
		if fail {
			if conn != nil || !errors.Is(err, failure) {
				t.Fatalf("unexpected result %v %v", conn, err)
			}
			if err := socket.SetReadDeadline(time.Time{}); !errors.Is(err, net.ErrClosed) {
				t.Fatalf("failed factory socket not closed: %v", err)
			}
		} else if err != nil || conn != socket {
			t.Fatalf("socket ownership not transferred: %v", err)
		}
	}
}
