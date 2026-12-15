package relay

import (
	"context"
	"net"
	"strings"
	"testing"
)

func TestPublicRelayDestinationRefusesLocalAndSpecialAddressesBeforeSocket(t *testing.T) {
	for _, ip := range []string{
		"0.1.2.3", "10.1.2.3", "127.0.0.1", "169.254.1.1", "172.16.1.1",
		"192.168.1.1", "100.64.1.1", "192.0.2.1", "198.18.1.1",
		"198.51.100.1", "203.0.113.1", "224.0.0.1", "240.0.0.1",
		"::ffff:127.0.0.1", "::1", "fd00::1", "fe80::1",
	} {
		t.Run(ip, func(t *testing.T) {
			_, err := ConnectRelayMediaContext(
				context.Background(), &net.UDPAddr{IP: net.ParseIP(ip), Port: 3478},
				WithPublicIPv4(true),
				WithPacketConn(func(*net.UDPAddr) (net.PacketConn, error) {
					t.Fatal("a rejected destination reached the socket factory")
					return nil, nil
				}),
			)
			if err == nil || !strings.Contains(err.Error(), "relay destination is not external IPv4") {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestPublicRelayDestinationAcceptsOrdinaryIPv4WithoutDialing(t *testing.T) {
	if !isPublicRelayIPv4(&net.UDPAddr{IP: net.ParseIP("1.1.1.1"), Port: 3478}) {
		t.Fatal("ordinary external IPv4 should pass the address policy")
	}
}
