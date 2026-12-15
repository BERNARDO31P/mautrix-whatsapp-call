package relay

import (
	"errors"
	"net"
)

// openMediaSocket transfers ownership of a custom socket only on success.
// The default preserves the relay address family rather than forcing IPv4.
func openMediaSocket(factory func(*net.UDPAddr) (net.PacketConn, error), relayAddr *net.UDPAddr) (net.PacketConn, error) {
	if relayAddr == nil {
		return nil, errors.New("missing relay address")
	}
	if factory == nil {
		network, bindIP := "udp6", net.IPv6unspecified
		if relayAddr.IP.To4() != nil {
			network, bindIP = "udp4", net.IPv4zero
		}
		return net.ListenUDP(network, &net.UDPAddr{IP: bindIP})
	}
	conn, err := factory(relayAddr)
	if err != nil {
		if conn != nil {
			_ = conn.Close()
		}
		return nil, err
	}
	if conn == nil {
		return nil, errors.New("media packet conn factory returned no socket")
	}
	return conn, nil
}
