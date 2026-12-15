package relay

import (
	"net"
	"net/netip"
)

// Reject special-purpose destinations before opening a socket. The relay
// endpoints used by the calling stack are literal IPv4, not names that are
// resolved later. These checks are not an assertion of provider ownership.
var nonExternalIPv4 = [...]netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"),
}

func isPublicRelayIPv4(destination *net.UDPAddr) bool {
	if destination == nil || destination.Port < 1 || destination.Port > 65535 || destination.Zone != "" {
		return false
	}
	address, ok := netip.AddrFromSlice(destination.IP)
	if !ok {
		return false
	}
	address = address.Unmap()
	if !address.Is4() || !address.IsGlobalUnicast() || address.IsPrivate() {
		return false
	}
	for _, scope := range nonExternalIPv4 {
		if scope.Contains(address) {
			return false
		}
	}
	return true
}
