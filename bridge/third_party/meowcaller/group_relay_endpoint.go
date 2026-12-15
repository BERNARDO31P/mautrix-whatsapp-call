package meowcaller

import (
	"fmt"
	"net"
)

// Match the signalled address as well as the relay class and name. A relay
// name may occur more than once in the same snapshot.
func matchesGroupRelayEndpoint(current *relayEndpoint, candidate *groupCallRelayEndpoint) bool {
	return current != nil && candidate != nil && len(current.addresses) > 0 &&
		candidate.RelayName == current.relayName && candidate.IsFNA == current.isFNA &&
		candidate.IPv4 == current.addresses[0].ipv4 && candidate.Port == current.addresses[0].port
}

// The identity used by migration and allocation excludes credential references,
// which can legitimately rotate between snapshots, but must be unambiguous
// within one authoritative snapshot.
type groupRelayEndpointIdentity struct {
	name string
	fna  bool
	ipv4 string
	port uint16
}

func validateGroupRelayEndpointDuplicates(update *groupCallRelay) error {
	if update == nil {
		return nil
	}
	seen := make(map[groupRelayEndpointIdentity]groupCallRelayEndpoint, len(update.Endpoints))
	for _, candidate := range update.Endpoints {
		if candidate.IPv4 == "" || candidate.Port == 0 {
			continue
		}
		identity := groupRelayEndpointIdentity{candidate.RelayName, candidate.IsFNA, candidate.IPv4, candidate.Port}
		if prior, ok := seen[identity]; ok && prior != candidate {
			return fmt.Errorf("meowcaller: conflicting group relay endpoint records")
		}
		seen[identity] = candidate
	}
	return nil
}

// Resolve against the current snapshot, never against stale credential IDs
// on the connected endpoint. A missing endpoint permits migration; an invalid
// or ambiguous match does not permit an in-place allocation.
func resolveGroupRelayEndpoint(current *relayEndpoint, update *groupCallRelay) (*groupCallRelayEndpoint, error) {
	if err := validateGroupRelayEndpointDuplicates(update); err != nil {
		return nil, err
	}
	if update == nil {
		return nil, nil
	}
	for i := range update.Endpoints {
		candidate := &update.Endpoints[i]
		if !matchesGroupRelayEndpoint(current, candidate) {
			continue
		}
		ip := net.ParseIP(candidate.IPv4)
		if candidate.RelayName == "" || candidate.Port == 0 || ip == nil || ip.To4() == nil || ip.IsUnspecified() || ip.IsMulticast() ||
			len(update.Key) == 0 || uint64(candidate.TokenID) >= uint64(len(update.Tokens)) || len(update.Tokens[candidate.TokenID]) == 0 {
			return nil, fmt.Errorf("meowcaller: incomplete group relay allocation credentials")
		}
		return candidate, nil
	}
	return nil, nil
}
