package meowcaller

import "testing"

func TestGroupRelayEndpointRequiresExactAddressAndClass(t *testing.T) {
	current := &relayEndpoint{relayName: "relay", addresses: []relayAddress{{ipv4: "192.0.2.1", port: 3478}}}
	candidate := groupCallRelayEndpoint{RelayName: "relay", IPv4: "192.0.2.1", Port: 3478}
	if !matchesGroupRelayEndpoint(current, &candidate) {
		t.Fatal("exact endpoint rejected")
	}
	for _, mismatch := range []groupCallRelayEndpoint{
		{RelayName: "relay", IPv4: "192.0.2.2", Port: 3478},
		{RelayName: "relay", IPv4: "192.0.2.1", Port: 443},
		{RelayName: "relay", IsFNA: true, IPv4: "192.0.2.1", Port: 3478},
		{RelayName: "other", IPv4: "192.0.2.1", Port: 3478},
		{RelayName: "relay"},
	} {
		if matchesGroupRelayEndpoint(current, &mismatch) {
			t.Fatalf("different endpoint accepted: %+v", mismatch)
		}
	}
	if matchesGroupRelayEndpoint(nil, &candidate) || matchesGroupRelayEndpoint(current, nil) || matchesGroupRelayEndpoint(&relayEndpoint{}, &candidate) {
		t.Fatal("incomplete endpoint accepted")
	}
}

func TestResolveGroupRelayEndpointDuplicateRecords(t *testing.T) {
	current := &relayEndpoint{relayName: "relay", tokenID: 99, addresses: []relayAddress{{ipv4: "192.0.2.1", port: 3478}}}
	selected := groupCallRelayEndpoint{RelayName: "relay", IPv4: "192.0.2.1", Port: 3478, TokenID: 1, RelayID: 7, AuthTokenID: 3}
	snapshot := &groupCallRelay{Key: []byte("key"), Tokens: [][]byte{[]byte("old"), []byte("new")}, Endpoints: []groupCallRelayEndpoint{selected, selected}}
	got, err := resolveGroupRelayEndpoint(current, snapshot)
	if err != nil || got == nil || *got != selected {
		t.Fatalf("identical records: %v %v", got, err)
	}
	for _, change := range []struct {
		name   string
		mutate func(*groupCallRelayEndpoint)
	}{
		{"token", func(ep *groupCallRelayEndpoint) { ep.TokenID = 0 }},
		{"relay ID", func(ep *groupCallRelayEndpoint) { ep.RelayID++ }},
		{"auth token", func(ep *groupCallRelayEndpoint) { ep.AuthTokenID++ }},
	} {
		t.Run(change.name, func(t *testing.T) {
			other := selected
			change.mutate(&other)
			for _, records := range [][]groupCallRelayEndpoint{{selected, other}, {other, selected}} {
				snapshot.Endpoints = records
				if got, err := resolveGroupRelayEndpoint(current, snapshot); err == nil || got != nil {
					t.Fatalf("conflicting records selected: %v %v", got, err)
				}
			}
		})
	}
	snapshot.Endpoints = []groupCallRelayEndpoint{selected}
	snapshot.Tokens[1] = nil
	if got, err := resolveGroupRelayEndpoint(current, snapshot); err == nil || got != nil {
		t.Fatalf("empty token accepted: %v %v", got, err)
	}
	snapshot.Endpoints[0].IPv4 = "192.0.2.2"
	if got, err := resolveGroupRelayEndpoint(current, snapshot); err != nil || got != nil {
		t.Fatalf("missing endpoint did not permit migration: %v %v", got, err)
	}
}
