package focus

import "testing"

func TestOnlyConfiguredLiveKitEndpointsAreAuthorized(t *testing.T) {
	const authority = "matrix.example.invalid"
	p, err := NewLocalPolicy(authority)
	if err != nil {
		t.Fatal(err)
	}
	for _, u := range []string{"https://matrix.example.invalid/livekit/jwt", "https://matrix.example.invalid/livekit/jwt/"} {
		if !p.AllowsJWTService(u) {
			t.Fatalf("refused configured jwt endpoint %s", u)
		}
	}
	for _, u := range []string{"http://matrix.example.invalid/livekit/jwt", "https://other.example.invalid/livekit/jwt", "https://matrix.example.invalid:8443/livekit/jwt", "https://matrix.example.invalid/livekit/jwt?unexpected=yes", "https://matrix.example.invalid/another/path"} {
		if p.AllowsJWTService(u) {
			t.Fatalf("authorized unrelated jwt endpoint %s", u)
		}
	}
	const sfu = "wss://matrix.example.invalid/livekit/sfu"
	if !p.AllowsAdvertisedSFU(authority, sfu) || !p.AllowsReturnedSFU(sfu+"/") ||
		p.AllowsAdvertisedSFU("other.example.invalid", sfu) || p.AllowsReturnedSFU("wss://other.example.invalid/livekit/sfu") {
		t.Fatal("unexpected SFU identity or endpoint authorization")
	}
	var empty LocalPolicy
	if empty.AllowsReturnedSFU("") || empty.AllowsJWTService("") || empty.AllowsAdvertisedSFU("", "") {
		t.Fatal("unconfigured policy accepted endpoints")
	}
}

func TestPolicyRejectsInvalidAuthorityButPreservesExplicitPort(t *testing.T) {
	for _, name := range []string{"", ":443", "matrix.example.invalid:0", "matrix.example.invalid:", "matrix.example.invalid:65536", "user@matrix.example.invalid", "matrix.example.invalid/extra", "matrix.example.invalid?x=1", "2001:db8::1"} {
		if _, err := NewLocalPolicy(name); err == nil {
			t.Fatalf("accepted invalid authority %q", name)
		}
	}
	for _, name := range []string{"matrix.example.invalid:8443", "[2001:db8::1]", "[2001:db8::1]:8443"} {
		p, err := NewLocalPolicy(name)
		if err != nil || !p.AllowsAdvertisedSFU(name, "wss://"+name+"/livekit/sfu") {
			t.Fatalf("did not accept configured authority %q: %v", name, err)
		}
	}
}
