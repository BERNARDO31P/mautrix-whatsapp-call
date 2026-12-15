package meowcaller

import "testing"

func TestVideoCongestionRecoveryRequestsOnlyNecessaryIDRs(t *testing.T) {
	required := false
	if !videoCongestionRecovery(&required, false) || !required {
		t.Fatal("first dropped reference frame must require recovery")
	}
	if videoCongestionRecovery(&required, false) || !required {
		t.Fatal("further deltas must not repeat request")
	}
	if !videoCongestionRecovery(&required, true) || !required {
		t.Fatal("dropped recovery IDR must request another")
	}
}
