package meowcaller

import (
	"bytes"
	"errors"
	"testing"

	"go.mau.fi/whatsmeow/types"
)

func authorizedEpochRoster(callID string, tx uint32, remote types.JID) groupCallUpdate {
	return groupCallUpdate{CallID: callID, TransactionID: tx, Participants: []groupCallParticipant{{
		JID: remote.ToNonAD(), State: "connected", Devices: []groupCallDevice{
			{JID: remote, PID: 0, HasPID: true},
		},
	}}}
}

func TestAuthorizedRosterAndEpochHaveOneCommitBoundary(t *testing.T) {
	remote := types.NewADJID("200", 0, 3)
	registry, err := newParticipantReceiveRegistry("authorized-epoch", iota32(), types.NewADJID("100", 0, 1).String(), remote.String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer registry.clear()
	first := authorizedEpochRoster(registry.callID, 1, remote)
	initialKey := bytes.Repeat([]byte{1}, 32)
	if err := registry.ApplyAuthorizedGroupUpdate(first, 1, initialKey); err != nil {
		t.Fatal(err)
	}
	second := authorizedEpochRoster(registry.callID, 2, remote)
	approvedKey := bytes.Repeat([]byte{2}, 32)
	failure := errors.New("synthetic preparation rejected")
	err = registry.applyGroupUpdateTransaction(second, &installedGroupRawEpoch{transactionID: 2, rawKey: approvedKey}, func(func()) error {
		if registry.transactionID != 1 || registry.installedEpoch.transactionID != 1 {
			t.Fatal("roster or epoch already changed before commit")
		}
		return failure
	})
	if !errors.Is(err, failure) {
		t.Fatalf("preparation failure = %v", err)
	}
	if registry.transactionID != 1 || registry.installedEpoch.transactionID != 1 ||
		!bytes.Equal(registry.installedEpoch.rawKey, initialKey) || len(registry.pendingEpochs) != 0 {
		t.Fatal("rejected preparation left incomplete media state")
	}
	if err := registry.ApplyAuthorizedGroupUpdate(second, 2, approvedKey); err != nil {
		t.Fatal(err)
	}
	scope := registry.participantMediaEpochLocked()
	if !scope.Valid || scope.RosterTransaction != 2 || scope.KeyTransaction != 2 ||
		!bytes.Equal(registry.installedEpoch.rawKey, approvedKey) || len(registry.pendingEpochs) != 0 {
		t.Fatal("committed roster and media epoch did not converge")
	}
}

func TestCommittedKeyInstallationDoesNotStageFutureEpoch(t *testing.T) {
	remote := types.NewADJID("200", 0, 3)
	registry, err := newParticipantReceiveRegistry("no-registry-lookahead", iota32(), types.NewADJID("100", 0, 1).String(), remote.String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer registry.clear()
	initialKey := bytes.Repeat([]byte{1}, 32)
	first := authorizedEpochRoster(registry.callID, 1, remote)
	if err := registry.ApplyAuthorizedGroupUpdate(first, 1, initialKey); err != nil {
		t.Fatal(err)
	}
	if err := registry.ApplyCommittedGroupRawEpoch(2, bytes.Repeat([]byte{2}, 32)); err == nil {
		t.Fatal("committed key path staged work outside the committed roster")
	}
	second := authorizedEpochRoster(registry.callID, 2, remote)
	if err := registry.ApplyAuthorizedGroupUpdate(second, 0, nil); err != nil {
		t.Fatal(err)
	}
	scope := registry.participantMediaEpochLocked()
	if !scope.Valid || scope.RosterTransaction != 2 || scope.KeyTransaction != 1 || len(registry.pendingEpochs) != 0 {
		t.Fatal("roster without a selected epoch did not retain the committed key")
	}
}

func TestEngineCommitsSelectedPendingEpochWithNewRoster(t *testing.T) {
	engine, call, creator := testGroupEngine("engine-authorized-epoch")
	owner := engine.lookup(call.ID())
	remote := types.NewADJID("200", 0, 3)
	registry, err := newParticipantReceiveRegistry(call.ID(), iota32(), types.NewADJID("300", 0, 2).String(), remote.String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer registry.clear()
	owner.groupReceivers = registry
	first := authorizedEpochRoster(call.ID(), 1, remote)
	first.CallCreator = creator
	if !engine.applyGroupUpdate(first) {
		t.Fatal("initial roster rejected")
	}
	key := bytes.Repeat([]byte{3}, 32)
	// Engine-only staging is normal when an authenticated key arrives before
	// its provider roster. The receiver does not own pending authorization.
	if err := owner.acceptGroupEpoch(true, 1, 2, key, remote.String(), nil); err != nil {
		t.Fatal(err)
	}
	if len(registry.pendingEpochs) != 0 || registry.hasEpoch {
		t.Fatal("staging was visible to the media registry")
	}
	second := authorizedEpochRoster(call.ID(), 2, remote)
	second.CallCreator = creator
	if !engine.applyGroupUpdate(second) {
		t.Fatal("updated roster rejected")
	}
	if !registry.hasEpoch || !owner.hasGroupEpoch || registry.transactionID != 2 ||
		owner.groupEpochTxID != 2 || registry.installedEpoch.transactionID != 2 ||
		len(registry.pendingEpochs) != 0 || len(owner.pendingGroupEpochs) != 0 {
		t.Fatal("engine and media registry disagreed after authorized roster commit")
	}
}
