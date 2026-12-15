package mediakey

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/membership"
)

const (
	room  = "!room:example.invalid"
	slot  = "m.call#room"
	alice = "@alice:example.invalid"
	bob   = "@bob:example.invalid"
	carol = "@carol:example.invalid"
)

func TestCanonicalSFUIdentityMatchesMSC4195Vectors(t *testing.T) {
	alias, err := RoomAliasMSC4195("!roomid:example.com", "slot1234")
	if err != nil || alias != "O8437W3+jmzMVjoIP3tNwbm+XxHQk2iKpOA7aqw3qSc" {
		t.Fatalf("alias %s: %v", alias, err)
	}
	got, err := IdentityMSC4195("@alice:example.com", "memberABC")
	if err != nil || got != "M3VnsLXrkbxIDINXO64u8PZzFyD9ZYFiQULR2dshWYs" {
		t.Fatalf("identity %s: %v", got, err)
	}
	got, err = IdentityMSC4195(alice, "id<&\u2028é")
	sum := sha256.Sum256([]byte("[\"" + alice + "\",\"id<&\u2028é\"]"))
	if err != nil || got != base64.RawStdEncoding.EncodeToString(sum[:]) {
		t.Fatalf("non-ASCII canonical JSON was changed: %s, %v", got, err)
	}
	if _, err := IdentityMSC4195(alice, string([]byte{255})); err == nil {
		t.Fatal("invalid UTF-8 identity has a hash")
	}
	if IdentityLegacy(alice, "DEVICE") != alice+":DEVICE" {
		t.Fatal("changed legacy identity")
	}
}

func mkBinding(user, dev, id string, epoch uint64, format membership.Format) Binding {
	kind := membership.Decrypted
	if format == membership.RoomState {
		kind = membership.Claimed
	}
	return Binding{Room: room, Slot: slot, User: user, Device: dev, Member: id,
		Format: format, JoinEpoch: epoch, DeviceKind: kind}
}

func receipt(b Binding, seq uint64) Receipt {
	return Receipt{Type: compatType, Sender: b.User, Device: b.Device, Encrypted: true, Confirmed: true, JoinEpoch: b.JoinEpoch, Sequence: seq}
}

func fixtureMaterial(n int, fill byte) []byte { return bytes.Repeat([]byte{fill}, n) }

func mscBody(room, member string, index int, material []byte) []byte {
	body, _ := json.Marshal(map[string]any{"room_id": room, "member_id": member, "media_key": map[string]any{"index": index, "key": base64.RawStdEncoding.EncodeToString(material)}})
	return body
}

func legacyBody(room string, keys string) []byte {
	return []byte(fmt.Sprintf(`{"room_id":%q,"device_id":"FALSE","member":{"id":"legacy client nonce"},"keys":%s}`, room, keys))
}

func legacyEntry(index int, key []byte) string {
	return fmt.Sprintf(`{"index":%d,"key":%q}`, index, base64.StdEncoding.EncodeToString(key))
}

func TestMSCKeyMustMatchOlmSenderDeviceRoomJoinAndFormat(t *testing.T) {
	b := mkBinding(alice, "A", "fresh-alice", 8, membership.MSC)
	plain := mscBody(room, b.Member, 255, fixtureMaterial(32, 1))
	r := receipt(b, 1)
	got, err := DecodeInbound(b, r, plain)
	if err != nil || got.Index() != 255 || got.sequence != 1 {
		t.Fatalf("failed to bind boundary key: %v", err)
	}
	if stringsContainsEncoded(fmt.Sprintf("%+v %#v", got, got), fixtureMaterial(32, 1)) {
		t.Fatal("logs exposed key material")
	}
	for _, alter := range []func(*Receipt){
		func(v *Receipt) { v.Type = "m.room.message" },
		func(v *Receipt) { v.Sender = bob },
		func(v *Receipt) { v.Device = "another-device" },
		func(v *Receipt) { v.Encrypted = false },
		func(v *Receipt) { v.Confirmed = false },
		func(v *Receipt) { v.JoinEpoch-- },
		func(v *Receipt) { v.Sequence = 0 },
	} {
		input := r
		alter(&input)
		if _, err := DecodeInbound(b, input, plain); err == nil {
			t.Fatal("accepted wrong authenticated sender, device, epoch or type")
		}
	}
	for _, bad := range [][]byte{
		mscBody("!other:example.invalid", b.Member, 255, fixtureMaterial(32, 1)),
		mscBody(room, "other", 255, fixtureMaterial(32, 1)),
		mscBody(room, b.Member, 256, fixtureMaterial(32, 1)),
		mscBody(room, b.Member, 0, fixtureMaterial(16, 1)),
		legacyBody(room, legacyEntry(1, fixtureMaterial(32, 1))),
		bytes.Repeat([]byte{' '}, maxEnvelope+1),
	} {
		if _, err := DecodeInbound(b, r, bad); err == nil {
			t.Fatal("accepted wrong room, member, width, dialect, or size")
		}
	}
	b.DeviceKind = membership.Claimed
	if _, err := DecodeInbound(b, r, plain); err == nil {
		t.Fatal("MSC content claim became an authenticated device")
	}
}

func stringsContainsEncoded(value string, material []byte) bool {
	return bytes.Contains([]byte(value), []byte(base64.RawStdEncoding.EncodeToString(material)))
}

func TestLegacyRollingBatchIsBoundOnlyToVerifiedDeviceAndUnambiguousIndex(t *testing.T) {
	b := mkBinding(alice, "A", alice+":A", 4, membership.RoomState)
	r := receipt(b, 1)
	first, second := fixtureMaterial(16, 1), fixtureMaterial(16, 2)
	wire := "[" + legacyEntry(255, first) + "," + legacyEntry(0, second) + "]"
	got, err := DecodeInbound(b, r, legacyBody(room, wire))
	expected, _ := derive(second)
	if err != nil || got.index != 0 || got.key != expected {
		t.Fatalf("failed legacy rollover: %v", err)
	}
	for _, invalid := range []string{
		"[" + legacyEntry(0, first) + "," + legacyEntry(128, second) + "]",
		"[" + legacyEntry(7, first) + "," + legacyEntry(7, second) + "]",
		legacyEntry(0, fixtureMaterial(8, 1)),
	} {
		if _, err := DecodeInbound(b, r, legacyBody(room, invalid)); err == nil {
			t.Fatal("accepted malformed or ambiguous legacy key batch")
		}
	}
	r.Device = "FALSE"
	if _, err := DecodeInbound(b, r, legacyBody(room, wire)); err == nil {
		t.Fatal("claimed device overrode Olm origin")
	}
}

func TestScopeSupportsAllSlotsAndRejectsStaleCompletionsAfterRejoin(t *testing.T) {
	local := mkBinding(alice, "A", alice+":A", 1, membership.RoomState)
	remote := mkBinding(bob, "B", bob+":B", 2, membership.RoomState)
	s, err := NewScope(local, 5*time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.AdmitPeer(remote); err != nil {
		t.Fatal(err)
	}
	var old Inbound
	for i := 0; i < Slots; i++ {
		raw := fixtureMaterial(32, byte(i))
		input, err := DecodeInbound(remote, receipt(remote, uint64(i+1)), legacyBody(room, legacyEntry(i, raw)))
		if err != nil {
			t.Fatalf("decode %d: %v", i, err)
		}
		if ok, err := s.InstallInbound(input); !ok || err != nil {
			t.Fatalf("install %d: %v", i, err)
		}
		if i == 255 {
			old = input
		}
	}
	for i := 0; i < Slots; i++ {
		wanted, _ := derive(fixtureMaterial(32, byte(i)))
		if _, err := s.withInbound(remote, uint8(i), func(got [keySize]byte) ([]byte, error) {
			if got != wanted {
				t.Fatalf("slot %d aliased another", i)
			}
			return nil, nil
		}); err != nil {
			t.Fatalf("slot %d unreadable: %v", i, err)
		}
	}
	newest, err := DecodeInbound(remote, receipt(remote, 257), legacyBody(room, legacyEntry(255, fixtureMaterial(32, 3))))
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := s.InstallInbound(newest); !ok || err != nil {
		t.Fatalf("replacement not installed: %v", err)
	}
	if ok, err := s.InstallInbound(old); ok || !errors.Is(err, ErrStaleKey) {
		t.Fatal("out-of-order completed key replaced newest")
	}
	repeat := newest
	repeat.sequence++
	if ok, err := s.InstallInbound(repeat); ok || err != nil {
		t.Fatal("exact retransmission churned installed key")
	}
	rejoined := remote
	rejoined.JoinEpoch++
	if err := s.AdmitPeer(rejoined); err != nil {
		t.Fatal(err)
	}
	if s.RetirePeer(remote) {
		t.Fatal("stale leave revoked replacement")
	}
	if ok, err := s.InstallInbound(repeat); ok || !errors.Is(err, ErrStaleKey) {
		t.Fatal("old key crossed legacy member-ID reuse")
	}
	if _, err := s.withInbound(rejoined, 255, func([keySize]byte) ([]byte, error) { t.Fatal("new participation inherited keys"); return nil, nil }); !errors.Is(err, ErrMissingKey) {
		t.Fatalf("bad missing key result: %v", err)
	}
	if !s.RetirePeer(rejoined) || s.AdmitPeer(rejoined) == nil {
		t.Fatal("retired legacy join could be re-admitted")
	}
}

func TestScopeRejectsAmbiguousMemberIDInSameSlot(t *testing.T) {
	local := mkBinding(alice, "A", "local", 1, membership.MSC)
	first := mkBinding(bob, "B", "shared", 2, membership.MSC)
	other := mkBinding(carol, "C", "shared", 3, membership.MSC)
	s, err := NewScope(local, time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.AdmitPeer(first); err != nil {
		t.Fatal(err)
	}
	if err := s.AdmitPeer(other); err == nil {
		t.Fatal("ambiguous member was authorized")
	}
}

func TestOutboundKeyCannotActivateBeforeAcknowledgementAndDelay(t *testing.T) {
	now := time.Unix(10, 0)
	s, err := NewScope(mkBinding(alice, "A", "local", 1, membership.MSC), 5*time.Second, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	zero, err := s.PrepareLocal(0, fixtureMaterial(32, 1))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Activate(zero); !errors.Is(err, ErrWaitForPeers) {
		t.Fatalf("activated unacknowledged key: %v", err)
	}
	if err := s.MarkDistributed(zero); err != nil {
		t.Fatal(err)
	}
	now = now.Add(5*time.Second - time.Nanosecond)
	if err := s.Activate(zero); !errors.Is(err, ErrWaitForPeers) {
		t.Fatalf("activated too early: %v", err)
	}
	now = now.Add(time.Nanosecond)
	if err := s.Activate(zero); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PrepareLocal(0, fixtureMaterial(32, 2)); err == nil {
		t.Fatal("same-index outbound rotation could desynchronize old frames")
	}
	stage, err := s.PrepareLocal(255, fixtureMaterial(32, 2))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.MarkDistributed(stage); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PrepareLocal(1, fixtureMaterial(32, 3)); !errors.Is(err, ErrWaitForPeers) {
		t.Fatal("overlapping acknowledged distribution windows")
	}
	_, err = s.withOutbound(0, func(index uint8, _ [keySize]byte) ([]byte, error) {
		if index != 0 {
			t.Fatal("prepared key used early")
		}
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(5 * time.Second)
	if err := s.Activate(stage); err != nil {
		t.Fatal(err)
	}
	_, err = s.withOutbound(0, func(index uint8, _ [keySize]byte) ([]byte, error) {
		if index != 255 {
			t.Fatal("did not activate boundary index")
		}
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	s.SuspendLocal()
	if err := s.Activate(stage); !errors.Is(err, ErrStaleKey) {
		t.Fatal("late callback activated a retired sender")
	}
	s.Close()
	if _, err := s.PrepareLocal(0, fixtureMaterial(32, 1)); !errors.Is(err, ErrScopeClosed) {
		t.Fatal("closed lease reopened")
	}
}

func TestLegacyCurrentJoinRejectsParkedKeyFromPriorParticipation(t *testing.T) {
	b := mkBinding(alice, "A", alice+":A", 4, membership.RoomState)
	b.LegacyJoinedMS = 2000
	r := receipt(b, 1)
	wire := func(sent uint64, call string) []byte {
		return []byte(fmt.Sprintf(`{"room_id":%q,"sent_ts":%d,"call_id":%q,"keys":%s}`, room, sent, call, legacyEntry(255, fixtureMaterial(16, 3))))
	}
	if _, e := DecodeInbound(b, r, wire(1999, "")); e == nil {
		t.Fatal("old Olm key moved into fresh legacy join")
	}
	if _, e := DecodeInbound(b, r, wire(2022, "other")); e == nil {
		t.Fatal("foreign slot key accepted")
	}
	if key, e := DecodeInbound(b, r, wire(2022, "")); e != nil || key.Index() != 255 {
		t.Fatal("fresh same-slot compatibility key failed", e)
	}
}
