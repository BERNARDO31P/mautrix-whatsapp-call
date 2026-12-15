package leave

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
)

var owner = Owner{Room: "!room:example.invalid", Slot: "m.call#room", User: "@alice:example.invalid", Device: "DEVICE", Member: "@alice:example.invalid:DEVICE"}

type backendFixture struct {
	arm      func(context.Context, string, string, time.Duration) (string, error)
	cancel   func(context.Context, string) error
	read     func(context.Context, string) ([]StateEvent, error)
	withdraw func(context.Context, string, string) error
}

func (b backendFixture) ArmLegacyLeave(c context.Context, r, k string, d time.Duration) (string, error) {
	return b.arm(c, r, k, d)
}
func (b backendFixture) CancelLegacyLeave(c context.Context, id string) error { return b.cancel(c, id) }
func (b backendFixture) ReadAuthoritative(c context.Context, r string) ([]StateEvent, error) {
	return b.read(c, r)
}
func (b backendFixture) WithdrawLegacyMembership(c context.Context, r, k string) error {
	return b.withdraw(c, r, k)
}

func directory(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func openTest(t *testing.T, dir string) *Journal {
	t.Helper()
	j, err := Open(dir, func() bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = j.Close() })
	return j
}

func TestUnknownArmSurvivesRestartAndCannotBeSentTwice(t *testing.T) {
	dir := directory(t)
	j := openTest(t, dir)
	if err := j.Claim(owner); err != nil {
		t.Fatal(err)
	}
	var calls int
	b := backendFixture{arm: func(ctx context.Context, r, k string, d time.Duration) (string, error) {
		calls++
		if r != owner.Room || k != owner.StateKey() || d != 30*time.Second {
			t.Fatal("wrong pending operation")
		}
		// The on-disk intent is established before asking the homeserver.
		files, err := os.ReadDir(filepath.Join(dir, operations))
		if err != nil || len(files) != 1 {
			t.Fatalf("not armed durably first: %v", err)
		}
		return "", errors.New("synthetic lost response")
	}}
	if _, err := ArmOnce(context.Background(), j, b, owner, 30*time.Second); !errors.Is(err, ErrUnsettled) {
		t.Fatalf("wrong unknown outcome: %v", err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	restarted := openTest(t, dir)
	if _, err := ArmOnce(context.Background(), restarted, b, owner, 30*time.Second); !errors.Is(err, ErrUnsettled) || calls != 1 {
		t.Fatal("unknown delayed create was retried")
	}
	if err := Recover(context.Background(), restarted, b, owner); !errors.Is(err, ErrUnsettled) {
		t.Fatalf("unknown ID did not fence recovery: %v", err)
	}
}

func active() StateEvent {
	return StateEvent{Type: stateType, StateKey: owner.StateKey(), Sender: owner.User, EventID: "$join",
		Content: json.RawMessage(`{"device_id":"DEVICE","membershipID":"@alice:example.invalid:DEVICE"}`)}
}

func withdrawn(id string) StateEvent {
	unsigned := json.RawMessage("{}")
	if id != "" {
		unsigned = json.RawMessage(`{"org.matrix.msc4140.delay_id":"` + id + `"}`)
	}
	return StateEvent{Type: stateType, StateKey: owner.StateKey(), Sender: owner.User, EventID: "$leave", Content: json.RawMessage("{}"), Unsigned: unsigned}
}

func TestInterruptedIdentificationOnlySettlesOnMatchingPublishedDelay(t *testing.T) {
	for _, delivered := range []bool{false, true} {
		name := "absent"
		if delivered {
			name = "matching"
		}
		t.Run(name, func(t *testing.T) {
			dir := directory(t)
			j := openTest(t, dir)
			if err := j.Claim(owner); err != nil {
				t.Fatal(err)
			}
			op, err := j.begin(owner)
			if err != nil {
				t.Fatal(err)
			}
			id := "delay-expected"
			rec, _ := json.Marshal(Record{Operation: op, DelayID: &id})
			if err := os.WriteFile(filepath.Join(dir, operations, op.Token+".identified"), rec, 0600); err != nil {
				t.Fatal(err)
			}
			_ = j.Close()
			j = openTest(t, dir)
			cancellations, reads := 0, 0
			b := backendFixture{
				cancel: func(_ context.Context, id string) error {
					cancellations++
					if id != "delay-expected" {
						t.Fatal("wrong recovered delay")
					}
					return focus.ErrDelayMissing
				},
				read: func(_ context.Context, room string) ([]StateEvent, error) {
					reads++
					if room != owner.Room {
						t.Fatal("wrong authoritative room")
					}
					if reads == 1 {
						return []StateEvent{active()}, nil
					}
					if reads == 2 {
						return nil, nil
					}
					if reads >= 4 && delivered {
						return []StateEvent{withdrawn("delay-expected")}, nil
					}
					return []StateEvent{withdrawn("other-delay")}, nil
				},
			}
			err = recover(context.Background(), j, b, owner, 50*time.Millisecond, time.Millisecond)
			if cancellations != 1 || delivered != (err == nil) {
				t.Fatalf("unexpected reconciliation: cancel=%d reads=%d err=%v", cancellations, reads, err)
			}
			if delivered {
				if err := j.Claim(owner); err != nil {
					t.Fatalf("matching published delay did not release ownership: %v", err)
				}
			} else {
				if !errors.Is(err, ErrUnsettled) || j.clearOwned(owner) == nil {
					t.Fatal("missing/foreign tombstone cleared ownership")
				}
			}
		})
	}
}

func TestVerifiedCancellationStillRequiresObservedMembershipWithdrawal(t *testing.T) {
	dir := directory(t)
	j := openTest(t, dir)
	if err := j.Claim(owner); err != nil {
		t.Fatal(err)
	}
	armed := backendFixture{arm: func(context.Context, string, string, time.Duration) (string, error) { return "known", nil }}
	if _, err := ArmOnce(context.Background(), j, armed, owner, time.Second); err != nil {
		t.Fatal(err)
	}
	isActive := true
	b := backendFixture{
		cancel: func(context.Context, string) error { return nil },
		read: func(context.Context, string) ([]StateEvent, error) {
			if isActive {
				return []StateEvent{active()}, nil
			}
			return nil, nil
		},
		withdraw: func(_ context.Context, room, key string) error {
			if room != owner.Room || key != owner.StateKey() {
				t.Fatal("withdrew a different member")
			}
			isActive = false
			return nil
		},
	}
	if err := Recover(context.Background(), j, b, owner); err != nil || isActive {
		t.Fatalf("owned membership not cleared: %v", err)
	}
	if err := j.Claim(owner); err != nil {
		t.Fatalf("ownership not reusable: %v", err)
	}
}

func TestCorruptedOperationAndReplacedStateCannotBeCleared(t *testing.T) {
	j := openTest(t, directory(t))
	if err := j.Claim(owner); err != nil {
		t.Fatal(err)
	}
	op, err := j.begin(owner)
	if err != nil {
		t.Fatal(err)
	}
	name := operations + "/" + op.Token
	bad := []byte(`{"operation":{"room_id":"!room:example.invalid","room_id":"!different:example.invalid"},"delay_id":null}`)
	if err := j.root.WriteFile(name, bad, 0600); err != nil {
		t.Fatal(err)
	}
	if err := j.clearOwned(owner); err == nil {
		t.Fatal("cleared record after corrupt operation")
	}
	foreign := active()
	foreign.Sender = "@someone-else:example.invalid"
	if _, err := readOwnedState(owner, []StateEvent{foreign}); err == nil {
		t.Fatal("accepted another user's state event")
	}
	conflict := withdrawn("known")
	conflict.Unsigned = json.RawMessage(`{"delay_id":"known","org.matrix.msc4140.delay_id":"another"}`)
	if _, err := readOwnedState(owner, []StateEvent{conflict}); err == nil {
		t.Fatal("used conflicting delay proof")
	}
}

type httpTransport func(*http.Request) (*http.Response, error)

func (f httpTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestJournalRecoveryThroughPinnedMatrixWireRoutes(t *testing.T) {
	j := openTest(t, directory(t))
	if err := j.Claim(owner); err != nil {
		t.Fatal(err)
	}
	local, err := focus.NewLocalPolicy("matrix.example.invalid")
	if err != nil {
		t.Fatal(err)
	}
	var methods []string
	var left bool
	a, err := focus.NewAuthorization("https://matrix.example.invalid", "synthetic-bearer", local, httpTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Host != "matrix.example.invalid" || req.Header.Get("Authorization") != "Bearer synthetic-bearer" {
			t.Fatal("request leaked to another origin")
		}
		var response string
		switch {
		case req.Method == "PUT" && req.URL.Query().Has("org.matrix.msc4140.delay"):
			methods = append(methods, "arm")
			response = `{"delay_id":"exact-id"}`
		case req.Method == "GET" && req.URL.Path == "/_matrix/client/v3/rooms/"+owner.Room+"/state":
			methods = append(methods, "read")
			if req.Body != nil {
				t.Fatal("authoritative GET sent a request body")
			}
			event := active()
			if left {
				event = withdrawn("")
			}
			raw, _ := json.Marshal([]map[string]any{{"type": event.Type, "state_key": event.StateKey, "sender": event.Sender, "event_id": event.EventID, "content": event.Content}})
			response = string(raw)
		case req.Method == "POST" && req.URL.Path == "/_matrix/client/unstable/org.matrix.msc4140/delayed_events/exact-id":
			methods = append(methods, "cancel")
			var body map[string]string
			if err := json.NewDecoder(req.Body).Decode(&body); err != nil || body["action"] != "cancel" {
				t.Fatal("wrong recovery action")
			}
			response = "{}"
		case req.Method == "PUT" && req.URL.Path == "/_matrix/client/v3/rooms/"+owner.Room+"/state/"+stateType+"/"+owner.StateKey():
			methods = append(methods, "withdraw")
			left = true
			response = `{"event_id":"$withdrawn"}`
		default:
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.Path)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(response))}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	b := MatrixBackend{a}
	if _, err := ArmOnce(context.Background(), j, b, owner, time.Second); err != nil {
		t.Fatal(err)
	}
	if err := Recover(context.Background(), j, b, owner); err != nil {
		t.Fatal(err)
	}
	if strings.Join(methods, ",") != "arm,read,cancel,read,withdraw,read" {
		t.Fatalf("wrong recovery ordering: %v", methods)
	}
}
