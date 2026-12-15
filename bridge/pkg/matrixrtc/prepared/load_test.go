package prepared

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/id"
)

type fixtureLease bool

func (l fixtureLease) Live() bool { return bool(l) }

type networkStub func(*http.Request) (*http.Response, error)

func (f networkStub) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func exampleAccount(t *testing.T) (*crypto.OlmAccount, Pin, trust.Result) {
	t.Helper()
	account := crypto.NewOlmAccount()
	account.Shared = true
	s, curve, err := account.Internal.IdentityKeys()
	if err != nil {
		t.Fatal(err)
	}
	p := Pin{User: "@rtc:example.invalid", Device: "DEVICE", Master: [32]byte{1}}
	for _, pair := range []struct {
		encoded string
		target  *[32]byte
	}{{s.String(), &p.Signing}, {curve.String(), &p.Identity}} {
		data, err := base64.RawStdEncoding.DecodeString(pair.encoded)
		if err != nil || len(data) != len(pair.target) {
			t.Fatal("unexpected fixture key")
		}
		copy(pair.target[:], data)
	}
	fresh := trust.Result{Proof: admission.DeviceProof{User: p.User, Device: p.Device, SigningKey: p.Signing, IdentityKey: p.Identity, Confirmed: true},
		MasterKey: base64.RawStdEncoding.EncodeToString(p.Master[:])}
	return account, p, fresh
}

func clientFor(t *testing.T, p Pin, returnedDevice string) (*mautrix.Client, *focus.Authorization) {
	t.Helper()
	c, err := mautrix.NewClient("https://matrix.example.invalid", id.UserID(p.User), "synthetic-token")
	if err != nil {
		t.Fatal(err)
	}
	c.DeviceID = id.DeviceID(p.Device)
	transport := networkStub(func(req *http.Request) (*http.Response, error) {
		if req.Method != "GET" || req.URL.Path != "/_matrix/client/v3/account/whoami" || req.Header.Get("Authorization") != "Bearer synthetic-token" {
			t.Fatalf("runtime identity load attempted a write or altered authentication: %s %s", req.Method, req.URL.Path)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"user_id":"` + p.User + `","device_id":"` + returnedDevice + `","is_guest":false}`))}, nil
	})
	local, err := focus.NewLocalPolicy("matrix.example.invalid")
	if err != nil {
		t.Fatal(err)
	}
	auth, err := focus.NewAuthorization("https://matrix.example.invalid", "synthetic-token", local, transport)
	if err != nil {
		t.Fatal(err)
	}
	return c, auth
}

func TestRuntimeLoadNeverEnrollsAnEmptyOrUnsharedAccount(t *testing.T) {
	ctx := context.Background()
	account, p, fresh := exampleAccount(t)
	client, auth := clientFor(t, p, p.Device)
	store := crypto.NewMemoryStore(nil)
	state := mautrix.NewMemoryStateStore().(crypto.StateStore)
	if mach, err := LoadVerified(ctx, client, auth, store, state, fixtureLease(true), p, fresh); mach != nil || !errors.Is(err, ErrNotPrepared) {
		t.Fatalf("missing account permitted: %v", err)
	}
	if got, err := store.GetAccount(ctx); got != nil || err != nil {
		t.Fatal("runtime implicitly enrolled a new account")
	}
	account.Shared = false
	if err := store.PutAccount(ctx, account); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadVerified(ctx, client, auth, store, state, fixtureLease(true), p, fresh); !errors.Is(err, ErrNotPrepared) {
		t.Fatalf("unpublished account appeared prepared: %v", err)
	}
	account.Shared = true
	if err := store.PutAccount(ctx, account); err != nil {
		t.Fatal(err)
	}
	if mach, err := LoadVerified(ctx, client, auth, store, state, fixtureLease(true), p, fresh); err != nil {
		t.Fatal(err)
	} else {
		mach.Destroy()
	}
}

func TestRuntimeRefusesStaleServerDeviceOrUnapprovedMasterPin(t *testing.T) {
	ctx := context.Background()
	account, p, fresh := exampleAccount(t)
	store := crypto.NewMemoryStore(nil)
	if err := store.PutAccount(ctx, account); err != nil {
		t.Fatal(err)
	}
	state := mautrix.NewMemoryStateStore().(crypto.StateStore)
	wrong, wrongAuth := clientFor(t, p, "OTHER_DEVICE")
	if _, err := LoadVerified(ctx, wrong, wrongAuth, store, state, fixtureLease(true), p, fresh); !errors.Is(err, ErrNotPrepared) {
		t.Fatalf("token for another device was accepted: %v", err)
	}
	right, rightAuth := clientFor(t, p, p.Device)
	broken := fresh
	broken.MasterKey = "new unapproved master"
	if _, err := LoadVerified(ctx, right, rightAuth, store, state, fixtureLease(true), p, broken); !errors.Is(err, ErrNotPrepared) {
		t.Fatalf("master substitution: %v", err)
	}
	if _, err := LoadVerified(ctx, right, rightAuth, store, state, fixtureLease(false), p, fresh); !errors.Is(err, ErrNotPrepared) {
		t.Fatalf("store opened without identity lease: %v", err)
	}
}
