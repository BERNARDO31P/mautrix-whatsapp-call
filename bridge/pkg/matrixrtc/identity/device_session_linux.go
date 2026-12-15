//go:build linux

package identity

import (
	"context"
	"crypto/rand"
	"encoding/base32"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"syscall"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"golang.org/x/sys/unix"
)

var (
	ErrGoSessionUnconfirmed = errors.New("dedicated Go device login is reserved but unconfirmed; preserve the intent")
	ErrNoGoSession          = errors.New("no dedicated Go MatrixRTC device session")
)

const (
	goLoginIntent  = "go-device-login-intent.json"
	goSessionFile  = "go-device-session.json"
	maxSessionFile = 64 << 10
)

type loginIntent struct {
	Homeserver string `json:"homeserver"`
	User       string `json:"user_id"`
	Device     string `json:"device_id"`
	Fallback   string `json:"fallback_device_id"`
}

type goSession struct {
	Scope loginIntent `json:"scope"`
	Token string      `json:"access_token"`
}

func (goSession) String() string   { return "private Matrix RTC device session (redacted)" }
func (goSession) GoString() string { return "private Matrix RTC device session (redacted)" }

func (l *Lease) ownedLocked() bool {
	return l.dir != nil && samePrivateRegular(l.dir, provisionLock, l.provision) && samePrivateRegular(l.dir, cryptoLock, l.crypto)
}

func (l *Lease) readPrivate(name string, dst any) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.ownedLocked() {
		return ErrInvalidIdentity
	}
	f, e := l.dir.OpenFile(name, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if e != nil {
		return e
	}
	defer f.Close()
	if !samePrivateRegular(l.dir, name, f) {
		return ErrInvalidIdentity
	}
	fi, e := f.Stat()
	if e != nil || fi.Size() <= 0 || fi.Size() > maxSessionFile {
		return ErrInvalidIdentity
	}
	ss, ok := fi.Sys().(*syscall.Stat_t)
	if !ok || ss.Nlink != 1 {
		return ErrInvalidIdentity
	}
	data, e := io.ReadAll(io.LimitReader(f, maxSessionFile+1))
	defer clear(data)
	if e != nil || len(data) > maxSessionFile || strictjson.Decode(data, dst, true) != nil || !l.ownedLocked() {
		return ErrInvalidIdentity
	}
	return nil
}

func (l *Lease) writePrivateOnce(name string, src any) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.ownedLocked() {
		return ErrInvalidIdentity
	}
	raw, e := json.Marshal(src)
	defer clear(raw)
	if e != nil || len(raw) > maxSessionFile {
		return ErrInvalidIdentity
	}
	var random [8]byte
	if _, e = rand.Read(random[:]); e != nil {
		return e
	}
	tmp := ".go-device-" + hex.EncodeToString(random[:])
	f, e := l.dir.OpenFile(tmp, os.O_WRONLY|os.O_EXCL|os.O_CREATE|unix.O_NOFOLLOW, 0600)
	if e != nil {
		return e
	}
	defer l.dir.Remove(tmp)
	n, e := f.Write(raw)
	if e != nil || n != len(raw) {
		_ = f.Close()
		return ErrInvalidIdentity
	}
	if e = f.Sync(); e != nil {
		_ = f.Close()
		return e
	}
	if e = f.Close(); e != nil {
		return e
	}
	root, e := l.dir.Open(".")
	if e != nil {
		return e
	}
	defer root.Close()
	if !l.ownedLocked() {
		return ErrInvalidIdentity
	}
	if e = unix.Renameat2(int(root.Fd()), tmp, int(root.Fd()), name, unix.RENAME_NOREPLACE); e != nil {
		return e
	}
	return root.Sync()
}

// DedicatedGoSession returns a re-verified device authorization and a
// nonsecret login identity. The lease must be held over the returned
// authorization's use. The old worker files are never opened or changed.
//
// If provisionToken is empty the function can only open an existing Go
// session. An earlier reservation without a saved token is intentionally
// not retried: server creation could already have happened.
func DedicatedGoSession(ctx context.Context, l *Lease, homeserver, user, fallback, provisionToken string, policy focus.LocalPolicy, transport http.RoundTripper) (*focus.Authorization, focus.DeviceInboxIdentity, error) {
	empty := func(e error) (*focus.Authorization, focus.DeviceInboxIdentity, error) {
		return nil, focus.DeviceInboxIdentity{}, e
	}
	if ctx == nil || ctx.Err() != nil || l == nil || !l.Live() || user == "" || len(user) > 512 || fallback == "" || len(fallback) > 255 {
		return empty(ErrInvalidIdentity)
	}
	base, e := url.Parse(homeserver)
	if e != nil || base.Scheme != "https" || base.Hostname() == "" || base.User != nil || base.Fragment != "" || base.Opaque != "" || base.ForceQuery || base.RawQuery != "" {
		return empty(ErrInvalidIdentity)
	}
	home := strings.TrimRight(base.String(), "/")
	expected := loginIntent{Homeserver: home, User: user, Fallback: fallback}
	var intent loginIntent
	e = l.readPrivate(goLoginIntent, &intent)
	switch {
	case errors.Is(e, os.ErrNotExist):
		var stale goSession
		if e = l.readPrivate(goSessionFile, &stale); !errors.Is(e, os.ErrNotExist) {
			return empty(ErrInvalidIdentity)
		}
		if provisionToken == "" {
			return empty(ErrNoGoSession)
		}
		var random [20]byte
		if _, e = rand.Read(random[:]); e != nil {
			return empty(e)
		}
		intent = expected
		intent.Device = "RTC-GO-" + base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(random[:])
		if intent.Device == fallback || l.writePrivateOnce(goLoginIntent, intent) != nil {
			return empty(ErrGoSessionUnconfirmed)
		}
		login, e := focus.LoginReservedAppserviceDevice(ctx, home, provisionToken, user, intent.Device, policy, transport, l.Live)
		if e != nil {
			return empty(errors.Join(ErrGoSessionUnconfirmed, e))
		}
		session := goSession{Scope: intent, Token: login.TokenForPrivateStore()}
		if e = l.writePrivateOnce(goSessionFile, session); e != nil {
			return empty(errors.Join(ErrGoSessionUnconfirmed, e))
		}
	case e != nil:
		return empty(e)
	case intent.Homeserver != home || intent.User != user || intent.Fallback != fallback ||
		intent.Device == fallback || !focus.ValidDedicatedDeviceID(intent.Device):
		return empty(ErrInvalidIdentity)
	}
	var session goSession
	e = l.readPrivate(goSessionFile, &session)
	if errors.Is(e, os.ErrNotExist) {
		return empty(ErrGoSessionUnconfirmed)
	}
	if e != nil || session.Scope != intent || session.Token == "" || provisionToken != "" && session.Token == provisionToken {
		return empty(ErrInvalidIdentity)
	}
	auth, e := focus.NewAuthorization(home, session.Token, policy, transport)
	if e != nil {
		return empty(ErrInvalidIdentity)
	}
	if e = auth.VerifySession(ctx, home, session.Token, user, intent.Device); e != nil {
		return empty(e)
	}
	if !l.Live() || ctx.Err() != nil {
		return empty(ErrInvalidIdentity)
	}
	return auth, focus.DeviceInboxIdentity{Homeserver: home, User: user, Device: intent.Device}, nil
}
