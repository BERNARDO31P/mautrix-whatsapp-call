//go:build linux && goolm && livekit_pinned

package workeripc

import (
	"context"
	"encoding/base64"
	"errors"
	"math"
	"sync"
	"sync/atomic"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
	"maunium.net/go/mautrix/id"
)

var ErrKeyRoute = errors.New("RTC Olm sender has no unambiguous current room key route")

const maxKeyRoutes = 128
const maxRetiredMedia = 8192

type keyAddress struct {
	user  id.UserID
	curve id.Curve25519
}

type deviceKeyRoute struct {
	room   prepared.RoomKeyPermit
	active atomic.Bool
	media  *mediaRoute
}
type mediaAuthorization struct {
	alive atomic.Bool
	scope *mediakey.Scope
}

type mediaRoute struct {
	local         AdmittedGoMedia
	binding       mediakey.Binding
	authorization *mediaAuthorization
	sequence      uint64 // accessed under the device route table lock
}

// GoDeviceKeyRoutes arbitrates one dedicated device inbox. The outer Olm
// envelope has sender/Curve25519 but no authenticated room. Concurrent room
// routes for the same sender/device are explicitly declined, not guessed.
type GoDeviceKeyRoutes struct {
	mu      sync.Mutex
	closed  bool
	room    map[keyAddress]*deviceKeyRoute
	epochs  map[[16]byte]*mediaAuthorization
	retired map[[16]byte]struct{}
}

func NewGoDeviceKeyRoutes() *GoDeviceKeyRoutes {
	return &GoDeviceKeyRoutes{room: make(map[keyAddress]*deviceKeyRoute), epochs: make(map[[16]byte]*mediaAuthorization),
		retired: make(map[[16]byte]struct{})}
}

func addressFor(proof admission.DeviceProof) (keyAddress, bool) {
	if !proof.Confirmed || proof.User == "" || proof.Device == "" || proof.IdentityKey == ([32]byte{}) || proof.SigningKey == ([32]byte{}) {
		return keyAddress{}, false
	}
	return keyAddress{id.UserID(proof.User), id.Curve25519(base64.RawStdEncoding.EncodeToString(proof.IdentityKey[:]))}, true
}

// RegisterRoom accepts only the independently verified dedicated profile's
// joined encrypted room permit. Room authority outlives normal call-key
// retirement so already committed receipts can settle against that room.
func (d *GoDeviceKeyRoutes) RegisterRoom(p prepared.RoomKeyPermit) (func(), error) {
	a, ok := addressFor(p.Sender)
	if d == nil || !ok || p.Room == "" || p.Current == nil || !p.Current() || p.Media != nil {
		return nil, ErrKeyRoute
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || len(d.room) >= maxKeyRoutes || d.room[a] != nil {
		return nil, ErrKeyRoute
	}
	b := &deviceKeyRoute{room: p}
	b.active.Store(true)
	d.room[a] = b
	var once sync.Once
	return func() {
		once.Do(func() {
			b.active.Store(false)
			d.mu.Lock()
			old := b.media
			if old != nil {
				old.authorization.alive.Store(false)
			}
			if d.room[a] == b {
				delete(d.room, a)
			}
			d.mu.Unlock()
			if old != nil {
				d.retire(old.local.Generation, old.authorization)
			}
		})
	}, nil
}

func (d *GoDeviceKeyRoutes) RegisterMedia(m AdmittedGoMedia) (func(), error) {
	if d == nil || m.Scope == nil || !m.Scope.IsLocal(m.Local) || m.Current == nil || !m.Current() ||
		m.Generation == ([16]byte{}) || len(m.Peers) == 0 || len(m.Peers) != len(m.devices) || len(m.Peers) > 33 {
		return nil, ErrKeyRoute
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || len(d.retired)+len(d.epochs) >= maxRetiredMedia || d.epochs[m.Generation] != nil {
		return nil, ErrKeyRoute
	}
	if _, ok := d.retired[m.Generation]; ok {
		return nil, ErrKeyRoute
	}
	routes := make([]*deviceKeyRoute, len(m.Peers))
	unique := make(map[keyAddress]bool, len(m.Peers))
	for i, p := range m.devices {
		key, ok := addressFor(p)
		r, b := d.room[key], m.Peers[i]
		if !ok || unique[key] || r == nil || !r.active.Load() || r.room.Sender != p ||
			r.room.Room != id.RoomID(b.Room) || b.Room != m.Local.Room || b.Slot != m.Local.Slot ||
			b.User != p.User || b.Device != p.Device || r.media != nil || !m.Scope.PeerCurrent(b) {
			return nil, ErrKeyRoute
		}
		unique[key], routes[i] = true, r
	}
	authorization := &mediaAuthorization{scope: m.Scope}
	authorization.alive.Store(true)
	d.epochs[m.Generation] = authorization
	for i, r := range routes {
		r.media = &mediaRoute{local: m, binding: m.Peers[i], authorization: authorization}
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			d.retire(m.Generation, authorization)
		})
	}, nil
}

func (d *GoDeviceKeyRoutes) retire(epoch [16]byte, authorization *mediaAuthorization) {
	authorization.alive.Store(false)
	// Never hold the route lock across the scope lock or claim retirement
	// before egress and installation are irreversibly fenced.
	authorization.scope.Close()
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.epochs[epoch] != authorization {
		return
	}
	delete(d.epochs, epoch)
	d.retired[epoch] = struct{}{}
	for _, r := range d.room {
		if r.media != nil && r.media.authorization == authorization {
			r.media = nil
		}
	}
}

// Resolve runs before decryption and returns guards safe to call inside the
// Olm transaction and media-key scope. They do not reenter this table.
func (d *GoDeviceKeyRoutes) Resolve(ctx context.Context, user id.UserID, key id.Curve25519) (prepared.RoomKeyPermit, error) {
	if d == nil || ctx == nil || ctx.Err() != nil {
		return prepared.RoomKeyPermit{}, ErrKeyRoute
	}
	d.mu.Lock()
	r := d.room[keyAddress{user, key}]
	if d.closed {
		d.mu.Unlock()
		return prepared.RoomKeyPermit{}, ErrKeyRoute
	}
	if r == nil || !r.active.Load() {
		d.mu.Unlock()
		return prepared.RoomKeyPermit{}, errors.Join(ErrKeyRoute, prepared.ErrRoomRoutePending)
	}
	p := r.room
	oldCurrent := p.Current
	roomCurrent := func() bool { return r.active.Load() && oldCurrent() }
	p.Current = roomCurrent
	if m := r.media; m != nil && m.authorization.alive.Load() {
		if m.sequence == math.MaxUint64 {
			d.mu.Unlock()
			return prepared.RoomKeyPermit{}, ErrKeyRoute
		}
		m.sequence++
		receiveCurrent := m.local.receiverCurrent
		if receiveCurrent == nil {
			receiveCurrent = m.local.Current
		}
		p.Media = &prepared.MediaDeliveryPermit{Generation: m.local.Generation, Binding: m.binding, Scope: m.local.Scope,
			Sequence: m.sequence, Current: func() bool { return roomCurrent() && m.authorization.alive.Load() && receiveCurrent() }}
	}
	d.mu.Unlock()
	if !p.Current() {
		return prepared.RoomKeyPermit{}, ErrKeyRoute
	}
	return p, nil
}

// mayResolve lets the independent inbox avoid repeatedly decrypting a
// deferred sender's messages before it has an exact route. It is not proof.
func (d *GoDeviceKeyRoutes) mayResolve(user, key string) bool {
	d.mu.Lock()
	r := d.room[keyAddress{id.UserID(user), id.Curve25519(key)}]
	open := !d.closed && r != nil && r.active.Load()
	d.mu.Unlock()
	return open
}

func (d *GoDeviceKeyRoutes) Retired(epoch [16]byte) bool {
	if d == nil {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	_, known := d.retired[epoch]
	return known
}

func (d *GoDeviceKeyRoutes) Close() {
	if d == nil {
		return
	}
	d.mu.Lock()
	d.closed = true
	for _, r := range d.room {
		r.active.Store(false)
	}
	pending := make(map[[16]byte]*mediaAuthorization, len(d.epochs))
	for epoch, a := range d.epochs {
		a.alive.Store(false)
		pending[epoch] = a
	}
	clear(d.room)
	d.mu.Unlock()
	for epoch, a := range pending {
		d.retire(epoch, a)
	}
}

// OpenRoutedDeviceFeed binds durable inbox delivery to this exact device's
// verified sender routes. Its owner must keep the routes until the inbox stops.
func OpenRoutedDeviceFeed(setup, lifetime context.Context, p *prepared.GoDeviceProfile, directory string, stable bool, routes *GoDeviceKeyRoutes) (*prepared.DeviceInboxPump, error) {
	if p == nil || routes == nil {
		return nil, ErrKeyRoute
	}
	return p.OpenDeviceFeed(setup, lifetime, directory, stable, routes.Resolve, routes.Retired)
}
