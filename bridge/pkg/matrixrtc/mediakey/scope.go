package mediakey

import (
	"errors"
	"math"
	"sync"
	"time"
)

const (
	maxPeers   = 128
	maxHistory = 512
)

var (
	ErrStaleKey     = errors.New("obsolete MatrixRTC media key")
	ErrMissingKey   = errors.New("no active MatrixRTC media key for this scope")
	ErrWaitForPeers = errors.New("new outbound key is not yet allowed for media")
	ErrScopeClosed  = errors.New("MatrixRTC media key scope is closed")
)

type deviceOwner struct{ user, device string }

type receiveSlot struct {
	key      [keySize]byte
	sequence uint64
}

type receiveKeys struct {
	binding Binding
	keys    [Slots]receiveSlot
}

type LocalChange struct {
	owner  *Scope
	serial uint64
}

type localKey struct {
	index       uint8
	key         [keySize]byte
	serial      uint64
	readyAt     time.Time
	distributed bool
}

// Scope belongs to one admitted call owner. It does not treat Matrix event
// delivery as roster completeness. The call owner must retire the scope if
// its independent admission proof cannot be maintained.
type Scope struct {
	mu              sync.RWMutex
	local           Binding
	peers           map[deviceOwner]*receiveKeys
	members         map[string]deviceOwner
	floor           map[deviceOwner]uint64
	pending, active *localKey
	lastSerial      uint64
	closed          bool
	now             func() time.Time
	delay           time.Duration
}

func NewScope(local Binding, delay time.Duration, now func() time.Time) (*Scope, error) {
	if !local.valid() || delay < 0 {
		return nil, ErrIneligible
	}
	if now == nil {
		now = time.Now
	}
	return &Scope{local: local, delay: delay, now: now, peers: make(map[deviceOwner]*receiveKeys),
		members: make(map[string]deviceOwner), floor: make(map[deviceOwner]uint64)}, nil
}

func (s *Scope) matchesRoom(peer Binding) bool {
	return peer.Room == s.local.Room && peer.Slot == s.local.Slot && peer.Format == s.local.Format
}

// AdmitPeer is only for peers already admitted by the worker's authenticated
// room and device checks. A retired or superseded join epoch cannot re-enter.
func (s *Scope) AdmitPeer(binding Binding) error {
	if !binding.valid() || !s.matchesRoom(binding) ||
		(binding.User == s.local.User && binding.Device == s.local.Device) || binding.Member == s.local.Member {
		return ErrIneligible
	}
	owner := deviceOwner{binding.User, binding.Device}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrScopeClosed
	}
	current := s.peers[owner]
	if current != nil && current.binding == binding {
		return nil
	}
	if binding.JoinEpoch <= s.floor[owner] {
		return ErrStaleKey
	}
	if other, exists := s.members[binding.Member]; exists && other != owner {
		return ErrIneligible
	}
	if current == nil && len(s.peers) >= maxPeers || s.floor[owner] == 0 && len(s.floor) >= maxHistory {
		return ErrIneligible
	}
	if current != nil {
		clear(current.keys[:])
		delete(s.members, current.binding.Member)
	}
	s.floor[owner] = binding.JoinEpoch
	s.peers[owner] = &receiveKeys{binding: binding}
	s.members[binding.Member] = owner
	return nil
}

// RetirePeer retires exactly this incarnation; a late cleanup cannot erase a
// replacement join. It does not claim retirement on another user's device.
func (s *Scope) RetirePeer(binding Binding) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	owner := deviceOwner{binding.User, binding.Device}
	current := s.peers[owner]
	if current == nil || current.binding != binding {
		return false
	}
	clear(current.keys[:])
	delete(s.peers, owner)
	delete(s.members, current.binding.Member)
	return true
}

// InstallInbound rechecks the stamped participation after decoding. Monotonic
// receipt ordering blocks completion races, not a delayed same-device legacy
// packet first observed after a rejoin (the carrier has no join nonce).
func (s *Scope) InstallInbound(key Inbound) (changed bool, err error) {
	return s.InstallInboundIfCurrent(key, nil)
}

// InstallInboundIfCurrent adds a local call-owner generation check at key
// commit. current must be a fast check and must not call this scope. The
// owner still retires the scope when its call admission is lost.
func (s *Scope) InstallInboundIfCurrent(key Inbound, currentOwner func() bool) (changed bool, err error) {
	defer clear(key.key[:])
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false, ErrScopeClosed
	}
	owner := deviceOwner{key.binding.User, key.binding.Device}
	current := s.peers[owner]
	if current == nil || current.binding != key.binding || key.sequence == 0 || currentOwner != nil && !currentOwner() {
		return false, ErrStaleKey
	}
	slot := &current.keys[key.index]
	if key.sequence <= slot.sequence {
		return false, ErrStaleKey
	}
	changed = slot.sequence == 0 || slot.key != key.key
	slot.key, slot.sequence = key.key, key.sequence
	return changed, nil
}

// PrepareLocal stages a 32-byte (or stronger supported) source secret. No
// frame can select it until the owner acknowledges actual distribution and the
// delay floor elapses. This does not send anything to Matrix.
func (s *Scope) PrepareLocal(index int, material []byte) (LocalChange, error) {
	if index < 0 || index >= Slots || len(material) < 32 || len(material) > 3072 {
		return LocalChange{}, ErrIneligible
	}
	key, err := derive(material)
	if err != nil {
		return LocalChange{}, err
	}
	defer clear(key[:])
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.lastSerial == math.MaxUint64 {
		return LocalChange{}, ErrScopeClosed
	}
	if s.active != nil && s.active.index == uint8(index) {
		return LocalChange{}, ErrIneligible
	}
	if s.pending != nil && s.pending.distributed {
		// Coalesce requests in the call actor until the acknowledged switch
		// completes, instead of overlapping two distribution windows.
		return LocalChange{}, ErrWaitForPeers
	}
	if s.pending != nil {
		clear(s.pending.key[:])
		s.pending = nil
	}
	s.lastSerial++
	s.pending = &localKey{index: uint8(index), key: key, serial: s.lastSerial}
	return LocalChange{s, s.lastSerial}, nil
}

func (s *Scope) matchesLocal(change LocalChange) bool {
	return change.owner == s && s.pending != nil && s.pending.serial == change.serial
}

func (s *Scope) MarkDistributed(change LocalChange) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrScopeClosed
	}
	if !s.matchesLocal(change) {
		return ErrStaleKey
	}
	if !s.pending.distributed {
		s.pending.distributed = true
		s.pending.readyAt = s.now().Add(s.delay)
	}
	return nil
}

func (s *Scope) Activate(change LocalChange) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrScopeClosed
	}
	if !s.matchesLocal(change) {
		return ErrStaleKey
	}
	if !s.pending.distributed || s.now().Before(s.pending.readyAt) {
		return ErrWaitForPeers
	}
	if s.active != nil {
		clear(s.active.key[:])
	}
	s.active = s.pending
	s.pending = nil
	return nil
}

// SuspendLocal invalidates both an active sender and any still-pending
// switch. The call owner must also stop/retire the corresponding physical
// sender and fence egress; stopping the local key lookup is not wire proof.
func (s *Scope) SuspendLocal() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.clearLocal()
}

func (s *Scope) clearLocal() {
	if s.pending != nil {
		clear(s.pending.key[:])
		s.pending = nil
	}
	if s.active != nil {
		clear(s.active.key[:])
		s.active = nil
	}
}

func (s *Scope) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	s.clearLocal()
	for _, p := range s.peers {
		clear(p.keys[:])
	}
	clear(s.peers)
	clear(s.members)
	clear(s.floor)
}

// Use functions here are deliberately private to the crypto package. The
// eventual codec adapters must transform synchronously and must not perform
// network I/O, reenter the Scope, retain the key, or cache frame ciphers beyond
// revocation. Return to the actor before the egress authorization check.
func (s *Scope) withInbound(binding Binding, index uint8, transform func([keySize]byte) ([]byte, error)) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrScopeClosed
	}
	peer := s.peers[deviceOwner{binding.User, binding.Device}]
	if peer == nil || peer.binding != binding {
		return nil, ErrStaleKey
	}
	value := peer.keys[index]
	if value.sequence == 0 {
		return nil, ErrMissingKey
	}
	defer clear(value.key[:])
	return transform(value.key)
}

// OutboundEpoch identifies one already activated sender key without revealing
// the key or its mutable slot. An epoch never becomes live again after rotation.
type OutboundEpoch struct {
	scope  *Scope
	serial uint64
}

func (s *Scope) CurrentOutbound() (OutboundEpoch, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return OutboundEpoch{}, ErrScopeClosed
	}
	if s.active == nil {
		return OutboundEpoch{}, ErrMissingKey
	}
	return OutboundEpoch{scope: s, serial: s.active.serial}, nil
}

func (e OutboundEpoch) Live() bool {
	if e.scope == nil || e.serial == 0 {
		return false
	}
	e.scope.mu.RLock()
	defer e.scope.mu.RUnlock()
	return !e.scope.closed && e.scope.active != nil && e.scope.active.serial == e.serial
}

// MatchesLocal prevents a separately admitted participant from publishing
// against another participant's room/slot salt or activated sender.
func (s *Scope) IsLocal(binding Binding) bool { return s.local == binding }

// MatchesLocalDevice validates a consumer's RTC room, slot and device.
func (s *Scope) MatchesLocalDevice(room, slot, user, device string) bool {
	return s != nil && s.local.Room == room && s.local.Slot == slot && s.local.User == user && s.local.Device == device
}

func (s *Scope) MatchesLocal(room, slot, user, device, member string) bool {
	return s.local.Room == room && s.local.Slot == slot && s.local.User == user && s.local.Device == device && s.local.Member == member
}

func (s *Scope) withOutbound(serial uint64, transform func(uint8, [keySize]byte) ([]byte, error)) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrScopeClosed
	}
	if s.active == nil {
		return nil, ErrMissingKey
	}
	if serial != 0 && s.active.serial != serial {
		return nil, ErrStaleKey
	}
	key := s.active.key
	defer clear(key[:])
	return transform(s.active.index, key)
}

// PeerCurrent reports whether the exact independently admitted participation
// still owns this scoped media receiver. It does not prove roster authority.
func (s *Scope) PeerCurrent(binding Binding) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return false
	}
	peer := s.peers[deviceOwner{binding.User, binding.Device}]
	return peer != nil && peer.binding == binding
}

// PendingMaterial binds an outbound send to the staged key and index. The
// digest check alone does not acknowledge delivery or activate a key.
func (s *Scope) PendingMaterial(change LocalChange, index int, material []byte) bool {
	if index < 0 || index >= Slots || len(material) < 32 || len(material) > 3072 {
		return false
	}
	key, err := derive(material)
	if err != nil {
		return false
	}
	defer clear(key[:])
	s.mu.RLock()
	defer s.mu.RUnlock()
	return !s.closed && s.matchesLocal(change) && !s.pending.distributed && s.pending.index == uint8(index) && s.pending.key == key
}

func (s *Scope) PendingDelivery(change LocalChange) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return !s.closed && s.matchesLocal(change) && !s.pending.distributed
}

// PeerKeyReady reports actual imported key material for this exact current
// member. It is not interchangeable with an advertised encrypted track.
func (s *Scope) PeerKeyReady(binding Binding) bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return false
	}
	peer := s.peers[deviceOwner{binding.User, binding.Device}]
	if peer == nil || peer.binding != binding {
		return false
	}
	for i := range peer.keys {
		if peer.keys[i].sequence != 0 {
			return true
		}
	}
	return false
}
