//go:build linux && goolm && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
)

type providerMicTrack interface {
	Ready() bool
	MutePermanently() error
	WriteSampleIfCurrent([]byte, time.Duration, *uint8, func() bool) error
	Close() error
}
type providerMicPublish func(current func() bool) (providerMicTrack, error)

// GoProviderMicrophone owns the aggregate/downstream Opus track, not the
// Matrix human uplink or a child ghost. A mute/unmute replaces physical
// publication and encoder state so an old packet cannot cross either boundary.
type GoProviderMicrophone struct {
	call      string
	bitrate   int
	current   func() bool
	publish   providerMicPublish
	mu        sync.Mutex
	dead      atomic.Bool
	track     providerMicTrack
	codec     *AudioBridge
	active    func() bool
	muted     bool
	bindUntil time.Time
}

func (r *JoinedGoRoom) NewProviderMicrophone(call string, media AdmittedGoMedia, bitrate int) (*GoProviderMicrophone, error) {
	if !r.Live() || media.Current == nil || !media.Current() || media.Scope == nil {
		return nil, ErrConnectedMedia
	}
	r.mu.Lock()
	room := r.primarySFU()
	owned := r.scope != nil && r.scope == media.Scope && media.Scope.IsLocal(media.Local)
	r.mu.Unlock()
	if room == nil || !owned {
		return nil, ErrConnectedMedia
	}
	return newGoProviderMicrophone(call, bitrate, media.Current, func(current func() bool) (providerMicTrack, error) {
		return room.PublishEncrypted(media.Scope, sfuroom.PublishOptions{Source: sfuroom.Microphone, Stereo: false, Current: current})
	})
}

func newGoProviderMicrophone(call string, bitrate int, current func() bool, publish providerMicPublish) (*GoProviderMicrophone, error) {
	if call == "" || current == nil || !current() || publish == nil {
		return nil, ErrConnectedMedia
	}
	return &GoProviderMicrophone{call: call, bitrate: bitrate, current: current, publish: publish}, nil
}

func (m *GoProviderMicrophone) Live() bool { return m != nil && !m.dead.Load() && m.current() }

func (m *GoProviderMicrophone) Apply(ctx context.Context, muted bool, generation func() bool) error {
	if m == nil || ctx == nil || generation == nil {
		return ErrConnectedMedia
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.Live() || ctx.Err() != nil || !generation() {
		return ErrConnectedMedia
	}
	if err := m.closeLocked(); err != nil {
		return err
	}
	var retired atomic.Bool
	// Setup context is intentionally not stored in the persisted track
	// guard; its successful publication belongs to the full call owner.
	active := func() bool { return !retired.Load() && m.Live() && generation() }
	track, err := m.publish(active)
	if err != nil {
		return err
	}
	if track == nil {
		return ErrConnectedMedia
	}
	keep := false
	defer func() {
		if !keep {
			retired.Store(true)
			_ = track.Close()
		}
	}()
	if ctx.Err() != nil || !active() {
		return ErrConnectedMedia
	}
	var codec *AudioBridge
	if muted {
		if err = track.MutePermanently(); err != nil {
			return err
		}
	} else {
		codec, err = NewAudioBridge(m.bitrate, active)
		if err != nil {
			return err
		}
		if ctx.Err() != nil || !active() {
			codec.Close()
			return ErrConnectedMedia
		}
	}
	m.track = &retirableMicTrack{providerMicTrack: track, retire: func() { retired.Store(true) }}
	m.codec, m.active, m.muted = codec, active, muted
	m.bindUntil = time.Now().Add(3 * time.Second)
	keep = true
	return nil
}

type retirableMicTrack struct {
	providerMicTrack
	retire func()
}

func (t *retirableMicTrack) Close() error { t.retire(); return t.providerMicTrack.Close() }

func (m *GoProviderMicrophone) Ready(muted bool) bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.Live() && m.track != nil && m.muted == muted && m.active() &&
		(muted || m.track.Ready())
}

func (m *GoProviderMicrophone) Push(ctx context.Context, frame rtcwire.Message, generation func() bool) error {
	if m == nil || ctx == nil || generation == nil {
		return ErrConnectedMedia
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.Live() || m.codec == nil || m.track == nil || !generation() || !m.active() {
		return ErrConnectedMedia
	}
	if !m.track.Ready() {
		// A hot unmute can return from signalling before the new TrackLocal
		// binds. Drop real-time input during this bounded setup window.
		if time.Now().Before(m.bindUntil) {
			return nil
		}
		return ErrConnectedMedia
	}
	active := m.active
	guard := func() bool { return generation() && active() }
	return m.codec.EncodeWhatsAppAudio(ctx, m.call, frame, func(b []byte, d time.Duration) error {
		return m.track.WriteSampleIfCurrent(b, d, nil, guard)
	})
}

func (m *GoProviderMicrophone) closeLocked() error {
	if owned, ok := m.track.(*retirableMicTrack); ok {
		owned.retire()
	}
	if m.codec != nil {
		m.codec.Close()
		m.codec = nil
	}
	if m.track != nil {
		err := m.track.Close()
		m.track, m.active = nil, nil
		return err
	}
	return nil
}

func (m *GoProviderMicrophone) Close() error {
	if m == nil {
		return nil
	}
	m.dead.Store(true)
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.closeLocked()
}
