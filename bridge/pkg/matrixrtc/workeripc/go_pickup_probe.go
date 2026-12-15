//go:build linux && livekit_pinned && liveopus && cgo

package workeripc

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/purpshell/meowcaller/liveopus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/sfuroom"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/video"
)

var ErrGoPickupProbe = errors.New("Go MatrixRTC pickup lacked matching current decoded media")

type GoPickupProbeConfig struct {
	Room    *sfuroom.Room
	Scope   *mediakey.Scope
	Peer    mediakey.Binding
	Flow    focus.Flow
	FFmpeg  string
	Current func() bool
	// LocalPublications checks the expected encrypted tracks. WarmLocal
	// may send only synthetic silence, never live WhatsApp media.
	LocalPublications func() bool
	WarmLocal         func(context.Context) error
}

type GoPickupProbe struct {
	dead        atomic.Bool
	cfg         GoPickupProbeConfig
	manifest    sfuroom.PeerManifest
	subs        map[sfuroom.MediaSource]*sfuroom.Subscription
	closed      sync.Once
	closeErr    error
	mic, camera bool
}

func (p *GoPickupProbe) Subscription(source sfuroom.MediaSource) *sfuroom.Subscription {
	if p == nil || !p.Current() {
		return nil
	}
	return p.subs[source]
}

func (p *GoPickupProbe) Current() bool {
	if p == nil || p.dead.Load() || p.cfg.Current == nil || !p.cfg.Current() || !p.cfg.Room.Usable() ||
		!p.cfg.LocalPublications() || !p.cfg.Scope.PeerKeyReady(p.cfg.Peer) {
		return false
	}
	next, e := p.cfg.Room.ObservePeerManifest(p.cfg.Scope, sfuroom.ManifestRequest{Peer: p.cfg.Peer, Flow: p.cfg.Flow, Current: p.cfg.Current})
	if e != nil || !p.manifest.Same(next) {
		return false
	}
	for _, s := range p.subs {
		if !s.Live() {
			return false
		}
	}
	return true
}

func (p *GoPickupProbe) Close() error {
	if p == nil {
		return nil
	}
	p.dead.Store(true)
	p.closed.Do(func() {
		for _, s := range p.subs {
			p.closeErr = errors.Join(p.closeErr, s.Close())
		}
	})
	return p.closeErr
}

// Evidence never invents or derives consent from a LiveKit connection.
// The Matrix call reducer must first supply the matching explicit accepted
// membership. Stale/failed media can only remove readiness.
func (p *GoPickupProbe) Evidence(base PickupDecision) (PickupDecision, error) {
	if !p.Current() || !base.ExplicitAccept || base.ExplicitDecline || base.Current == nil || !base.Current() ||
		base.Peer.User != p.cfg.Peer.User || base.Peer.Device != p.cfg.Peer.Device || base.Peer.Member != p.cfg.Peer.Member {
		return PickupDecision{}, ErrGoPickupProbe
	}
	active := base.Current
	base.Current = func() bool { return active() && p.Current() }
	base.TransportReady, base.LocalPublicationsReady, base.PeerKeyReady = true, true, true
	base.MicActive, base.MicDecoded = p.mic, p.mic
	base.CameraActive, base.CameraDecoded = p.camera, p.camera
	return base, nil
}

// ProbeGoPickup opens only the exact advertised encrypted publications
// and demands real native decode for every active microphone/video stream.
// A present muted or audio/video-disabled peer can legitimately have none.
func ProbeGoPickup(ctx context.Context, c GoPickupProbeConfig) (*GoPickupProbe, error) {
	if ctx == nil || ctx.Err() != nil || c.Room == nil || c.Scope == nil || c.Current == nil ||
		c.LocalPublications == nil || !c.Current() || !c.LocalPublications() ||
		!c.Scope.PeerKeyReady(c.Peer) {
		return nil, ErrGoPickupProbe
	}
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	m, e := c.Room.ObservePeerManifest(c.Scope, sfuroom.ManifestRequest{Peer: c.Peer, Flow: c.Flow, Current: c.Current})
	if e != nil {
		return nil, errors.Join(ErrGoPickupProbe, e)
	}
	p := &GoPickupProbe{cfg: c, manifest: m, subs: make(map[sfuroom.MediaSource]*sfuroom.Subscription)}
	ok := false
	defer func() {
		if !ok {
			_ = p.Close()
		}
	}()
	if c.WarmLocal != nil {
		if e = c.WarmLocal(probeCtx); e != nil {
			return nil, errors.Join(ErrGoPickupProbe, e)
		}
	}
	type startedTrack struct {
		s    *sfuroom.Subscription
		pick sfuroom.AdvertisedTrack
	}
	var ready []startedTrack
	for _, track := range m.Tracks {
		if track.Muted {
			continue
		}
		switch track.Source {
		case sfuroom.Microphone:
			p.mic = true
		case sfuroom.Camera, sfuroom.ScreenShare:
			p.camera = true
		default:
			// The one-Matrix-human pickup adapter does not subscribe to
			// audio from an unrelated desktop share as a microphone.
			continue
		}
		s, e := c.Room.SubscribeEncrypted(probeCtx, c.Scope, sfuroom.ReceiveRequest{
			Peer: c.Peer, Flow: c.Flow, ParticipantSID: m.ParticipantSID, TrackSID: track.SID, Source: track.Source, Current: c.Current,
		})
		if e != nil {
			return nil, errors.Join(ErrGoPickupProbe, e)
		}
		p.subs[track.Source] = s
		ready = append(ready, startedTrack{s, track})
	}
	res := make(chan error, len(ready))
	for _, item := range ready {
		go func(t startedTrack) {
			res <- verifyPickupDecode(probeCtx, t.s, c.Peer, t.pick.Source, c.FFmpeg)
		}(item)
	}
	var failed error
	for range ready {
		if e := <-res; e != nil {
			failed = errors.Join(failed, e)
			cancel()
		}
	}
	if failed != nil || probeCtx.Err() != nil || !p.Current() {
		return nil, errors.Join(ErrGoPickupProbe, failed)
	}
	ok = true
	return p, nil
}

type pickupFrameReader interface {
	Live() bool
	ReadFrame(context.Context) (sfuroom.ReceivedFrame, error)
	RequestKeyFrame() error
}

func verifyPickupDecode(ctx context.Context, s pickupFrameReader, peer mediakey.Binding, source sfuroom.MediaSource, binary string) error {
	var codec *video.Process
	defer func() {
		if codec != nil {
			codec.Close()
		}
	}()
	var done <-chan error
	var clock video.Clock
	var headers video.H264ParameterSets
	var selected video.Codec
	var requestedAt time.Time
	for ctx.Err() == nil && s.Live() {
		select {
		case e := <-done:
			return e
		default:
		}
		quick, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
		f, e := s.ReadFrame(quick)
		cancel()
		if errors.Is(e, sfuroom.ErrRemoteReadWindow) || errors.Is(e, context.DeadlineExceeded) && ctx.Err() == nil {
			continue
		}
		if e != nil {
			return e
		}
		if !s.Live() || f.Peer != peer || f.Source != source || f.Discontinuity && codec != nil {
			return ErrGoPickupProbe
		}
		if source == sfuroom.Microphone {
			if f.Codec != mediakey.Opus {
				return ErrGoPickupProbe
			}
			d, e := liveopus.NewDecoder()
			if e != nil {
				return e
			}
			pcm, e := d.Decode(f.Data)
			d.Close()
			if e != nil || len(pcm) == 0 {
				return ErrGoPickupProbe
			}
			clear(pcm)
			return nil
		}
		k := nativeCodec(f.Codec)
		if k == 0 || selected != 0 && selected != k {
			return ErrGoPickupProbe
		}
		data := f.Data
		if k == video.H264 {
			h, e := headers.Prepare(data)
			if e != nil || h.Changed && codec != nil {
				return ErrGoPickupProbe
			}
			if !h.Picture {
				continue
			}
			data = h.Data
		}
		if codec == nil {
			if !video.CanStart(k, data) {
				if requestedAt.IsZero() || time.Since(requestedAt) >= time.Second {
					if e = s.RequestKeyFrame(); e != nil {
						return e
					}
					requestedAt = time.Now()
				}
				continue
			}
			codec, e = video.Start(ctx, binary, video.Config{Codec: k, Target: video.ToWhatsApp}, s.Live)
			if e != nil {
				return e
			}
			selected = k
			finished := make(chan error, 1)
			done = finished
			go func(p *video.Process) {
				_, e := p.Read(ctx)
				finished <- e
			}(codec)
		}
		ticks, _, e := clock.Advance(f.RTPTimestamp)
		if e != nil {
			return e
		}
		if e = codec.Push(video.Frame{Data: data, Ticks: ticks}); e != nil {
			return e
		}
	}
	return ErrGoPickupProbe
}
