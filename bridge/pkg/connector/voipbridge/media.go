package voipbridge

import (
	"context"
	"errors"
	"io"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/whatsmeow/types"
)

// WhatsApp's MLow decoder and encoder exchange 960 mono float32 samples
// at 16 kHz (60 ms/frame). MatrixRTC's audio is usually 48 kHz Opus, so the
// RTC adapter must resample, encode/decode and maintain a media clock.
const (
	AudioSampleRate     = 16000
	AudioFrameSamples   = 960
	DefaultJitterFrames = 6
)

var ErrBadFrame = errors.New("voipbridge: invalid audio/video frame")

var ErrVideoInspectionDue = errors.New("voipbridge: video state inspection due")

// GroupCameraSource identifies the exact provider device of an aggregate
// picture. It is local metadata, not a Matrix identity or a wire field.
type GroupCameraSource struct {
	Device types.JID
	PID    uint32
	Roster uint32
}

// GroupVideoRole is the locally authenticated source role, not a wire field.
type GroupVideoRole struct {
	Sender      types.JID
	Revision    uint64
	ScreenShare bool
}

// EncodedVideoFrame holds an encoded access unit and its transport metadata.
type EncodedVideoFrame struct {
	GroupRole           GroupVideoRole
	Timestamp           uint64
	Generation          uint64
	Data                []byte
	Orientation         int
	GroupCamera         GroupCameraSource
	groupVideoRevision  uint64
	directVideoRevision uint64
	directVideoCurrent  func() bool
}

// AudioFromWhatsApp keeps the local validity of mixed group PCM until the
// caller commits it to transport. Direct PCM has no group provider fence.
type AudioFromWhatsApp struct {
	PCM     []float32
	current func() bool
}

func (a AudioFromWhatsApp) Current() bool {
	return a.current == nil || a.current()
}

// MediaBus is a bounded, memory-only transport between a WhatsApp call and the
// MatrixRTC transport. It copies media before enqueueing and does not perform
// signalling or encryption.
type MediaBus struct {
	fromWhatsAppAudio            chan AudioFromWhatsApp
	toWhatsAppAudio              chan []float32
	fromWhatsAppVideo            chan EncodedVideoFrame
	audioMu                      sync.Mutex
	audioMuted                   bool
	audioGeneration              atomic.Uint64
	videoResync                  atomic.Bool
	videoOrientation             atomic.Int32
	groupVideoQueued             bool // guarded by admissionMu
	directVideoRevision          uint64
	directVideoBlocked           bool
	closed                       chan struct{}
	admissionMu                  sync.RWMutex
	closeOnce                    sync.Once
	participantMedia             map[ParticipantMediaKey]*ParticipantMediaTrack
	participantRosterTransaction uint32
	participantRosterRevision    uint64
	participantPendingRoster     map[string]ParticipantRosterDevice
	participantEpochRoster       uint32
	participantEpochValid        bool
	participantKeyTransaction    uint32
	participantObservedRoster    uint32
	participantRoster            map[string]ParticipantRosterDevice
	participantEpochRevision     uint64
	participantEpochChanged      chan struct{}
	participantSources           map[ParticipantMediaKey]struct{}
	participantSourcesChanged    chan struct{}
}

func NewMediaBus(capacity int) *MediaBus {
	if capacity < 1 {
		capacity = DefaultJitterFrames
	}
	return &MediaBus{
		fromWhatsAppAudio:         make(chan AudioFromWhatsApp, capacity),
		toWhatsAppAudio:           make(chan []float32, capacity),
		fromWhatsAppVideo:         make(chan EncodedVideoFrame, capacity),
		closed:                    make(chan struct{}),
		participantEpochChanged:   make(chan struct{}),
		participantSourcesChanged: make(chan struct{}),
	}
}

// enqueueLatest drops an old frame if the consumer cannot keep up: blocking a
// real-time receive loop on an unrelated transport would accumulate latency.
func enqueueLatest[T any](queue chan T, item T, done <-chan struct{}) error {
	select {
	case <-done:
		return io.ErrClosedPipe
	default:
	}
	select {
	case queue <- item:
		return nil
	default:
	}
	select {
	case <-queue:
	default:
	}
	select {
	case <-done:
		return io.ErrClosedPipe
	case queue <- item:
		return nil
	default:
		return nil // competing writers already filled the queue
	}
}

func (m *MediaBus) WriteFrame(frame []float32) error {
	return m.writePCM(frame, nil)
}

// WriteGroupPCM implements the optional provider mixed audio sink. The guard
// must remain quick and may be called after enqueue, but no media I/O is run
// while either queue or provider ownership is locked.
func (m *MediaBus) WriteGroupPCM(frame []float32, current func() bool) error {
	if current == nil {
		return ErrBadFrame
	}
	return m.writePCM(frame, current)
}

func (m *MediaBus) writePCM(frame []float32, current func() bool) error {
	m.admissionMu.RLock()
	defer m.admissionMu.RUnlock()
	select {
	case <-m.closed:
		return io.ErrClosedPipe
	default:
	}
	if len(frame) != AudioFrameSamples {
		return ErrBadFrame
	}
	// Invalid decoder output was previously discarded by the wire pump.
	// Drop it here instead, before it can evict valid queued audio. Keep
	// the sink running (including the upstream playout prefill).
	for _, sample := range frame {
		if math.IsNaN(float64(sample)) || sample < -1 || sample > 1 {
			return nil
		}
	}
	if current != nil && !current() {
		return nil
	}
	return enqueueLatest(m.fromWhatsAppAudio, AudioFromWhatsApp{PCM: append([]float32(nil), frame...), current: current}, m.closed)
}

// SetOrientation implements meowcaller's VideoOrientationSink. The orientation
// is clockwise quarter turns and is sampled when each encoded access unit is
// enqueued, so the local RTC wire preserves the peer's display metadata.
func (m *MediaBus) SetOrientation(orientation int) {
	if orientation < 0 || orientation > 3 {
		return
	}
	m.videoOrientation.Store(int32(orientation))
}

// RequestVideoResync invalidates the queued dependency chain before the next IDR.
// Serialize with video admission so an old producer cannot refill the drained queue.
func (m *MediaBus) RequestVideoResync() {
	m.admissionMu.Lock()
	defer m.admissionMu.Unlock()
	m.videoResync.Store(true)
	drainMediaQueue(m.fromWhatsAppVideo)
}
func (m *MediaBus) TakeVideoResync() bool { return m.videoResync.Swap(false) }

// RestartAggregateDownlink is called only after the previous aggregate pumps
// have stopped. Drop queued pre-resume audio and restart video from an IDR.
func (m *MediaBus) RestartAggregateDownlink() {
	m.admissionMu.Lock()
	defer m.admissionMu.Unlock()
	drainMediaQueue(m.fromWhatsAppAudio)
	drainMediaQueue(m.fromWhatsAppVideo)
	m.videoResync.Store(true)
}

// A truncated GOP is unusable. Discard the queued dependency chain and wait for a fresh IDR.
func (m *MediaBus) TryVideo(frame EncodedVideoFrame) bool {
	m.admissionMu.Lock()
	defer m.admissionMu.Unlock()
	return m.tryVideoLocked(frame)
}

// SetDirectVideoFence invalidates queued and already dequeued direct pictures
// at a camera transition. The matching start must be written to IPC before
// opening admission again. Aggregate group video has separate source fences.
func (m *MediaBus) SetDirectVideoFence(revision uint64, open bool) {
	m.admissionMu.Lock()
	defer m.admissionMu.Unlock()
	if revision == 0 || revision < m.directVideoRevision {
		return
	}
	if revision != m.directVideoRevision {
		m.directVideoRevision = revision
		m.videoResync.Store(true)
		drainMediaQueue(m.fromWhatsAppVideo)
	}
	m.directVideoBlocked = !open
}

func (m *MediaBus) DirectVideoScope() (revision uint64, open bool) {
	m.admissionMu.RLock()
	defer m.admissionMu.RUnlock()
	return m.directVideoRevision, !m.directVideoBlocked
}

// TryDirectVideo rechecks the local camera control scope after classifying the
// encoded unit. No pre-stop frame can enter the post-resume transport epoch.
func (m *MediaBus) TryDirectVideo(revision uint64, frame EncodedVideoFrame, current func() bool) bool {
	m.admissionMu.Lock()
	defer m.admissionMu.Unlock()
	if m.directVideoBlocked || m.directVideoRevision != revision || (current != nil && !current()) {
		return false
	}
	frame.directVideoRevision = revision
	frame.directVideoCurrent = current
	return m.tryVideoLocked(frame)
}

// GroupVideoRevision captures the local fence for an access unit authenticated
// by the provider receive registry. Aggregate video intentionally does not
// require a complete PID-to-Matrix-identity map; independent tracks still do.
func (m *MediaBus) GroupVideoRevision(roster, key uint32) uint64 {
	m.admissionMu.RLock()
	defer m.admissionMu.RUnlock()
	if !m.participantEpochValid || roster != m.participantEpochRoster ||
		roster != m.participantRosterTransaction || key != m.participantKeyTransaction {
		return 0
	}
	return m.participantEpochRevision
}

// TryGroupVideo rechecks the revision after source selection, which can race
// a roster or key update. The revision is local only and never sent on IPC.
func (m *MediaBus) TryGroupVideo(revision uint64, frame EncodedVideoFrame) bool {
	m.admissionMu.Lock()
	defer m.admissionMu.Unlock()
	if !m.participantEpochValid || m.participantEpochRoster != m.participantRosterTransaction ||
		revision == 0 || revision != m.participantEpochRevision {
		return false
	}
	frame.groupVideoRevision = revision
	if !m.tryVideoLocked(frame) {
		return false
	}
	m.groupVideoQueued = true
	return true
}

// VideoFrameCurrent also fences frames already removed from the queue. The
// caller can check just before IPC transmission, but cannot retract a frame whose
// write already began. Untagged direct video has no group-epoch dependency.
func (m *MediaBus) VideoFrameCurrent(frame EncodedVideoFrame) bool {
	m.admissionMu.RLock()
	defer m.admissionMu.RUnlock()
	if frame.groupVideoRevision == 0 {
		return !m.directVideoBlocked && frame.directVideoRevision == m.directVideoRevision &&
			(frame.directVideoCurrent == nil || frame.directVideoCurrent())
	}
	return frame.groupVideoRevision == m.participantEpochRevision
}

// tryVideoLocked is shared by both video admission paths. Unlike PCM, video
// frames cannot be individually evicted without invalidating later frames.
func (m *MediaBus) tryVideoLocked(frame EncodedVideoFrame) bool {
	// A new request may arrive after the selector checked TakeVideoResync.
	// Reject that frame and let the selector observe the new request.
	if m.videoResync.Load() {
		return false
	}
	select {
	case <-m.closed:
		return false
	default:
	}
	// All writers hold admissionMu exclusively, so only a consumer can
	// change occupancy here. Avoid copying a frame we will drop.
	// A frame that cannot fit on the wire is also a dependency loss.
	// Refuse it before copying into the queue, leaving audio unaffected.
	if len(frame.Data) > rtcwire.MaxQueuedVideoBytes || len(m.fromWhatsAppVideo) == cap(m.fromWhatsAppVideo) {
		m.videoResync.Store(true)
		drainMediaQueue(m.fromWhatsAppVideo)
		return false
	}
	frame.Data = append([]byte(nil), frame.Data...)
	m.fromWhatsAppVideo <- frame
	return true
}

func (m *MediaBus) WriteVideo(accessUnit []byte) error {
	m.admissionMu.Lock()
	defer m.admissionMu.Unlock()
	select {
	case <-m.closed:
		return io.ErrClosedPipe
	default:
	}
	if len(accessUnit) == 0 {
		return ErrBadFrame
	}
	frame := EncodedVideoFrame{
		Data:        accessUnit,
		Orientation: int(m.videoOrientation.Load()),
	}
	// Drop a frame while resynchronising, rather than retaining a partial GOP.
	m.tryVideoLocked(frame)
	return nil
}

// SetAudioMuted discards queued outgoing PCM and advances the generation when
// the microphone state changes.
func (m *MediaBus) SetAudioMuted(muted bool) {
	m.audioMu.Lock()
	defer m.audioMu.Unlock()
	if m.audioMuted != muted {
		m.audioMuted = muted
		m.audioGeneration.Add(1)
	}
	if muted {
		for {
			select {
			case <-m.toWhatsAppAudio:
			default:
				return
			}
		}
	}
}

// AudioFrameGeneration invalidates any pre-read PCM held by a codec packetizer
// after a microphone mute or unmute transition. It does not revoke a packet
// already handed to the transport.
func (m *MediaBus) AudioFrameGeneration() uint64 { return m.audioGeneration.Load() }

// ReadFrame supplies decoded MatrixRTC audio (after resampling) to WhatsApp.
// Meowcaller invokes this on its paced RTP send loop: it MUST NOT block while
// waiting for Matrix audio or it would stall outgoing RTP and incoming processing.
// Missing frames become silence instead of unbounded queue latency.
func (m *MediaBus) ReadFrame() ([]float32, error) {
	m.admissionMu.RLock()
	defer m.admissionMu.RUnlock()
	m.audioMu.Lock()
	defer m.audioMu.Unlock()
	select {
	case <-m.closed:
		return nil, io.EOF
	default:
	}
	select {
	case <-m.closed:
		return nil, io.EOF
	case frame := <-m.toWhatsAppAudio:
		return frame, nil
	default:
		return make([]float32, AudioFrameSamples), nil
	}
}

func (m *MediaBus) SendAudioToWhatsApp(frame []float32) error {
	m.admissionMu.RLock()
	defer m.admissionMu.RUnlock()
	select {
	case <-m.closed:
		return io.ErrClosedPipe
	default:
	}
	if len(frame) != AudioFrameSamples {
		return ErrBadFrame
	}
	m.audioMu.Lock()
	defer m.audioMu.Unlock()
	if m.audioMuted {
		return nil
	}
	return enqueueLatest(m.toWhatsAppAudio, append([]float32(nil), frame...), m.closed)
}

func (m *MediaBus) NextAudioFromWhatsApp(ctx context.Context) ([]float32, error) {
	frame, err := m.NextAudioForTransport(ctx)
	return frame.PCM, err
}

func (m *MediaBus) NextAudioForTransport(ctx context.Context) (AudioFromWhatsApp, error) {
	for {
		if err := ctx.Err(); err != nil {
			return AudioFromWhatsApp{}, err
		}
		select {
		case <-m.closed:
			return AudioFromWhatsApp{}, io.EOF
		default:
		}
		select {
		case <-m.closed:
			return AudioFromWhatsApp{}, io.EOF
		case <-ctx.Done():
			return AudioFromWhatsApp{}, ctx.Err()
		case frame := <-m.fromWhatsAppAudio:
			if !frame.Current() {
				continue
			}
			select {
			case <-m.closed:
				return AudioFromWhatsApp{}, io.EOF
			default:
				if err := ctx.Err(); err != nil {
					return AudioFromWhatsApp{}, err
				}
				return frame, nil
			}
		}
	}
}

func (m *MediaBus) NextVideoFromWhatsApp(ctx context.Context) (EncodedVideoFrame, error) {
	return m.NextVideoFromWhatsAppOrTick(ctx, nil)
}

// NextVideoFromWhatsAppOrTick lets the sole video consumer check explicit
// provider state without allocating a timeout context on every picture.
func (m *MediaBus) NextVideoFromWhatsAppOrTick(ctx context.Context, tick <-chan time.Time) (EncodedVideoFrame, error) {
	for {
		if err := ctx.Err(); err != nil {
			return EncodedVideoFrame{}, err
		}
		select {
		case <-m.closed:
			return EncodedVideoFrame{}, io.EOF
		default:
		}
		select {
		case <-m.closed:
			return EncodedVideoFrame{}, io.EOF
		case <-ctx.Done():
			return EncodedVideoFrame{}, ctx.Err()
		case <-tick:
			return EncodedVideoFrame{}, ErrVideoInspectionDue
		case frame := <-m.fromWhatsAppVideo:
			if !m.VideoFrameCurrent(frame) {
				continue
			}
			select {
			case <-m.closed:
				return EncodedVideoFrame{}, io.EOF
			default:
				if err := ctx.Err(); err != nil {
					return EncodedVideoFrame{}, err
				}
				return frame, nil
			}
		}
	}
}

// Close unblocks pending media readers and guarantees late writers cannot panic.
func (m *MediaBus) Close() error {
	m.closeOnce.Do(func() {
		m.admissionMu.Lock()
		defer m.admissionMu.Unlock()
		close(m.closed)
		m.participantRoster = nil
		m.participantPendingRoster = nil
		// Producers cannot enter after this point. Drop retained media rather
		// than leaving a closed bus holding the final audio/video frames.
		drainMediaQueue(m.fromWhatsAppAudio)
		drainMediaQueue(m.toWhatsAppAudio)
		drainMediaQueue(m.fromWhatsAppVideo)
		m.revokeParticipantMediaLocked()
	})
	return nil
}

func drainMediaQueue[T any](queue chan T) {
	for {
		select {
		case <-queue:
		default:
			return
		}
	}
}
