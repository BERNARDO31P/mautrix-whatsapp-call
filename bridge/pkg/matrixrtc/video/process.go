//go:build linux

package video

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"hash/adler32"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	frameBudget = 250 * time.Millisecond
	maxPending  = 8
)

type Target uint8

const (
	// ToMatrix letterboxes to the existing 640×480 sender envelope,
	// applying the source's clockwise quarter turns to the pixels.
	ToMatrix Target = iota + 1
	// ToWhatsApp matches the provider's constrained baseline profile.
	ToWhatsApp
)

type Config struct {
	Codec       Codec
	Target      Target
	Orientation uint8
	// RateTier mirrors the incumbent adaptive bitrate steps. The call actor
	// must replace the process, rather than splice distinct encoder GOPs.
	RateTier uint8
}

func (c Config) args() ([]string, error) {
	if c.Codec < H264 || c.Codec > VP9 || c.Orientation > 3 || c.RateTier > 2 {
		return nil, ErrFormat
	}
	var filter string
	switch c.Target {
	case ToMatrix:
		filter = []string{"", "transpose=clock,", "hflip,vflip,", "transpose=cclock,"}[c.Orientation] +
			"scale=640:480:force_original_aspect_ratio=decrease:force_divisible_by=2,pad=640:480:(ow-iw)/2:(oh-ih)/2:color=black,setsar=1"
	case ToWhatsApp:
		// Rotation for this direction is carried by rtcwire, not pixels.
		if c.Orientation != 0 {
			return nil, ErrFormat
		}
		filter = "scale=w=min(640\\,iw):h=min(640\\,ih):force_original_aspect_ratio=decrease:force_divisible_by=2,setsar=1"
	default:
		return nil, ErrFormat
	}
	rates := [3][3]string{{"400k", "500k", "250k"}, {"250k", "320k", "160k"}, {"150k", "200k", "100k"}}[c.RateTier]
	input := []string{"-f", "ivf"}
	if c.Codec == H264 {
		input = []string{"-f", "mpeg", "-c:v", "h264"}
	}
	args := []string{"-v", "error", "-nostdin", "-xerror", "-copyts", "-protocol_whitelist", "pipe",
		"-analyzeduration", "0", "-probesize", "32", "-threads", "1", "-max_pixels", strconv.Itoa(maxDecoderPixels),
		"-flags", "low_delay", "-err_detect", "explode"}
	args = append(args, input...)
	// A separate packet metadata pipe avoids guessing Annex-B boundaries
	// from stdout reads or waiting for the next frame to release this one.
	// The single output stream uses timestamp passthrough (-vsync 0),
	// which also works on stock Ubuntu 22.04 FFmpeg.
	args = append(args, "-i", "pipe:0", "-map", "0:v:0", "-an", "-sn", "-dn", "-map_metadata", "-1",
		"-vf", filter, "-filter_threads", "1", "-vsync", "0", "-enc_time_base", "1:90000",
		"-c:v", "libx264", "-pix_fmt", "yuv420p", "-profile:v", "baseline", "-preset", "ultrafast", "-tune", "zerolatency",
		"-threads", "2", "-b:v", rates[0], "-maxrate", rates[1], "-bufsize", rates[2],
		"-x264-params", "aud=1:repeat-headers=1:keyint=30:min-keyint=30:scenecut=0:bframes=0",
		"-f", "tee", "[f=framecrc:flush_packets=1]pipe:3|[f=h264:flush_packets=1]pipe:1")
	return args, nil
}

type Packet struct {
	Encoded  []byte
	Ticks    uint64
	Size     Geometry
	KeyFrame bool
	// AdmittedAt is carried to the final bridge lane so it can reject
	// results that became stale after they left this process.
	AdmittedAt time.Time
}

func (p Packet) Fresh(at time.Time) bool {
	return p.freshAt(at, frameBudget)
}

func (p Packet) freshAt(at time.Time, budget time.Duration) bool {
	return !p.AdmittedAt.IsZero() && !at.Before(p.AdmittedAt) && at.Sub(p.AdmittedAt) < budget
}

type frameMetadata struct {
	clock bool
	size  Geometry
}

func checksumZero(data []byte) uint32 {
	const prime = 65521
	checksum := adler32.Checksum(data)
	a := (int(checksum&0xffff) + prime - 1) % prime
	b := (int(checksum>>16) + prime - len(data)%prime) % prime
	return uint32(b<<16 | a)
}

func (m *frameMetadata) line(s string) (pts uint64, size int, checksum uint32, packet bool, err error) {
	fields := strings.Fields(s)
	if len(fields) == 0 {
		err = ErrPipeline
		return
	}
	if strings.HasPrefix(s, "#") {
		switch {
		case strings.HasPrefix(s, "#tb"):
			if m.clock || s != "#tb 0: 1/90000" {
				err = ErrPipeline
			}
			m.clock = err == nil
		case strings.HasPrefix(s, "#dimensions"):
			if len(fields) != 3 || fields[1] != "0:" || m.size != (Geometry{}) {
				err = ErrPipeline
				return
			}
			w, h, ok := strings.Cut(fields[2], "x")
			var widthErr, heightErr error
			m.size.Width, widthErr = strconv.Atoi(w)
			m.size.Height, heightErr = strconv.Atoi(h)
			if !ok || widthErr != nil || heightErr != nil || !m.size.valid() ||
				m.size.Width > 640 || m.size.Height > 640 || m.size.Width%2 != 0 || m.size.Height%2 != 0 {
				err = ErrPipeline
			}
		}
		return
	}
	columns := strings.SplitN(s, ",", 7)
	if !m.clock || !m.size.valid() || len(columns) < 6 || strings.TrimSpace(columns[0]) != "0" {
		err = ErrPipeline
		return
	}
	asNumber := func(field int, bits int) (uint64, error) {
		return strconv.ParseUint(strings.TrimSpace(columns[field]), 10, bits)
	}
	dts, dtsErr := asNumber(1, 64)
	p, ptsErr := asNumber(2, 64)
	n, nErr := asNumber(4, 32)
	sum, crcErr := strconv.ParseUint(strings.TrimSpace(columns[5]), 0, 32)
	if dtsErr != nil || ptsErr != nil || nErr != nil || crcErr != nil || dts != p || p > maxTicks || n == 0 || n > maxAccessUnit {
		err = ErrPipeline
		return
	}
	return p, int(n), uint32(sum), true, nil
}

// Process owns one FFmpeg child, one prediction chain, and a bounded number
// of frames. Correlate encoder PTS to submissions; never assign a later
// frame's age or metadata to an earlier decoder/encoder output.
type Process struct {
	cfg         Config
	budget      time.Duration
	live        func() bool
	ctx         context.Context
	cancel      context.CancelFunc
	in          *os.File
	out         chan Packet
	childDone   chan struct{}
	readingDone chan struct{}
	mu          sync.Mutex
	writeMu     sync.Mutex
	inClosed    bool
	started     bool
	inputSize   Geometry
	last        uint64
	firstOutput bool
	lastOutput  uint64
	pending     map[uint64]time.Time
	err         error
}

// Start uses only the configured executable and local pipes. Media cannot
// control arguments or cause FFmpeg to open network/file URLs.
func Start(ctx context.Context, binary string, cfg Config, live func() bool) (*Process, error) {
	return start(ctx, binary, cfg, live, frameBudget)
}

// start permits the codec correctness fixture to test timestamps and
// framing without treating machine scheduling noise as a protocol failure.
// The production entry point always passes the same tight frame budget.
func start(ctx context.Context, binary string, cfg Config, live func() bool, budget time.Duration) (*Process, error) {
	if budget <= 0 || budget > 4*time.Second {
		return nil, ErrPipeline
	}
	if ctx == nil || ctx.Err() != nil || live == nil || !live() {
		return nil, ErrScope
	}
	if !filepath.IsAbs(binary) {
		return nil, ErrPipeline
	}
	args, err := cfg.args()
	if err != nil {
		return nil, err
	}
	childCtx, cancel := context.WithCancel(ctx)
	var cleanup []*os.File
	pipe := func() (*os.File, *os.File, error) {
		r, w, e := os.Pipe()
		if e == nil {
			cleanup = append(cleanup, r, w)
		}
		return r, w, e
	}
	ok := false
	defer func() {
		if !ok {
			cancel()
			for _, f := range cleanup {
				_ = f.Close()
			}
		}
	}()
	stdin, writer, err := pipe()
	if err != nil {
		return nil, errors.Join(ErrPipeline, err)
	}
	reader, stdout, err := pipe()
	if err != nil {
		return nil, errors.Join(ErrPipeline, err)
	}
	meta, metaChild, err := pipe()
	if err != nil {
		return nil, errors.Join(ErrPipeline, err)
	}
	cmd := exec.CommandContext(childCtx, binary, args...)
	cmd.Stdin, cmd.Stdout, cmd.ExtraFiles = stdin, stdout, []*os.File{metaChild}
	// Stderr is intentionally connected to the null device by os/exec;
	// neither arbitrary codec diagnostics nor room media are logged.
	if err = cmd.Start(); err != nil {
		return nil, errors.Join(ErrPipeline, err)
	}
	ok = true
	_ = stdin.Close()
	_ = stdout.Close()
	_ = metaChild.Close()
	p := &Process{cfg: cfg, budget: budget, live: live, ctx: childCtx, cancel: cancel, in: writer,
		out: make(chan Packet, maxPending), childDone: make(chan struct{}), readingDone: make(chan struct{}), pending: make(map[uint64]time.Time)}
	go func() {
		defer close(p.childDone)
		if err := cmd.Wait(); err != nil && p.ctx.Err() == nil {
			p.fail(ErrPipeline)
		}
	}()
	go p.receive(reader, meta)
	go p.watch()
	return p, nil
}

func (p *Process) fail(err error) error {
	p.mu.Lock()
	if p.err == nil {
		p.err = err
	}
	first := p.err
	p.mu.Unlock()
	p.cancel()
	return first
}

func (p *Process) failure() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.err
}

func (p *Process) current() error {
	if e := p.failure(); e != nil {
		return e
	}
	if !p.live() || p.ctx.Err() != nil {
		return ErrScope
	}
	return nil
}

func (p *Process) watch() {
	t := time.NewTicker(20 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-p.readingDone:
			return
		case <-p.ctx.Done():
			return
		case at := <-t.C:
			if !p.live() {
				p.fail(ErrScope)
				return
			}
			p.mu.Lock()
			late := false
			for _, sent := range p.pending {
				if at.Sub(sent) >= p.budget {
					if p.err == nil {
						p.err = ErrFrameDeadline
					}
					late = true
					break
				}
			}
			p.mu.Unlock()
			if late {
				p.cancel()
				return
			}
		}
	}
}

func (p *Process) receive(raw, meta *os.File) {
	defer close(p.readingDone)
	defer close(p.out)
	defer raw.Close()
	defer meta.Close()
	scan := bufio.NewScanner(meta)
	scan.Buffer(make([]byte, 512), 4096)
	var fields frameMetadata
	for scan.Scan() {
		if p.current() != nil {
			return
		}
		pts, n, checksum, frame, err := fields.line(scan.Text())
		if err != nil {
			p.fail(err)
			return
		}
		if !frame {
			continue
		}
		p.mu.Lock()
		at, known := p.pending[pts]
		first := !p.firstOutput
		outOfOrder := !first && pts <= p.lastOutput
		p.mu.Unlock()
		if !known || outOfOrder {
			p.fail(ErrPipeline)
			return
		}
		data := make([]byte, n)
		if err = raw.SetReadDeadline(at.Add(p.budget)); err != nil {
			p.fail(ErrPipeline)
			return
		}
		if _, err = io.ReadFull(raw, data); err != nil {
			if errors.Is(err, os.ErrDeadlineExceeded) {
				p.fail(ErrFrameDeadline)
			} else {
				p.fail(ErrPipeline)
			}
			return
		}
		if checksumZero(data) != checksum {
			p.fail(ErrPipeline)
			return
		}
		info, err := annexBInfo(data)
		if err != nil || !info.picture || first && !info.key {
			p.fail(ErrPipeline)
			return
		}
		pkt := Packet{Encoded: data, Ticks: pts, Size: fields.size, KeyFrame: info.key, AdmittedAt: at}
		if p.current() != nil {
			return
		}
		p.mu.Lock()
		if p.err != nil {
			p.mu.Unlock()
			return
		}
		if !pkt.freshAt(time.Now(), p.budget) {
			p.err = ErrFrameDeadline
			p.mu.Unlock()
			p.cancel()
			return
		}
		delete(p.pending, pts)
		p.firstOutput, p.lastOutput = true, pts
		p.mu.Unlock()
		select {
		case p.out <- pkt:
		default:
			p.fail(ErrDiscontinuity)
			return
		}
	}
	p.mu.Lock()
	left := len(p.pending)
	p.mu.Unlock()
	if p.ctx.Err() == nil && (scan.Err() != nil || left != 0) {
		p.fail(ErrPipeline)
	}
}

// Push performs a bounded write. A timeout or partial write permanently
// retires the decoder; appending to such a stream would corrupt prediction.
func (p *Process) Push(frame Frame) error {
	if p == nil {
		return ErrScope
	}
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if err := p.current(); err != nil {
		return err
	}
	if p.inClosed {
		return ErrPipeline
	}
	info, err := inspect(p.cfg.Codec, frame.Data)
	if err != nil || frame.Ticks > maxTicks || (!p.started && (!info.key || !info.willDisplay)) ||
		(p.started && (frame.Ticks <= p.last || frame.Ticks-p.last > 90000 ||
			p.inputSize != (Geometry{}) && info.size != (Geometry{}) && info.size != p.inputSize)) {
		return p.fail(ErrDiscontinuity)
	}
	var header []byte
	if !p.started {
		p.started, p.inputSize = true, info.size
		if p.cfg.Codec != H264 {
			header = ivfHeader(p.cfg.Codec, info.size)
		}
	}
	p.last = frame.Ticks
	b := packet(p.cfg.Codec, frame, header)
	at := time.Now()
	p.mu.Lock()
	if len(p.pending) >= maxPending {
		p.mu.Unlock()
		return p.fail(ErrDiscontinuity)
	}
	if info.willDisplay {
		p.pending[frame.Ticks] = at
	}
	p.mu.Unlock()
	if err = p.in.SetWriteDeadline(at.Add(p.budget)); err != nil {
		return p.fail(ErrPipeline)
	}
	if err = p.current(); err != nil {
		return err
	}
	if n, err := p.in.Write(b); err != nil || n != len(b) {
		if errors.Is(err, os.ErrDeadlineExceeded) {
			return p.fail(ErrFrameDeadline)
		}
		return p.fail(ErrDiscontinuity)
	}
	return p.current()
}

// Read returns complete encoder access units. The caller must also check
// freshness and call generation at the actual media send boundary.
func (p *Process) Read(ctx context.Context) (Packet, error) {
	if p == nil || ctx == nil {
		return Packet{}, ErrScope
	}
	if err := p.current(); err != nil {
		return Packet{}, err
	}
	select {
	case <-ctx.Done():
		return Packet{}, ctx.Err()
	case <-p.ctx.Done():
		return Packet{}, p.current()
	case v, ok := <-p.out:
		if err := p.current(); err != nil {
			return Packet{}, err
		}
		if !ok {
			return Packet{}, io.EOF
		}
		if err := ctx.Err(); err != nil {
			return Packet{}, p.fail(ErrDiscontinuity)
		}
		if !v.freshAt(time.Now(), p.budget) {
			return Packet{}, p.fail(ErrFrameDeadline)
		}
		return v, nil
	}
}

// FinishInput allows an offline fixture or orderly end with a still-current
// scope to observe buffered output. Revocation must call Close instead.
func (p *Process) FinishInput() error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if p.inClosed {
		return nil
	}
	p.inClosed = true
	return p.in.Close()
}

func (p *Process) Close() {
	if p == nil {
		return
	}
	p.cancel()
	_ = p.FinishInput()
	<-p.childDone
	<-p.readingDone
}

func (t Target) String() string {
	switch t {
	case ToMatrix:
		return "Matrix video"
	case ToWhatsApp:
		return "WhatsApp video"
	default:
		return fmt.Sprintf("video target %d", t)
	}
}
