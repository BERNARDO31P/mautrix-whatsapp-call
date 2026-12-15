//go:build linux

package video

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

func ffmpegForTest(t *testing.T) string {
	t.Helper()
	bin, err := exec.LookPath("ffmpeg")
	if err != nil {
		if os.Getenv("MATRIXRTC_REQUIRE_FFMPEG") == "1" {
			t.Fatal(err)
		}
		t.Skip("FFmpeg is required for the native codec fixture")
	}
	return bin
}

func sourceFrames(t *testing.T, bin string, codec Codec) [][]byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	command := []string{"-hide_banner", "-loglevel", "error", "-nostdin", "-f", "lavfi", "-i", "testsrc2=size=176x120:rate=30", "-frames:v", "5", "-pix_fmt", "yuv420p", "-threads", "1"}
	var frames [][]byte
	if codec == H264 {
		tmp := t.TempDir()
		file := filepath.Join(tmp, "frames")
		meta := filepath.Join(tmp, "meta")
		cmd := exec.CommandContext(ctx, bin, append(command, "-map", "0:v", "-c:v", "libx264", "-profile:v", "baseline", "-tune", "zerolatency",
			"-preset", "ultrafast", "-x264-params", "aud=1:bframes=0:repeat-headers=1", "-enc_time_base", "1:90000", "-f", "tee", "[f=framecrc]"+meta+"|[f=h264]"+file)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("generate H.264 fixture: %v: %s", err, out)
		}
		body, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		ms, err := os.Open(meta)
		if err != nil {
			t.Fatal(err)
		}
		defer ms.Close()
		s := bufio.NewScanner(ms)
		var parser frameMetadata
		for s.Scan() {
			_, size, sum, frame, err := parser.line(s.Text())
			if err != nil {
				t.Fatalf("source metadata %q: %v", s.Text(), err)
			}
			if !frame {
				continue
			}
			if size > len(body) || checksumZero(body[:size]) != sum {
				t.Fatal("source fixture packet checksum mismatch")
			}
			frames = append(frames, body[:size])
			body = body[size:]
		}
		if len(body) != 0 || s.Err() != nil {
			t.Fatal("source fixture had trailing/unreadable bytes")
		}
	} else {
		encoder := "libvpx"
		if codec == VP9 {
			encoder = "libvpx-vp9"
		}
		cmd := exec.CommandContext(ctx, bin, append(command, "-c:v", encoder, "-deadline", "realtime", "-lag-in-frames", "0", "-f", "ivf", "pipe:1")...)
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("generate VPx fixture: %v", err)
		}
		if len(out) < 32 || string(out[:4]) != "DKIF" {
			t.Fatal("missing fixture IVF header")
		}
		out = out[32:]
		for len(out) > 0 {
			if len(out) < 12 {
				t.Fatal("short fixture")
			}
			n := int(binary.LittleEndian.Uint32(out))
			if n <= 0 || len(out) < 12+n {
				t.Fatal("invalid fixture frame size")
			}
			frames = append(frames, out[12:12+n])
			out = out[12+n:]
		}
	}
	if len(frames) != 5 || !CanStart(codec, frames[0]) || CanStart(codec, frames[1]) {
		t.Fatal("fixture does not contain the required GOP")
	}
	return frames
}

func decodeCount(t *testing.T, bin string, packets []Packet, dims Geometry) {
	t.Helper()
	var stream bytes.Buffer
	for _, p := range packets {
		stream.Write(packet(H264, Frame{p.Encoded, p.Ticks}, nil))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "-v", "error", "-xerror", "-copyts", "-f", "mpeg", "-c:v", "h264", "-i", "pipe:0", "-vsync", "0", "-f", "rawvideo", "-pix_fmt", "yuv420p", "-threads", "1", "pipe:1")
	cmd.Stdin = &stream
	raw, err := cmd.Output()
	if err != nil {
		t.Fatalf("decode normalized output: %v", err)
	}
	if len(raw) != len(packets)*dims.Width*dims.Height*3/2 {
		t.Fatalf("decoded byte count %d for %d packets", len(raw), len(packets))
	}
}

func TestFFmpegTranscodesH264AndVPxWithExactPTSAndDecodableGOP(t *testing.T) {
	bin := ffmpegForTest(t)
	for _, tc := range []struct {
		codec Codec
		name  string
		cfg   Config
		want  Geometry
	}{
		{H264, "WA_to_Matrix", Config{Codec: H264, Target: ToMatrix, Orientation: 1}, Geometry{640, 480}},
		{H264, "H264_to_WA", Config{Codec: H264, Target: ToWhatsApp}, Geometry{176, 120}},
		{VP8, "VP8_to_WA", Config{Codec: VP8, Target: ToWhatsApp}, Geometry{176, 120}},
		{VP9, "VP9_to_WA", Config{Codec: VP9, Target: ToWhatsApp}, Geometry{176, 120}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const first = 9000
			pts := []uint64{first, first + 3000, first + 5901, first + 9502, first + 12250}
			frames := sourceFrames(t, bin, tc.codec)
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			p, err := start(ctx, bin, tc.cfg, func() bool { return true }, 1500*time.Millisecond)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			for i, f := range frames {
				if e := p.Push(Frame{f, pts[i]}); e != nil {
					t.Fatalf("push %d: %v", i, e)
				}
			}
			if err = p.FinishInput(); err != nil {
				t.Fatal(err)
			}
			out := make([]Packet, 0, len(frames))
			for {
				s, e := p.Read(ctx)
				if errors.Is(e, io.EOF) {
					break
				}
				if e != nil {
					t.Fatalf("read after %d decoded frames: %v", len(out), e)
				}
				if len(out) >= len(frames) || s.Ticks != pts[len(out)] || s.Size != tc.want || s.KeyFrame != (len(out) == 0) {
					t.Fatalf("output %d: time=%d size=%+v key=%v", len(out), s.Ticks, s.Size, s.KeyFrame)
				}
				out = append(out, s)
			}
			if len(out) != len(frames) {
				t.Fatalf("only received %d/%d frames", len(out), len(frames))
			}
			decodeCount(t, bin, out, tc.want)
		})
	}
}

func TestFFmpegCodecScopeRejectsRetiredAndCannotRestartMidGOP(t *testing.T) {
	bin := ffmpegForTest(t)
	frames := sourceFrames(t, bin, H264)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var active atomic.Bool
	active.Store(true)
	p, err := Start(ctx, bin, Config{Codec: H264, Target: ToWhatsApp}, active.Load)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if err = p.Push(Frame{frames[1], 0}); !errors.Is(err, ErrDiscontinuity) {
		t.Fatalf("non-keyframe started fresh encoder: %v", err)
	}
	if err = p.Push(Frame{frames[0], 0}); !errors.Is(err, ErrDiscontinuity) {
		t.Fatalf("retired codec reused: %v", err)
	}
	q, err := Start(ctx, bin, Config{Codec: H264, Target: ToWhatsApp}, active.Load)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if err = q.Push(Frame{frames[0], 0}); err != nil {
		t.Fatal(err)
	}
	active.Store(false)
	if _, err = q.Read(ctx); !errors.Is(err, ErrScope) {
		t.Fatalf("retired media scope read: %v", err)
	}
	if err = q.Push(Frame{frames[1], 3000}); !errors.Is(err, ErrScope) {
		t.Fatalf("retired media scope write: %v", err)
	}
}

func TestFramingAndClockRejectMalformedInputs(t *testing.T) {
	if CanStart(H264, []byte{0, 0, 0, 1, 0x65, 0x42}) || CanStart(VP8, []byte{0x10, 0, 0, 0x9d, 1, 0x2a, 0, 0, 5, 0}) {
		t.Fatal("unprepared video inputs were accepted")
	}
	var c Clock
	if tick, _, err := c.Advance(0xfffffff0); tick != 0 || err != nil {
		t.Fatal(err)
	}
	if tick, _, err := c.Advance(0x20); tick != 48 || err != nil {
		t.Fatal("RTP clock wrap was not contiguous")
	}
	if _, _, err := c.Advance(0x1e); !errors.Is(err, ErrFormat) {
		t.Fatal("acceptance of out-of-order timestamp")
	}
	if _, _, err := c.Advance(0x20); !errors.Is(err, ErrFormat) {
		t.Fatal("acceptance of duplicate timestamp")
	}
	var m frameMetadata
	if _, _, _, _, err := m.line("#tb 0: 1/30"); !errors.Is(err, ErrPipeline) {
		t.Fatal("accepted unexpected clock domain")
	}
}

func TestFFmpegTranscoderReleasesFirstFrameBeforeInputCloses(t *testing.T) {
	bin := ffmpegForTest(t)
	for codec := H264; codec <= VP9; codec++ {
		t.Run(strconv.Itoa(int(codec)), func(t *testing.T) {
			frames := sourceFrames(t, bin, codec)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			p, err := Start(ctx, bin, Config{Codec: codec, Target: ToWhatsApp}, func() bool { return true })
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			errCh := make(chan error, 1)
			go func() {
				for i, f := range frames {
					if e := p.Push(Frame{f, uint64(i * 3000)}); e != nil {
						errCh <- e
						return
					}
					select {
					case <-ctx.Done():
						return
					case <-time.After(15 * time.Millisecond):
					}
				}
			}()
			first, err := p.Read(ctx)
			if err != nil || first.Ticks != 0 || !first.KeyFrame {
				t.Fatalf("first live codec output missing before EOF: key=%v, ts=%d, err=%v", first.KeyFrame, first.Ticks, err)
			}
			select {
			case e := <-errCh:
				t.Fatal(e)
			default:
			}
		})
	}
}

func TestProductionFrameDeadlineStillRetiresTheCodec(t *testing.T) {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	p := &Process{budget: frameBudget, ctx: ctx, cancel: stop, live: func() bool { return true },
		pending: map[uint64]time.Time{0: time.Now().Add(-frameBudget)}}
	go p.watch()
	select {
	case <-ctx.Done():
		if !errors.Is(p.failure(), ErrFrameDeadline) || !errors.Is(p.failure(), ErrDiscontinuity) {
			t.Fatalf("unexpected frame deadline failure: %v", p.failure())
		}
	case <-time.After(time.Second):
		t.Fatal("stale codec was not retired")
	}
	stale := Packet{AdmittedAt: time.Now().Add(-frameBudget)}
	if stale.Fresh(time.Now()) {
		t.Fatal("production send boundary accepted a stale packet")
	}
}
