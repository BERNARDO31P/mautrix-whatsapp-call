//go:build livekit_pinned

package sfuroom

import (
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pion/interceptor"
	"github.com/pion/interceptor/pkg/nack"
	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

type trackContextFixture struct {
	webrtc.TrackLocalContext
	name   string
	ssrc   webrtc.SSRC
	writer webrtc.TrackLocalWriter
	codec  webrtc.RTPCodecCapability
}

func (t trackContextFixture) ID() string                                             { return t.name }
func (t trackContextFixture) SSRC() webrtc.SSRC                                      { return t.ssrc }
func (t trackContextFixture) SSRCRetransmission() webrtc.SSRC                        { return 0 }
func (t trackContextFixture) SSRCForwardErrorCorrection() webrtc.SSRC                { return 0 }
func (t trackContextFixture) WriteStream() webrtc.TrackLocalWriter                   { return t.writer }
func (t trackContextFixture) HeaderExtensions() []webrtc.RTPHeaderExtensionParameter { return nil }
func (t trackContextFixture) RTCPReader() interceptor.RTCPReader {
	return interceptor.RTCPReaderFunc(func([]byte, interceptor.Attributes) (int, interceptor.Attributes, error) { return 0, nil, io.EOF })
}
func (t trackContextFixture) CodecParameters() []webrtc.RTPCodecParameters {
	codec := t.codec
	if codec.MimeType == "" {
		codec = webrtc.RTPCodecCapability{MimeType: "audio/opus", ClockRate: 48000, Channels: 2}
	}
	return []webrtc.RTPCodecParameters{{RTPCodecCapability: codec, PayloadType: 111}}
}

func TestPionResponderRetransmissionAlsoPassesRevocationFence(t *testing.T) {
	g := &egressGate{}
	var live atomic.Bool
	live.Store(true)
	denied := make(chan struct{}, 8)
	p := g.permit(func() bool {
		if live.Load() {
			return true
		}
		select {
		case denied <- struct{}{}:
		default:
		}
		return false
	})
	if err := p.bind(trackContextFixture{name: "bound", ssrc: 24}); err != nil {
		t.Fatal(err)
	}
	guard, err := g.NewInterceptor("fixture")
	if err != nil {
		t.Fatal(err)
	}
	responder, err := nack.NewResponderInterceptor(nack.ResponderSize(16))
	if err != nil {
		t.Fatal(err)
	}
	actualNACK, err := responder.NewInterceptor("fixture")
	if err != nil {
		t.Fatal(err)
	}
	// Matches the pinned SDK's ordering: explicitly supplied guards first,
	// then the stock responder, which keeps the writer it has been handed.
	chain := interceptor.NewChain([]interceptor.Interceptor{guard, actualNACK})
	defer chain.Close()
	info := &interceptor.StreamInfo{ID: "bound", SSRC: 24, PayloadType: 111, MimeType: "audio/opus", ClockRate: 48000,
		RTCPFeedback: []interceptor.RTCPFeedback{{Type: "nack"}}}
	delivered := make(chan uint16, 16)
	sender := chain.BindLocalStream(info, interceptor.RTPWriterFunc(func(h *rtp.Header, p []byte, _ interceptor.Attributes) (int, error) {
		delivered <- h.SequenceNumber
		return len(p), nil
	}))
	for _, seq := range []uint16{1, 2} {
		if _, err = sender.Write(&rtp.Header{Version: 2, SSRC: 24, PayloadType: 111, SequenceNumber: seq}, []byte{77, 88}, nil); err != nil {
			t.Fatal(err)
		}
		select {
		case want := <-delivered:
			if seq != want {
				t.Fatal("sender order changed")
			}
		case <-time.After(time.Second):
			t.Fatal("no initial RTP")
		}
	}
	requestRetransmission := func(seq uint16) {
		t.Helper()
		feedback, err := (&rtcp.TransportLayerNack{SenderSSRC: 44, MediaSSRC: 24, Nacks: []rtcp.NackPair{{PacketID: seq}}}).Marshal()
		if err != nil {
			t.Fatal(err)
		}
		reader := chain.BindRTCPReader(interceptor.RTCPReaderFunc(func(buf []byte, a interceptor.Attributes) (int, interceptor.Attributes, error) {
			return copy(buf, feedback), a, nil
		}))
		if _, _, err = reader.Read(make([]byte, 1500), nil); err != nil {
			t.Fatal(err)
		}
	}
	requestRetransmission(1)
	select {
	case seq := <-delivered:
		if seq != 1 {
			t.Fatal("failed to retransmit active packet")
		}
	case <-time.After(time.Second):
		t.Fatal("no real responder output")
	}
	live.Store(false)
	requestRetransmission(2)
	select {
	case <-denied:
	case <-delivered:
		t.Fatal("cached packet reached wire after revocation")
	case <-time.After(time.Second):
		t.Fatal("cached retransmission never visited the boundary")
	}
	select {
	case <-delivered:
		t.Fatal("revoked retransmission reached writer")
	default:
	}
	if _, err = sender.Write(&rtp.Header{Version: 2, SSRC: 24, PayloadType: 111, SequenceNumber: 3}, []byte{77, 88}, nil); !errors.Is(err, ErrEgressRevoked) {
		t.Fatalf("ordinary write not denied: %v", err)
	}
}

func TestReboundStreamCannotReopenCapturedPermit(t *testing.T) {
	g := &egressGate{}
	ctx := trackContextFixture{name: "pion-id", ssrc: 77}
	first := g.permit(func() bool { return true })
	if err := first.bind(ctx); err != nil {
		t.Fatal(err)
	}
	i, _ := g.NewInterceptor("fixture")
	info := &interceptor.StreamInfo{ID: ctx.name, SSRC: uint32(ctx.ssrc)}
	var writes int
	sink := interceptor.RTPWriterFunc(func(*rtp.Header, []byte, interceptor.Attributes) (int, error) { writes++; return 1, nil })
	old := i.BindLocalStream(info, sink)
	first.retire()
	newer := g.permit(func() bool { return true })
	if err := newer.bind(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := old.Write(&rtp.Header{SSRC: 77}, []byte{1}, nil); !errors.Is(err, ErrEgressRevoked) || writes != 0 {
		t.Fatal("old binding found a replacement permit at write time")
	}
	allowed := i.BindLocalStream(info, sink)
	if _, err := allowed.Write(&rtp.Header{SSRC: 77}, []byte{1}, nil); err != nil || writes != 1 {
		t.Fatal("replacement binding was not admitted")
	}
	g.close()
	if _, err := allowed.Write(&rtp.Header{SSRC: 77}, []byte{1}, nil); !errors.Is(err, ErrEgressRevoked) || writes != 1 {
		t.Fatal("closing the room did not retire the actual writer")
	}
}
