//go:build livekit_pinned

package sfuroom

import (
	"bytes"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
)

func TestAssemblerRecoversBoundedOutOfOrderEncryptedVideoCiphertext(t *testing.T) {
	for _, codec := range []mediakey.Codec{mediakey.H264, mediakey.VP8, mediakey.VP9} {
		t.Run(string(codec), func(t *testing.T) {
			frame := bytes.Repeat([]byte{0x37}, 300)
			var payloader rtp.Payloader
			switch codec {
			case mediakey.H264:
				payloader = &codecs.H264Payloader{}
				frame = append([]byte{0, 0, 0, 1, 0x65}, frame...)
			case mediakey.VP8:
				payloader = &codecs.VP8Payloader{}
			case mediakey.VP9:
				payloader = &codecs.VP9Payloader{FlexibleMode: true}
			}
			packetizer := rtp.NewPacketizer(85, 96, 44, payloader, rtp.NewFixedSequencer(65533), 90000)
			packets := packetizer.Packetize(frame, 3000)
			if len(packets) < 4 {
				t.Fatal("fixture must split at RTP sequence wrap")
			}
			a, err := newFrameAssembler(codec, 44)
			if err != nil {
				t.Fatal(err)
			}
			indices := []int{0, len(packets) - 1}
			for i := 1; i < len(packets)-1; i++ {
				indices = append(indices, i)
			}
			for i, idx := range indices {
				got, err := a.Push(packets[idx])
				if err != nil {
					t.Fatal(err)
				}
				if i+1 != len(indices) && got != nil {
					t.Fatal("emitted frame before missing packets arrived")
				}
				if i+1 == len(indices) && (got == nil || !bytes.Equal(got.payload, frame)) {
					t.Fatal("assembled ciphertext was incorrect")
				}
			}
			if got, err := a.Push(packets[0]); got != nil || err != nil {
				t.Fatal("duplicated old packets reopened a delivered frame")
			}
		})
	}
}

func TestVideoAssemblerDoesNotMergeMissingFragmentsIntoNextFrame(t *testing.T) {
	packetizer := rtp.NewPacketizer(100, 96, 44, &codecs.H264Payloader{}, rtp.NewFixedSequencer(50), 90000)
	frame := append([]byte{0, 0, 0, 1, 0x65}, bytes.Repeat([]byte{0x37}, 220)...)
	first, second := packetizer.Packetize(frame, 3000), packetizer.Packetize(frame, 3000)
	a, _ := newFrameAssembler(mediakey.H264, 44)
	for _, p := range []*rtp.Packet{first[0], first[len(first)-1]} {
		if out, err := a.Push(p); out != nil || err != nil {
			t.Fatal("lost packet emitted incomplete frame")
		}
	}
	for i, p := range second {
		out, err := a.Push(p)
		if err != nil {
			t.Fatal(err)
		}
		if i == len(second)-1 && (out == nil || !out.discontinuity || !bytes.Equal(out.payload, frame)) {
			t.Fatal("recovery did not isolate the next frame")
		}
	}
	if out, err := a.Push(first[1]); out != nil || err != nil {
		t.Fatal("late fragment resurrected an obsolete timestamp")
	}
}

func TestOpusAssemblyDoesNotRequireTalkspurtMarker(t *testing.T) {
	a, _ := newFrameAssembler(mediakey.Opus, 11)
	p := &rtp.Packet{Header: rtp.Header{Version: 2, SSRC: 11, SequenceNumber: 65535, Timestamp: 15}, Payload: []byte{0x78, 0x44}}
	for _, seq := range []uint16{65535, 0} {
		p.SequenceNumber = seq
		if f, err := a.Push(p); f == nil || err != nil || !bytes.Equal(f.payload, p.Payload) {
			t.Fatal("normal Opus RTP was dropped")
		}
	}
	if f, err := a.Push(p); f != nil || err != nil {
		t.Fatal("duplicate Opus forwarded twice")
	}
	p.SSRC = 10
	if _, err := a.Push(p); err == nil {
		t.Fatal("wrong source accepted")
	}
}

func TestVideoAssemblerPreservesOnlyNegotiatedMarkerOrientationAndReportsMissingWholeFrame(t *testing.T) {
	p := rtp.NewPacketizer(95, 96, 44, &codecs.H264Payloader{}, rtp.NewFixedSequencer(9), 90000)
	in := append([]byte{0, 0, 0, 1, 0x65}, bytes.Repeat([]byte{0x33}, 140)...)
	a, _ := newFrameAssembler(mediakey.H264, 44)
	a.orientationID = 7
	first := p.Packetize(in, 3000)
	if err := first[0].SetExtension(7, []byte{1}); err != nil {
		t.Fatal(err)
	}
	if err := first[len(first)-1].SetExtension(7, []byte{0x0b}); err != nil {
		t.Fatal(err)
	}
	if err := first[len(first)-1].SetExtension(9, []byte{0}); err != nil {
		t.Fatal(err)
	}
	var frame *encryptedFrame
	for _, part := range first {
		v, e := a.Push(part)
		if e != nil {
			t.Fatal(e)
		}
		if v != nil {
			frame = v
		}
	}
	if frame == nil || frame.discontinuity || !frame.hasOrientation || frame.orientation != 3 {
		t.Fatal("marker orientation or continuous first frame lost")
	}
	_ = p.Packetize(in, 3000) // the complete next picture was lost
	third := p.Packetize(in, 3000)
	if err := third[len(third)-1].SetExtension(9, []byte{2}); err != nil {
		t.Fatal(err)
	}
	frame = nil
	for _, part := range third {
		v, e := a.Push(part)
		if e != nil {
			t.Fatal(e)
		}
		if v != nil {
			frame = v
		}
	}
	if frame == nil || !frame.discontinuity || frame.hasOrientation {
		t.Fatal("whole-frame loss or orientation negotiation was ignored")
	}
}
