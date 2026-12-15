package video

import (
	"bytes"
	"errors"
	"testing"
)

func nalForTest(typ, val byte) []byte   { return []byte{0, 0, 0, 1, typ, val, 0x7b} }
func combineNALs(nals ...[]byte) []byte { return bytes.Join(nals, nil) }

func TestH264ParameterSetsStayWithinTheCurrentDecoderScope(t *testing.T) {
	var h H264ParameterSets
	s, p, ind, aud := nalForTest(0x67, 0x11), nalForTest(0x68, 0x22), nalForTest(0x65, 0x33), nalForTest(9, 0x44)
	initial, e := h.Prepare(combineNALs(s, p))
	if e != nil || initial.Picture || initial.Independent {
		t.Fatal("parameter sets were mistaken for a picture")
	}
	key, e := h.Prepare(combineNALs(aud, ind))
	if e != nil || !key.Independent || !key.Picture || !bytes.Equal(key.Data, combineNALs(aud, s, p, ind)) || !CanStart(H264, key.Data) {
		t.Fatal("out-of-band parameter sets were not prefixed after the original AUD")
	}
	f, e := h.Prepare(combineNALs(aud, s, ind))
	if e != nil || !bytes.Equal(f.Data, key.Data) {
		t.Fatal("missing one set caused an inline duplicate or reordering")
	}
	d, e := h.Prepare(combineNALs(nalForTest(0x67, 0xa2), p, ind))
	if e != nil || !d.Changed || !d.Independent {
		t.Fatal("new encoder parameters did not flag stale decoder state")
	}
	h.Reset()
	f, e = h.Prepare(ind)
	if e != nil || f.Independent {
		t.Fatal("new source inherited previous H.264 parameter sets")
	}
	if _, e = h.Prepare(append(nalForTest(0x67, 0x12), bytes.Repeat([]byte{0x30}, maxParameterSet)...)); !errors.Is(e, ErrFormat) {
		t.Fatal("malformed parameter set exceeded the bounded cache")
	}
}
