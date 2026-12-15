package video

import "bytes"

const maxParameterSet = 4096

// H264ParameterSets belongs only to one independently scoped WhatsApp
// source (including SSRC, negotiated role revision and call epoch).
// Its caller must never carry it across source or security replacement.
type H264ParameterSets struct {
	sps, pps []byte
}

type H264Picture struct {
	Data                          []byte
	Picture, Independent, Changed bool
}

func (h *H264ParameterSets) Reset() {
	clear(h.sps)
	clear(h.pps)
	h.sps, h.pps = nil, nil
}

func startCode(b []byte, i int) (int, int) {
	for i+3 <= len(b) {
		if b[i] == 0 && b[i+1] == 0 {
			if b[i+2] == 1 {
				return i, 3
			}
			if b[i+2] == 0 && i+4 <= len(b) && b[i+3] == 1 {
				return i, 4
			}
		}
		i++
	}
	return len(b), 0
}

// Prepare records only SPS/PPS before the first picture slice and can
// reconstruct a decodable IDR from parameter sets delivered separately.
// A parameter change must not silently feed a previously active decoder.
func (h *H264ParameterSets) Prepare(raw []byte) (H264Picture, error) {
	var out H264Picture
	if h == nil || len(raw) < 4 || len(raw) > maxAccessUnit {
		return out, ErrFormat
	}
	from, n := startCode(raw, 0)
	if from != 0 || n == 0 {
		return out, ErrFormat
	}
	var sps, pps, vcl []byte
	audEnd := 0
	for n != 0 {
		next, m := startCode(raw, from+n)
		if next <= from+n {
			return out, ErrFormat
		}
		nal := raw[from+n : next]
		if nal[0]&0x80 != 0 {
			return out, ErrFormat
		}
		switch nal[0] & 0x1f {
		case 1, 2, 3, 4, 5:
			out.Picture = true
			vcl = nal
		case 7:
			sps = nal
		case 8:
			pps = nal
		case 9:
			if from == 0 {
				audEnd = next
			}
		}
		if out.Picture {
			break
		}
		from, n = next, m
	}
	if len(sps) > maxParameterSet || len(pps) > maxParameterSet {
		h.Reset()
		return out, ErrFormat
	}
	if len(sps) > 0 {
		out.Changed = len(h.sps) > 0 && !bytes.Equal(sps, h.sps)
		h.sps = append(h.sps[:0], sps...)
	}
	if len(pps) > 0 {
		out.Changed = out.Changed || len(h.pps) > 0 && !bytes.Equal(pps, h.pps)
		h.pps = append(h.pps[:0], pps...)
	}
	if !out.Picture {
		return out, nil
	}
	out.Data = raw
	if vcl[0]&0x1f != 5 || len(h.sps) == 0 || len(h.pps) == 0 {
		return out, nil
	}
	if len(sps) > 0 && len(pps) > 0 {
		out.Independent = true
		return out, nil
	}
	if len(raw)+len(h.sps)+len(h.pps)+8 > maxAccessUnit {
		return H264Picture{}, ErrFormat
	}
	// Keep AUD at the front and do not insert duplicate inline parameter
	// sets ahead of the first slice. All remaining NALs stay in order.
	combined := make([]byte, 0, len(raw)+len(h.sps)+len(h.pps)+8)
	combined = append(combined, raw[:audEnd]...)
	for _, param := range [][]byte{h.sps, h.pps} {
		combined = append(combined, 0, 0, 0, 1)
		combined = append(combined, param...)
	}
	from, n = startCode(raw, audEnd)
	for n != 0 {
		next, m := startCode(raw, from+n)
		if next <= from+n {
			return H264Picture{}, ErrFormat
		}
		kind := raw[from+n] & 0x1f
		if kind >= 1 && kind <= 5 {
			combined = append(combined, raw[from:]...)
			break
		}
		if kind != 7 && kind != 8 {
			combined = append(combined, raw[from:next]...)
		}
		from, n = next, m
	}
	if !CanStart(H264, combined) {
		return H264Picture{}, ErrFormat
	}
	out.Data, out.Independent = combined, true
	return out, nil
}
