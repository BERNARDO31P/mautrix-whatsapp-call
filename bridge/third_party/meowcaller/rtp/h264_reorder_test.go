package rtp

import (
	"bytes"
	"testing"
	"time"
)

// The production reorder stage carries the original RTP metadata to the
// assembler. Exercise both stages together rather than a second wrapper.
func TestVideoReorderLossRequiresCompleteRecoveryIDR(t *testing.T) {
	var r VideoReorder
	var a H264AccessUnitAssembler
	now := time.Unix(1000, 0)
	push := func(seq uint16, ts uint32, marker bool, payload []byte, at time.Time) (frames [][]byte, recover bool) {
		for _, packet := range r.Push(VideoPacket{Sequence: seq, Timestamp: ts, Marker: marker, Payload: payload}, at) {
			frame, complete, needed := a.Push(packet.Sequence, packet.Timestamp, packet.Marker, packet.Payload)
			if complete {
				frames = append(frames, frame)
			}
			recover = recover || needed
		}
		return
	}
	if frames, _ := push(99, 1, true, []byte{0x65, 1}, now); len(frames) != 1 {
		t.Fatal("initial IDR missing")
	}
	packets := PackageH264NALU(append([]byte{0x65}, bytes.Repeat([]byte{0x42}, 1700)...))
	push(100, 2, false, packets[0], now)
	if frames, _ := push(102, 2, true, packets[2], now); len(frames) != 0 {
		t.Fatal("gap released prematurely")
	}
	if frames, recover := push(103, 3, true, []byte{0x41, 3}, now.Add(videoReorderDelay)); len(frames) != 0 || !recover || !a.NeedsKeyframe() {
		t.Fatal("loss must close decoder gate")
	}
	if frames, _ := push(101, 2, false, packets[1], now.Add(videoReorderDelay)); len(frames) != 0 {
		t.Fatal("late fragment replayed")
	}
	if frames, _ := push(104, 4, true, []byte{0x65, 4}, now.Add(videoReorderDelay)); len(frames) != 1 || a.NeedsKeyframe() {
		t.Fatal("complete IDR must restore decoder")
	}
}

func TestVideoReorderNewReceiverEpochAcceptsRestart(t *testing.T) {
	var old VideoReorder
	var oldAssembler H264AccessUnitAssembler
	now := time.Unix(1000, 0)
	for _, p := range old.Push(VideoPacket{Sequence: 5000, Timestamp: 100, Marker: true, Payload: []byte{0x65, 1}}, now) {
		oldAssembler.Push(p.Sequence, p.Timestamp, p.Marker, p.Payload)
	}
	// A sequence jump alone must not reopen a retired receiver's decoder.
	if got := old.Push(VideoPacket{Sequence: 10, Timestamp: 1, Marker: true, Payload: []byte{0x65, 2}}, now); len(got) != 0 {
		t.Fatal("old receiver accepted a backward sequence jump")
	}
	var fresh VideoReorder
	var freshAssembler H264AccessUnitAssembler
	freshAssembler.RequireKeyframe()
	for _, p := range fresh.Push(VideoPacket{Sequence: 10, Timestamp: 1, Marker: true, Payload: []byte{0x65, 2}}, now) {
		frame, complete, _ := freshAssembler.Push(p.Sequence, p.Timestamp, p.Marker, p.Payload)
		if !complete || !AUHasIDR(frame) {
			t.Fatal("fresh receiver did not recover")
		}
		return
	}
	t.Fatal("fresh receiver rejected first packet")
}
