package meowcaller

import "testing"

func TestVideoFrameOrientation(t *testing.T) {
	for _, tc := range []struct{ input, want int }{
		{-1, 0}, {0, 0}, {1, 1}, {2, 2}, {3, 3}, {4, 0},
	} {
		if got := videoFrameOrientation(tc.input); got != tc.want {
			t.Errorf("orientation %d: got %d, want %d", tc.input, got, tc.want)
		}
	}
}

type orientationProbeSink struct {
	orientations []int
}

func (sink *orientationProbeSink) WriteVideo([]byte) error { return nil }
func (sink *orientationProbeSink) Close() error            { return nil }
func (sink *orientationProbeSink) SetOrientation(value int) {
	sink.orientations = append(sink.orientations, value)
}

func TestRelayReplacementDoesNotReuseTheOldPictureOrientation(t *testing.T) {
	old := newVideoReceiveState()
	old.orientation = 3
	old.directCameraRevision = 4
	sink := &orientationProbeSink{}
	old.publishOrientation(sink)
	old.feedback = &videoFeedbackTicket{}
	next := old.nextRelayGeneration()
	if next.feedback != nil || !next.assembler.NeedsKeyframe() || next.directCameraRevision != old.directCameraRevision {
		t.Fatal("relay replacement retained retired feedback or lost its current camera scope")
	}
	next.publishOrientation(sink)
	next.orientation = 2
	next.publishOrientation(sink)
	if len(sink.orientations) != 3 || sink.orientations[0] != 3 ||
		sink.orientations[1] != 0 || sink.orientations[2] != 2 {
		t.Fatalf("orientation annotations crossed relay generations: %v", sink.orientations)
	}
}
