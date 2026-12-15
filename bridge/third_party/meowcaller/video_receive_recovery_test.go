package meowcaller

import (
	"bytes"
	"testing"
)

func TestNewVideoReceiveStateRequiresInitialIDR(t *testing.T) {
	s := newVideoReceiveState()
	if s.orientation != -1 || !s.assembler.NeedsKeyframe() {
		t.Fatal("new receiver lacks initial decoder gate")
	}
	if _, complete, _ := s.assembler.Push(1, 100, true, []byte{0x41, 1}); complete {
		t.Fatal("dependent frame reached decoder without an IDR")
	}
	if _, complete, _ := s.assembler.Push(2, 200, true, []byte{0x65, 1}); !complete {
		t.Fatal("initial IDR not accepted")
	}
	s.noteVideoDelivery(true)
	if unit, complete, _ := s.assembler.Push(3, 300, true, []byte{0x41, 1}); !complete || !bytes.Equal(unit, []byte{0, 0, 0, 1, 0x41, 1}) {
		t.Fatalf("dependent frame not restored after successful IDR: %x", unit)
	}
}

func TestVideoReceiveStateRecoversAfterUndeliveredFrame(t *testing.T) {
	s := newVideoReceiveState()
	if _, complete, _ := s.assembler.Push(1, 100, true, []byte{0x65, 1}); !complete {
		t.Fatal("initial IDR not accepted")
	}
	s.noteVideoDelivery(false)
	if _, complete, _ := s.assembler.Push(2, 200, true, []byte{0x41, 1}); complete {
		t.Fatal("dependent frame delivered after discarded IDR")
	}
	if _, complete, _ := s.assembler.Push(3, 300, true, []byte{0x65, 2}); !complete {
		t.Fatal("replacement IDR not accepted")
	}
	s.noteVideoDelivery(true)
	if unit, complete, _ := s.assembler.Push(4, 400, true, []byte{0x41, 2}); !complete || !bytes.Equal(unit, []byte{0, 0, 0, 1, 0x41, 2}) {
		t.Fatalf("dependent frame not restored: %x", unit)
	}
	s.noteVideoDelivery(false)
	if _, complete, _ := s.assembler.Push(5, 500, true, []byte{0x41, 3}); complete {
		t.Fatal("dependent frame accepted after reference-frame loss")
	}
}
