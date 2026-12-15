package connector

import (
	"bytes"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/purpshell/meowcaller/rtp"
	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge"
)

type videoSource struct {
	participant string
	ssrc        uint32
}
type videoParameters struct {
	sps, pps     []byte
	roleRevision uint64
	screenShare  bool
}
type groupVideoSourceSelector struct {
	source               videoSource
	started, lastFrame   time.Time
	generation, clock    uint64
	lastRTP, observedRTP uint32
	params               map[videoSource]videoParameters
	waiting              bool
	groupRevision        uint64
	directRevision       uint64
	sourceRoleRevision   uint64
}

// Called by the authenticated RTP receive loop, once per complete access unit.
func (s *groupVideoSourceSelector) forward(f meowcaller.ParticipantVideoFrame, now time.Time, b *voipbridge.MediaBus) {
	if f.ParticipantID == "" || len(f.AccessUnit) == 0 {
		return
	}
	var revision, directRevision uint64
	var directCurrent func() bool
	if !f.Epoch.Valid {
		var open bool
		directRevision, open = b.DirectVideoScope()
		directCurrent = f.CameraScopeGuard()
		if !open || (directCurrent != nil && !directCurrent()) {
			return
		}
		if directRevision != s.directRevision {
			// A camera restart must not reuse the previous encoder's
			// parameter sets or stale RTP timestamps.
			s.directRevision = directRevision
			s.source, s.lastFrame = videoSource{}, time.Time{}
			s.params = nil
			s.waiting = true
		}
	}
	if f.Epoch.Valid {
		revision = b.GroupVideoRevision(f.Epoch.RosterTransaction, f.Epoch.KeyTransaction)
		if revision == 0 {
			return
		}
	}
	if revision != s.groupRevision {
		// A new epoch must produce a fresh independently decodable picture.
		// Retain the output generation/clock, but not the old encoder state.
		s.groupRevision = revision
		s.source, s.lastFrame = videoSource{}, time.Time{}
		s.params = nil
		s.waiting = true
	}
	key := videoSource{f.ParticipantID, f.SSRC}
	if s.params == nil {
		s.params = make(map[videoSource]videoParameters)
	}
	previous := s.params[key]
	if revision != 0 {
		if f.RoleRevision < previous.roleRevision ||
			(f.RoleRevision == previous.roleRevision && previous.roleRevision != 0 && f.ScreenShare != previous.screenShare) {
			return
		}
		if f.RoleRevision > previous.roleRevision {
			// Changing camera/screen on the same RTP source can restart
			// its clock and encoder. Never reuse the former role's sets.
			previous = videoParameters{roleRevision: f.RoleRevision, screenShare: f.ScreenShare}
			if key == s.source {
				b.RequestVideoResync()
			}
		}
	}
	if b.TakeVideoResync() {
		s.waiting = true
	}
	// Reject stale complete access units before they change cached parameters
	// or extend the source hold timer. Signed subtraction handles RTP wrap.
	if key == s.source && s.generation != 0 && (revision == 0 || f.RoleRevision == s.sourceRoleRevision) && now.Sub(s.lastFrame) < groupVideoSourceHold {
		// While recovering, newer parameter-only or rejected units may have
		// advanced the observed timestamp without advancing the displayed clock.
		// Allow another unit at that timestamp, but never replay an older unit.
		if int32(f.Timestamp-s.lastRTP) <= 0 || int32(f.Timestamp-s.observedRTP) < 0 {
			return
		}
		s.observedRTP = f.Timestamp
	}
	param := previous
	idr, hasVCL := false, false
	invalidSPS, invalidPPS := false, false
	for _, nal := range rtp.SplitAnnexB(f.AccessUnit) {
		switch nal[0] & 31 {
		case 1, 2, 3, 4:
			hasVCL = true
		case 5:
			hasVCL = true
			idr = true
		case 7:
			if len(nal) <= 4096 {
				param.sps = append([]byte(nil), nal...)
			} else {
				invalidSPS = true
			}
		case 8:
			if len(nal) <= 4096 {
				param.pps = append([]byte(nil), nal...)
			} else {
				invalidPPS = true
			}
		}
	}
	if len(s.params) >= 64 {
		if _, ok := s.params[key]; !ok {
			for other := range s.params {
				if other != s.source {
					delete(s.params, other)
					break
				}
			}
		}
	}
	// An uncacheable parameter set must not be forwarded with an older
	// cached set. Invalidate that set until the encoder supplies a valid one.
	if invalidSPS {
		param.sps = nil
	}
	if invalidPPS {
		param.pps = nil
	}
	s.params[key] = param
	if invalidSPS || invalidPPS {
		if key == s.source && s.generation != 0 {
			s.waiting = true
		}
		if (s.generation == 0 || key == s.source || now.Sub(s.lastFrame) >= groupVideoSourceHold) && f.RequestKeyframe != nil {
			f.RequestKeyframe()
		}
		return
	}
	// A parameter change requires a new independently decodable picture,
	// even when the new parameters share an access unit with a slice.
	if key == s.source && s.generation != 0 && (!bytes.Equal(previous.sps, param.sps) || !bytes.Equal(previous.pps, param.pps)) {
		s.waiting = true
	}
	// Non-picture units must not advance the clock or extend ownership.
	if !hasVCL {
		return
	}
	if key != s.source && !s.lastFrame.IsZero() && now.Sub(s.lastFrame) < groupVideoSourceHold {
		return
	}
	restart := s.generation == 0 || key != s.source || s.waiting || now.Sub(s.lastFrame) >= groupVideoSourceHold
	data := f.AccessUnit
	clock, generation := s.clock, s.generation
	if restart {
		if !idr || len(param.sps) == 0 || len(param.pps) == 0 {
			if f.RequestKeyframe != nil {
				f.RequestKeyframe()
			}
			return
		}
		prefix := make([]byte, 0, len(data)+len(param.sps)+len(param.pps)+8)
		for _, nal := range [][]byte{param.sps, param.pps} {
			prefix = append(prefix, 0, 0, 0, 1)
			prefix = append(prefix, nal...)
		}
		data = append(prefix, data...)
		generation++
		elapsed := uint64(0)
		if duration := now.Sub(s.started); duration > 0 {
			elapsed = uint64(duration.Microseconds()) * 9 / 100
		}
		if elapsed <= clock {
			elapsed = clock + 4
		}
		clock = elapsed
	} else {
		delta := int32(f.Timestamp - s.lastRTP)
		if delta <= 0 {
			return
		}
		clock += uint64(delta)
	}
	frame := voipbridge.EncodedVideoFrame{Data: data, Orientation: f.Orientation, Timestamp: clock, Generation: generation}
	if revision != 0 && f.HasPID && !f.Device.IsEmpty() {
		frame.GroupCamera = voipbridge.GroupCameraSource{Device: f.Device, PID: f.PID, Roster: f.Epoch.RosterTransaction}
		frame.GroupRole = voipbridge.GroupVideoRole{Sender: f.Sender, Revision: f.RoleRevision, ScreenShare: f.ScreenShare}
	}
	var admitted bool
	if revision != 0 {
		admitted = b.TryGroupVideo(revision, frame)
	} else {
		admitted = b.TryDirectVideo(directRevision, frame, directCurrent)
	}
	if !admitted {
		s.waiting = true
		if f.RequestKeyframe != nil {
			f.RequestKeyframe()
		}
		return
	}
	// Only an admitted frame may establish or extend source ownership.
	s.source, s.clock, s.generation = key, clock, generation
	s.sourceRoleRevision = param.roleRevision
	s.lastRTP, s.observedRTP, s.lastFrame = f.Timestamp, f.Timestamp, now
	s.waiting = false
}

func groupCameraStopObserver(call *meowcaller.Call) *aggregateCameraMonitor {
	if call == nil || !call.IsGroup() {
		return nil
	}
	return &aggregateCameraMonitor{
		cameraStopped: func(source voipbridge.GroupCameraSource) bool {
			return call.GroupVideoWithdrawn(source.Roster, source.Device, source.PID)
		},
		roleCurrent: func(source voipbridge.GroupCameraSource, role voipbridge.GroupVideoRole) bool {
			return call.GroupVideoRoleCurrent(source.Roster, role.Sender, source.Device, source.PID, meowcaller.GroupVideoRole{
				Revision: role.Revision, ScreenShare: role.ScreenShare,
			})
		},
	}
}
