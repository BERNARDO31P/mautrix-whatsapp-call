//go:build livekit_pinned

package sfuroom

import (
	"errors"
	"slices"
	"strings"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
)

// ErrPeerAbsent distinguishes a missing exact transport identity from a
// malformed manifest or lost Matrix admission. Only the former can recover
// without changing the already-admitted participant.
var ErrPeerAbsent = errors.New("admitted MatrixRTC participant temporarily absent from its pinned SFU room")

var ErrPeerManifest = errors.New("selected MatrixRTC participant has no current authenticated SFU manifest")

type manifestConnection interface {
	inspectPublications(string) (string, []remoteAdvertisement, error)
}

type remoteAdvertisement struct {
	pub   remotePublication
	muted bool
}

func (c liveKitConnection) inspectPublications(identity string) (string, []remoteAdvertisement, error) {
	part := c.GetParticipantByIdentity(identity)
	if part == nil {
		return "", nil, ErrPeerAbsent
	}
	if part.Identity() != identity || part.SID() == "" {
		return "", nil, ErrPeerManifest
	}
	psid := part.SID()
	tracks := part.TrackPublications()
	if len(tracks) > maxRemoteTracks {
		return "", nil, ErrPeerManifest
	}
	out := make([]remoteAdvertisement, 0, len(tracks))
	for _, t := range tracks {
		pub, ok := t.(*lksdk.RemoteTrackPublication)
		if !ok || pub == nil {
			return "", nil, ErrPeerManifest
		}
		out = append(out, remoteAdvertisement{
			pub: sdkPublication{c.Room, part, pub, identity, psid, pub.SID()}, muted: pub.IsMuted(),
		})
	}
	if c.GetParticipantByIdentity(identity) != part || part.SID() != psid {
		return "", nil, ErrPeerManifest
	}
	return psid, out, nil
}

type ManifestRequest struct {
	Peer    mediakey.Binding
	Flow    focus.Flow
	Current func() bool
}

type AdvertisedTrack struct {
	SID    string
	Source MediaSource
	Muted  bool
}

type PeerManifest struct {
	Peer           mediakey.Binding
	Flow           focus.Flow
	ParticipantSID string
	Tracks         []AdvertisedTrack
}

func sourceForManifest(source livekit.TrackSource) MediaSource {
	switch source {
	case livekit.TrackSource_MICROPHONE:
		return Microphone
	case livekit.TrackSource_CAMERA:
		return Camera
	case livekit.TrackSource_SCREEN_SHARE:
		return ScreenShare
	case livekit.TrackSource_SCREEN_SHARE_AUDIO:
		return ScreenAudio
	default:
		return 0
	}
}

func (r *Room) peerIdentity(req ManifestRequest) (string, bool) {
	if req.Peer.Room != r.owner.Room || req.Peer.Slot != r.owner.Slot {
		return "", false
	}
	identity, err := expectedIdentity(focus.Owner{User: req.Peer.User, Device: req.Peer.Device, Room: req.Peer.Room,
		Slot: req.Peer.Slot, Member: req.Peer.Member}, req.Flow)
	if err != nil {
		return "", false
	}
	wanted, err := expectedIdentity(r.owner, r.flow)
	return identity.participant, err == nil && wanted.room == identity.room
}

func (r *Room) manifestCurrent(scope *mediakey.Scope, req ManifestRequest) bool {
	return r.Usable() && scope != nil && req.Current != nil && req.Current() &&
		scope.MatchesLocal(r.owner.Room, r.owner.Slot, r.owner.User, r.owner.Device, r.owner.Member) && scope.PeerCurrent(req.Peer)
}

func (c liveKitConnection) exactParticipantSID(identity string) string {
	p := c.GetParticipantByIdentity(identity)
	if p == nil || p.Identity() != identity {
		return ""
	}
	sid := p.SID()
	if c.GetParticipantByIdentity(identity) != p || p.SID() != sid {
		return ""
	}
	return sid
}

// PeerSIDCurrent checks the exact proven participant incarnation without
// allocating or parsing a complete track manifest on every media write.
func (r *Room) PeerSIDCurrent(scope *mediakey.Scope, req ManifestRequest, sid string) bool {
	if sid == "" || !r.manifestCurrent(scope, req) {
		return false
	}
	conn, ok := r.transport.(interface{ exactParticipantSID(string) string })
	identity, valid := r.peerIdentity(req)
	return ok && valid && conn.exactParticipantSID(identity) == sid && r.manifestCurrent(scope, req)
}

// ObservePeerManifest sees only the independently approved transport identity.
// An exact present participant with zero tracks is distinct from an absent
// participant. Manifest entries are not admission, consent or decryption proof.
func (r *Room) ObservePeerManifest(scope *mediakey.Scope, req ManifestRequest) (PeerManifest, error) {
	current := func() bool { return r.manifestCurrent(scope, req) }
	if !current() {
		return PeerManifest{}, ErrPeerManifest
	}
	conn, ok := r.transport.(manifestConnection)
	identity, valid := r.peerIdentity(req)
	if !ok || !valid {
		return PeerManifest{}, ErrPeerManifest
	}
	sid, tracks, e := conn.inspectPublications(identity)
	if errors.Is(e, ErrPeerAbsent) && current() {
		return PeerManifest{}, ErrPeerAbsent
	}
	if e != nil || sid == "" || len(sid) > 128 || len(tracks) > maxRemoteTracks {
		return PeerManifest{}, ErrPeerManifest
	}
	var out []AdvertisedTrack
	seenID, seenSource := map[string]bool{}, map[MediaSource]bool{}
	for _, entry := range tracks {
		if entry.pub == nil || !entry.pub.Current() {
			return PeerManifest{}, ErrPeerManifest
		}
		id, tag, kind, mode := entry.pub.Envelope()
		source := sourceForManifest(tag)
		if source == 0 {
			// Unknown/public data tracks cannot turn themselves into an
			// authenticated microphone or camera candidate.
			continue
		}
		_, expected, ok := expectedMediaSource(source)
		if !ok || kind != expected || mode != livekit.Encryption_GCM || id == "" || len(id) > 128 ||
			seenID[id] || seenSource[source] {
			return PeerManifest{}, ErrPeerManifest
		}
		seenID[id], seenSource[source] = true, true
		out = append(out, AdvertisedTrack{id, source, entry.muted})
	}
	if !current() {
		return PeerManifest{}, ErrPeerManifest
	}
	slices.SortFunc(out, func(a, b AdvertisedTrack) int { return strings.Compare(a.SID, b.SID) })
	return PeerManifest{Peer: req.Peer, Flow: req.Flow, ParticipantSID: sid, Tracks: out}, nil
}

func (a PeerManifest) Same(b PeerManifest) bool {
	return a.Peer == b.Peer && a.Flow == b.Flow && a.ParticipantSID == b.ParticipantSID && slices.Equal(a.Tracks, b.Tracks)
}

type exactPresence interface {
	hasExactParticipant(string) bool
}

func (c liveKitConnection) hasExactParticipant(identity string) bool {
	p := c.GetParticipantByIdentity(identity)
	return p != nil && p.SID() != "" && p.Identity() == identity && c.GetParticipantByIdentity(identity) == p
}

// ResolvePeerFlow selects only among identities already authorized from the
// exact Matrix membership. A transitional membership can advertise both
// identity schemes, but simultaneous aliases are never merged or guessed.
func (r *Room) ResolvePeerFlow(scope *mediakey.Scope, peer mediakey.Binding, allowed focus.AdmittedLiveKit, current func() bool) (focus.Flow, error) {
	if !r.Usable() || scope == nil || current == nil || !current() || !scope.PeerCurrent(peer) ||
		!scope.MatchesLocal(r.owner.Room, r.owner.Slot, r.owner.User, r.owner.Device, r.owner.Member) ||
		peer.Room != r.owner.Room || peer.Slot != r.owner.Slot {
		return 0, ErrPeerManifest
	}
	conn, ok := r.transport.(exactPresence)
	if !ok {
		return 0, ErrPeerManifest
	}
	wanted, e := expectedIdentity(r.owner, r.flow)
	if e != nil {
		return 0, ErrPeerManifest
	}
	subject := focus.Owner{User: peer.User, Device: peer.Device, Room: peer.Room, Slot: peer.Slot, Member: peer.Member}
	var found focus.Flow
	for _, candidate := range []struct {
		allow bool
		flow  focus.Flow
	}{
		{allowed.Modern, focus.MSC4195}, {allowed.Legacy, focus.LegacyOpenID},
	} {
		if !candidate.allow {
			continue
		}
		identity, e := expectedIdentity(subject, candidate.flow)
		if e != nil || identity.room != wanted.room {
			continue
		}
		if !conn.hasExactParticipant(identity.participant) {
			continue
		}
		if found != 0 {
			return 0, ErrPeerManifest
		}
		found = candidate.flow
	}
	if found == 0 || !current() {
		return 0, ErrPeerManifest
	}
	return found, nil
}
