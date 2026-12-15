package admission

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"

	"maunium.net/go/mautrix/crypto/canonicaljson"
)

// TransportCommit binds the ordered, authenticated descriptors supporting
// the observed sender identity. A change is not a benign member refresh.
type TransportCommit [32]byte

func cloneOffers(src []json.RawMessage) []json.RawMessage {
	if src == nil {
		return nil
	}
	out := make([]json.RawMessage, len(src))
	for i, raw := range src {
		out[i] = bytes.Clone(raw)
	}
	return out
}

func commitOffers(src []json.RawMessage) (TransportCommit, bool) {
	if len(src) > 12 {
		return TransportCommit{}, false
	}
	for _, raw := range src {
		if len(raw) == 0 || len(raw) > 8192 {
			return TransportCommit{}, false
		}
	}
	raw, e := canonicaljson.Marshal(src)
	if e != nil {
		return TransportCommit{}, false
	}
	return sha256.Sum256(raw), true
}

func (c Check) ObservedTransports() []json.RawMessage { return cloneOffers(c.transports) }

func (g *Gate) PinnedDialTransports(peer Peer) ([]json.RawMessage, error) {
	if g == nil {
		return nil, ErrNoLiveViews
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.dead || !g.dialPeer.valid() || peer != g.dialPeer || g.view == nil || !g.dialContinuesLocked() {
		return nil, ErrTopology
	}
	for _, r := range g.view.primary {
		if r.peer == peer && r.offersOK && r.transport == g.dialTransport {
			return cloneOffers(r.offers), nil
		}
	}
	return nil, ErrTopology
}

// SameTransportOffers checks exact canonical offer continuity across two
// separately admitted group generations.
func SameTransportOffers(a, b []json.RawMessage) bool {
	left, aOK := commitOffers(a)
	right, bOK := commitOffers(b)
	return aOK && bOK && left == right
}
