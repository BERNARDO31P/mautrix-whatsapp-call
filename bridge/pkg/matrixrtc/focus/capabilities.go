package focus

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

var ErrRTCCapabilities = errors.New("configured homeserver and local focus do not advertise the required MatrixRTC capabilities")

type RTCCapabilities struct {
	Features         Features
	StickyEvents     bool
	ModernMembership bool
	StableMemberType bool
	DelayedEvents    bool
}

// ReadRTCCapabilities uses only the configured homeserver. An advertised
// feature selects a wire dialect; it is never evidence of sync completeness.
func (a *Authorization) ReadRTCCapabilities(ctx context.Context, current func() bool) (RTCCapabilities, error) {
	if a == nil || a.homeserver == nil || ctx == nil || ctx.Err() != nil || current == nil || !current() {
		return RTCCapabilities{}, ErrRTCCapabilities
	}
	raw, e := a.requestIfCurrent(ctx, http.MethodGet, a.endpoint("_matrix", "client", "versions"), nil, true, 256*1024, "MatrixRTC feature discovery", current)
	if e != nil {
		return RTCCapabilities{}, errors.Join(ErrRTCCapabilities, e)
	}
	var body struct {
		Versions []string        `json:"versions"`
		Features map[string]bool `json:"unstable_features"`
	}
	if e = strictjson.Decode(raw, &body, false); e != nil || len(body.Versions) == 0 || len(body.Versions) > 128 || len(body.Features) > 512 || !current() {
		return RTCCapabilities{}, ErrRTCCapabilities
	}
	f := body.Features
	stable := f["org.matrix.msc4143.stable"]
	return RTCCapabilities{Features: Features{StableMSC4195: f["org.matrix.msc4195.stable"]}, StableMemberType: stable,
		ModernMembership: stable || f["org.matrix.msc4143"], StickyEvents: f["org.matrix.msc4354"], DelayedEvents: f["org.matrix.msc4140"]}, nil
}

type offeredLiveKit struct {
	Type       string `json:"type"`
	URL        string `json:"url"`
	ServiceURL string `json:"livekit_service_url"`
	ServerName string `json:"server_name"`
}

// AdmittedLiveKit identifies candidate identity flows from an approved
// deployment-local offer. A dual flow is not an authority to pick an
// arbitrary SFU identity; a caller must check both exact identity aliases.
type AdmittedLiveKit struct {
	Modern, Legacy             bool
	ModernTarget, LegacyTarget Target
}

func (p LocalPolicy) ResolvePeerLiveKit(entries []json.RawMessage, user string) (AdmittedLiveKit, error) {
	if !validUser(user) || len(entries) == 0 || len(entries) > 12 {
		return AdmittedLiveKit{}, ErrRTCCapabilities
	}
	for _, raw := range entries {
		if len(raw) > 8192 {
			return AdmittedLiveKit{}, ErrRTCCapabilities
		}
		var offer offeredLiveKit
		if strictjson.Decode(raw, &offer, false) != nil {
			return AdmittedLiveKit{}, ErrRTCCapabilities
		}
		if offer.Type != "m.livekit" && offer.Type != "livekit" {
			continue
		}
		if offer.URL == "" && offer.ServiceURL == "" {
			return AdmittedLiveKit{}, ErrRTCCapabilities
		}
		server := offer.ServerName
		if server == "" {
			_, server, _ = strings.Cut(user, ":")
		}
		if offer.URL != "" && !p.AllowsAdvertisedSFU(server, offer.URL) ||
			offer.ServiceURL != "" && !p.AllowsJWTService(offer.ServiceURL) {
			return AdmittedLiveKit{}, ErrRTCCapabilities
		}
		allowed := AdmittedLiveKit{Modern: offer.URL != "", Legacy: offer.ServiceURL != ""}
		if allowed.Modern {
			allowed.ModernTarget = Target{Flow: MSC4195, URL: offer.URL, ServerName: server}
		}
		if allowed.Legacy {
			allowed.LegacyTarget = Target{Flow: LegacyOpenID, URL: offer.ServiceURL}
		}
		return allowed, nil
	}
	return AdmittedLiveKit{}, ErrRTCCapabilities
}

// DiscoverRTCTransport accepts only the configured same-deployment focus.
// The returned policy is the one that already constrained the token client.
func (a *Authorization) DiscoverRTCTransport(ctx context.Context, flow Flow, current func() bool) (Target, LocalPolicy, error) {
	if a == nil || a.homeserver == nil || ctx == nil || ctx.Err() != nil || current == nil || !current() ||
		(flow != LegacyOpenID && flow != MSC4195) {
		return Target{}, LocalPolicy{}, ErrRTCCapabilities
	}
	entries, served, e := a.homeserver.transports(ctx, current)
	if e != nil || !served || !current() {
		return Target{}, LocalPolicy{}, errors.Join(ErrRTCCapabilities, e)
	}
	for _, raw := range entries {
		var offer offeredLiveKit
		if len(raw) > 8192 || strictjson.Decode(raw, &offer, false) != nil {
			return Target{}, LocalPolicy{}, ErrRTCCapabilities
		}
		if flow == MSC4195 && offer.Type == "m.livekit" {
			server := offer.ServerName
			if server == "" {
				server = a.local.serverName
			}
			if a.local.AllowsAdvertisedSFU(server, offer.URL) {
				return Target{Flow: flow, URL: offer.URL, ServerName: server}, a.local, nil
			}
		}
		if flow == LegacyOpenID && offer.Type == "livekit" && a.local.AllowsJWTService(offer.ServiceURL) {
			return Target{Flow: flow, URL: offer.ServiceURL}, a.local, nil
		}
	}
	return Target{}, LocalPolicy{}, ErrRTCCapabilities
}
