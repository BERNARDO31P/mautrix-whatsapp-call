//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"unicode"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
)

type portalDiscoveryPlan struct {
	Homeserver   string `json:"homeserver"`
	MatrixServer string `json:"matrix_server_name"`
	FocusServer  string `json:"focus_server_name"`
	Registration string `json:"appservice_registration_file"`
	Report       string `json:"report_file"`
	GroupMedia   bool   `json:"independent_group_media"`
}

type portalCandidate struct {
	Room   string   `json:"room_id"`
	Kind   string   `json:"kind"`
	Ghosts []string `json:"ghosts"`
	peer   string   // compared only inside provisioning; never included in inventory output
}

type portalDiscoveryReport struct {
	Bot        string            `json:"bridge_bot"`
	Complete   bool              `json:"complete"`
	Unreadable int               `json:"unreadable_rooms"`
	Portals    []portalCandidate `json:"portals"`
}

func (p portalDiscoveryPlan) valid() bool {
	return p.Homeserver != "" && p.MatrixServer != "" && p.FocusServer != "" &&
		filepath.IsAbs(p.Registration) && filepath.Clean(p.Registration) == p.Registration &&
		filepath.IsAbs(p.Report) && filepath.Clean(p.Report) == p.Report && p.Report != p.Registration
}

func readPortalDiscoveryPlan(path string) (portalDiscoveryPlan, error) {
	var p portalDiscoveryPlan
	raw, err := readPrivateFile(path, 16<<10)
	defer clear(raw)
	if err != nil || strictjson.Decode(raw, &p, true) != nil || !p.valid() || p.Report == path {
		return portalDiscoveryPlan{}, errConfig
	}
	return p, nil
}

func eligibleNamespace(reg appserviceRegistration, server string) (string, func(string) bool, error) {
	bot := "@" + reg.Sender + ":" + server
	if !isLocalMatrixUser(bot, server) {
		return "", nil, errConfig
	}
	var rules []*regexp.Regexp
	for _, rule := range reg.Scopes.Users {
		if !rule.Exclusive {
			continue
		}
		if len(rule.Regex) == 0 || len(rule.Regex) > 1024 {
			return "", nil, errConfig
		}
		pattern, err := regexp.Compile(`\A(?:` + rule.Regex + `)\z`)
		if err != nil {
			return "", nil, errConfig
		}
		rules = append(rules, pattern)
	}
	return bot, func(user string) bool {
		if user == bot || !isLocalMatrixUser(user, server) {
			return false
		}
		return slices.ContainsFunc(rules, func(r *regexp.Regexp) bool { return r.MatchString(user) })
	}, nil
}

func matrixUserParts(user string) (string, string, bool) {
	if !strings.HasPrefix(user, "@") || len(user) > 512 || strings.IndexFunc(user, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
		return "", "", false
	}
	local, server, ok := strings.Cut(user[1:], ":")
	return local, server, ok && local != "" && server != "" && !strings.ContainsAny(local, "@/") && !strings.ContainsAny(server, "@/#?%")
}

func isLocalMatrixUser(user, server string) bool {
	_, d, ok := matrixUserParts(user)
	return ok && d == server
}

type discoveryStateEvent struct {
	Type    string          `json:"type"`
	Sender  string          `json:"sender"`
	Key     *string         `json:"state_key"`
	Content json.RawMessage `json:"content"`
}

type discoveryBridgeEvent struct {
	Bot      string `json:"bridgebot"`
	Protocol struct {
		ID string `json:"id"`
	} `json:"protocol"`
	Channel struct {
		ID string `json:"id"`
	} `json:"channel"`
	RoomType       json.RawMessage `json:"com.beeper.room_type.v2"`
	LegacyRoomType string          `json:"com.beeper.room_type"`
}

func (b discoveryBridgeEvent) kind() string {
	username, domain, ok := strings.Cut(b.Channel.ID, "@")
	if !ok || username == "" || len(b.Channel.ID) > 512 || strings.IndexFunc(username, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
		return ""
	}
	if domain == "g.us" {
		return "group"
	}
	roomType := b.LegacyRoomType
	if b.RoomType != nil {
		roomType = ""
		if json.Unmarshal(b.RoomType, &roomType) != nil {
			return ""
		}
	}
	if roomType != "dm" {
		return ""
	}
	switch domain {
	case "s.whatsapp.net", "lid", "hosted", "hosted.lid", "bot":
		return "dm"
	}
	return ""
}

// classifyPortal uses one current bot-visible room state snapshot. It does
// not use client hints to exempt extra humans in a direct portal, and never
// treats a discovered identity as a previously-approved device or route.
func classifyPortal(raw []byte, room, bot, server string, namespace func(string) bool, groups bool) (portalCandidate, error) {
	return classifyPortalForOwner(raw, room, bot, server, namespace, groups, "")
}

func classifyPortalForOwner(raw []byte, room, bot, server string, namespace func(string) bool, groups bool, owner string) (portalCandidate, error) {
	var out portalCandidate
	var events []discoveryStateEvent
	if strictjson.Decode(raw, &events, false) != nil || events == nil || len(events) > 32768 {
		return out, errConfig
	}
	keys := map[[2]string]bool{}
	joined, functional := map[string]bool{}, map[string]bool{}
	var encryption, kind, jid string
	for _, event := range events {
		if event.Key == nil || event.Type == "" {
			return out, errConfig
		}
		sk := [2]string{event.Type, *event.Key}
		if keys[sk] {
			return out, errConfig
		}
		keys[sk] = true
		switch event.Type {
		case "m.room.member":
			var state struct {
				Membership string `json:"membership"`
			}
			_, _, wellFormed := matrixUserParts(*event.Key)
			if !wellFormed || strictjson.Decode(event.Content, &state, false) != nil || state.Membership == "" {
				return out, errConfig
			}
			if state.Membership == "join" {
				joined[*event.Key] = true
			}
		case "m.room.encryption":
			if *event.Key != "" {
				continue
			}
			var state struct {
				Algorithm string `json:"algorithm"`
			}
			if strictjson.Decode(event.Content, &state, false) != nil || state.Algorithm == "" {
				return out, errConfig
			}
			encryption = state.Algorithm
		case "io.element.functional_members":
			if *event.Key != "" {
				continue
			}
			var state struct {
				Service []string `json:"service_members"`
			}
			if strictjson.Decode(event.Content, &state, false) != nil || state.Service == nil {
				return out, errConfig
			}
			for _, u := range state.Service {
				if _, _, wellFormed := matrixUserParts(u); !wellFormed || functional[u] {
					return out, errConfig
				}
				functional[u] = true
			}
		case "m.bridge", "uk.half-shot.bridge":
			var b discoveryBridgeEvent
			if strictjson.Decode(event.Content, &b, false) != nil {
				return out, errConfig
			}
			if b.Bot != bot || b.Protocol.ID != "whatsapp" || (event.Sender != bot && !namespace(event.Sender)) {
				return out, nil
			}
			k := b.kind()
			if k == "" || (kind != "" && (k != kind || jid != b.Channel.ID)) {
				return out, nil
			}
			kind, jid = k, b.Channel.ID
		}
	}
	if !joined[bot] || !functional[bot] || encryption != "m.megolm.v1.aes-sha2" || kind == "" {
		return out, nil
	}
	if owner != "" && (owner == bot || !isLocalMatrixUser(owner, server) || !joined[owner] || namespace(owner) || functional[owner]) {
		return out, nil
	}
	var ghosts []string
	humans := 0
	for user := range joined {
		if user == bot {
			continue
		}
		if namespace(user) {
			if kind == "dm" || (groups && !functional[user]) {
				ghosts = append(ghosts, user)
			}
		} else if isLocalMatrixUser(user, server) && (kind == "dm" || !functional[user]) {
			humans++
		}
	}
	if (kind == "dm" && (len(joined) != 3 || len(ghosts) != 1 || humans != 1)) || (kind == "group" && humans == 0) {
		return out, nil
	}
	slices.Sort(ghosts)
	if ghosts == nil {
		ghosts = []string{}
	}
	return portalCandidate{Room: room, Kind: kind, Ghosts: ghosts, peer: jid}, nil
}

func discoverPortals(ctx context.Context, p portalDiscoveryPlan, transport http.RoundTripper) (portalDiscoveryReport, error) {
	var report portalDiscoveryReport
	if !p.valid() || ctx == nil || ctx.Err() != nil || privateDir(filepath.Dir(p.Report), false) != nil || !absentFile(p.Report) {
		return report, errConfig
	}
	raw, err := readPrivateFile(p.Registration, 128<<10)
	defer clear(raw)
	if err != nil {
		return report, err
	}
	reg, err := parseAppserviceRegistration(raw)
	if err != nil {
		return report, err
	}
	bot, namespace, err := eligibleNamespace(reg, p.MatrixServer)
	if err != nil {
		return report, err
	}
	authorization, err := (initialProvisionPlan{Homeserver: p.Homeserver, FocusServer: p.FocusServer}).auth(reg.Token, transport)
	if err != nil {
		return report, err
	}
	reader, err := authorization.OpenAppservicePortalReader(ctx, bot)
	if err != nil {
		return report, err
	}
	rooms, err := reader.JoinedRooms(ctx)
	if err != nil {
		return report, err
	}
	slices.Sort(rooms)
	report = portalDiscoveryReport{Bot: bot, Portals: []portalCandidate{}}
	for _, room := range rooms {
		if ctx.Err() != nil {
			return portalDiscoveryReport{}, ctx.Err()
		}
		raw, err := reader.RoomState(ctx, room)
		if err != nil {
			report.Unreadable++
			continue
		}
		portal, err := classifyPortal(raw, room, bot, p.MatrixServer, namespace, p.GroupMedia)
		if err != nil {
			report.Unreadable++
			continue
		}
		if portal.Kind != "" {
			report.Portals = append(report.Portals, portal)
		}
	}
	if ctx.Err() != nil {
		return portalDiscoveryReport{}, ctx.Err()
	}
	report.Complete = report.Unreadable == 0
	body, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return portalDiscoveryReport{}, err
	}
	if err = durablePrivateCreate(p.Report, body); err != nil {
		return portalDiscoveryReport{}, err
	}
	return report, nil
}
