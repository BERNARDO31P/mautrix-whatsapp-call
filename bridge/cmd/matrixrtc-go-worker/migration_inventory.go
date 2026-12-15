//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/migrationroute"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/workeripc"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// Stage labels are authored locally. SQL, Matrix IDs, input paths and
// server errors are never included in these diagnostics.
type legacyPreparationProblem struct {
	stage                  string
	ready, matched, routes int
	evidence               legacyDiscoveryCounts
}

type legacyDiscoveryCounts struct {
	rooms, portals, readyPortals, portalOwners                         int
	verifiedLogins, storedDevices, trustedDevices, permittedDirections int
}

func (p *legacyPreparationProblem) Error() string {
	if p.stage == "coverage" {
		result := fmt.Sprintf("Go preparation stopped: %d of %d native identities matched %d verified routes.", p.matched, p.ready, p.routes)
		if os.Getenv("RTC_LEGACY_DISCOVERY_READ_ONLY") == "1" {
			e := p.evidence
			result += fmt.Sprintf("\nRead-only counts: joined rooms=%d; eligible portals=%d; portals with a ready identity=%d; matching portal owners=%d; matched login claims=%d; cached device entries=%d; trusted device entries=%d; permitted directions=%d.",
				e.rooms, e.portals, e.readyPortals, e.portalOwners, e.verifiedLogins, e.storedDevices, e.trustedDevices, e.permittedDirections)
		}
		return result
	}
	return "Go preparation stopped: " + p.stage + "."
}

func (p *legacyPreparationProblem) Unwrap() error { return errConfig }

func legacyPreparationStopped(stage string) error { return &legacyPreparationProblem{stage: stage} }

type legacyRoomSource interface {
	JoinedRooms(context.Context) ([]string, error)
	RoomState(context.Context, string) ([]byte, error)
}

type legacyInventoryOps struct {
	db                          *sql.DB
	matrix                      legacyRoomSource
	ghostForID                  func(string) (string, bool)
	masters                     func(context.Context, legacyReadyPair) (string, error)
	deviceIDs                   func(context.Context, legacyReadyPair, string) ([]string, error)
	pins                        func(context.Context, legacyReadyPair, string, string) (trust.LegacyPin, error)
	review                      *[]legacyReviewRoute
	reviewProgress              map[string]legacyReviewProgress
	preserveCurrentRestrictions bool
}

func roomInventoryRights(raw []byte, bot, server string, namespace func(string) bool) ([]string, *event.PowerLevelsEventContent, error) {
	var events []discoveryStateEvent
	if strictjson.Decode(raw, &events, false) != nil || len(events) > 32768 {
		return nil, nil, errConfig
	}
	var levels *event.PowerLevelsEventContent
	var candidates []string
	for _, ev := range events {
		if ev.Key == nil {
			return nil, nil, errConfig
		}
		switch ev.Type {
		case "m.room.power_levels":
			if *ev.Key != "" {
				continue
			}
			if levels != nil {
				return nil, nil, errConfig
			}
			pl := event.PowerLevelsEventContent{}
			if strictjson.Decode(ev.Content, &pl, false) != nil {
				return nil, nil, errConfig
			}
			levels = &pl
		case "m.room.member":
			u := *ev.Key
			if u == bot || !isLocalMatrixUser(u, server) || namespace(u) {
				continue
			}
			var m struct {
				Membership string `json:"membership"`
			}
			if strictjson.Decode(ev.Content, &m, false) != nil {
				return nil, nil, errConfig
			}
			if m.Membership == "join" {
				candidates = append(candidates, u)
			}
		}
	}
	slices.Sort(candidates)
	if len(candidates) > 64 {
		return nil, nil, errConfig
	}
	return candidates, levels, nil
}

func allowsLegacyPortalDirection(pl *event.PowerLevelsEventContent, caller, direction string) bool {
	if pl == nil {
		return false
	}
	level := pl.GetUserLevel(id.UserID(caller))
	allows := func(typ string, class event.TypeClass) bool {
		return level >= pl.GetEventLevel(event.Type{Type: typ, Class: class})
	}
	member := allows("org.matrix.msc3401.call.member", event.StateEventType) ||
		allows("m.call.member", event.StateEventType) ||
		(allows("m.rtc.member", event.StateEventType) && allows("m.rtc.member", event.MessageEventType)) ||
		(allows("org.matrix.msc4143.rtc.member", event.StateEventType) && allows("org.matrix.msc4143.rtc.member", event.MessageEventType))
	if !member {
		return false
	}
	return direction == "incoming" || allows("m.rtc.invite", event.MessageEventType) ||
		allows("m.rtc.notification", event.MessageEventType) || allows("org.matrix.msc4075.rtc.notification", event.MessageEventType)
}

// discoverLegacyPlans proposes all exact reusable DM and aggregate-group
// routes that can be proved from the previous installation. No authority
// is published here. Current Matrix room state is not proof of an ongoing
// call roster. Independent publishers and dynamic call links require their
// own evidence and are not inferred from a group owner.
func discoverLegacyPlans(ctx context.Context, base issuePlan, ready []legacyReadyPair, bot string, namespace func(string) bool, op legacyInventoryOps) (issuePlan, approvalPlan, error) {
	if ctx == nil || ctx.Err() != nil || len(ready) == 0 || len(ready) > 128 || namespace == nil || op.db == nil || op.matrix == nil ||
		op.ghostForID == nil || op.masters == nil || op.deviceIDs == nil || op.pins == nil || !isLocalMatrixUser(bot, base.MatrixServer) {
		return issuePlan{}, approvalPlan{}, legacyPreparationStopped("invalid discovery scope")
	}
	byGhost := make(map[string]legacyReadyPair, len(ready))
	for _, id := range ready {
		if _, dup := byGhost[id.User]; dup || id.Device == "" || (!namespace(id.User) && id.User != bot) {
			return issuePlan{}, approvalPlan{}, legacyPreparationStopped("invalid native identity or appservice namespace")
		}
		byGhost[id.User] = id
	}
	rooms, e := op.matrix.JoinedRooms(ctx)
	if e != nil || len(rooms) > 4096 {
		return issuePlan{}, approvalPlan{}, legacyPreparationStopped("could not list joined Matrix rooms")
	}
	slices.Sort(rooms)
	rooms = slices.Compact(rooms)
	counts := legacyDiscoveryCounts{rooms: len(rooms)}
	targets := map[string]issueTarget{}
	masters := map[[2]string]string{}
	ownerAnchors := map[string]string{}
	routeSeen := map[allowedRoute]bool{}
	out := approvalPlan{Revision: 1}
	for _, room := range rooms {
		if ctx.Err() != nil {
			return issuePlan{}, approvalPlan{}, legacyPreparationStopped("legacy room discovery timed out")
		}
		raw, e := op.matrix.RoomState(ctx, room)
		if e != nil {
			return issuePlan{}, approvalPlan{}, legacyPreparationStopped("could not read Matrix room state")
		}
		inventory, e := classifyPortal(raw, room, bot, base.MatrixServer, namespace, false)
		if e != nil {
			return issuePlan{}, approvalPlan{}, legacyPreparationStopped("could not classify Matrix portal")
		}
		if inventory.Kind == "" {
			continue
		}
		counts.portals++
		ghost := bot
		group := inventory.Kind == "group"
		if !group {
			if len(inventory.Ghosts) != 1 {
				return issuePlan{}, approvalPlan{}, legacyPreparationStopped("a direct portal has no unambiguous ghost")
			}
			ghost = inventory.Ghosts[0]
		}
		old, ok := byGhost[ghost]
		if !ok {
			continue
		} // No previous provisioned identity to preserve.
		counts.readyPortals++
		advanceLegacyReview(op.reviewProgress, ghost, reviewPortalSeen)
		callers, levels, e := roomInventoryRights(raw, bot, base.MatrixServer, namespace)
		if e != nil {
			return issuePlan{}, approvalPlan{}, legacyPreparationStopped("could not read call permissions in a Matrix portal")
		}
		for _, caller := range callers {
			observed, e := classifyPortalForOwner(raw, room, bot, base.MatrixServer, namespace, false, caller)
			if e != nil {
				return issuePlan{}, approvalPlan{}, legacyPreparationStopped("could not classify the Matrix portal for its owner")
			}
			if observed.Kind == "" {
				continue
			}
			counts.portalOwners++
			advanceLegacyReview(op.reviewProgress, ghost, reviewOwnerSeen)
			logins, e := migrationroute.CandidateLogins(ctx, op.db, "", room, caller)
			if e != nil {
				return issuePlan{}, approvalPlan{}, legacyPreparationStopped("could not read the WhatsApp login claim")
			}
			if len(logins) == 0 {
				continue
			}
			if len(logins) != 1 {
				return issuePlan{}, approvalPlan{}, legacyPreparationStopped("multiple WhatsApp logins match a portal owner")
			}
			counts.verifiedLogins++
			advanceLegacyReview(op.reviewProgress, ghost, reviewLoginSeen)
			login := logins[0]
			deviceIDs, e := op.deviceIDs(ctx, old, caller)
			if e != nil || len(deviceIDs) > 64 {
				var problem *legacyPreparationProblem
				if errors.As(e, &problem) {
					return issuePlan{}, approvalPlan{}, problem
				}
				var readProblem trust.LegacyPublicReadError
				if errors.As(e, &readProblem) {
					return issuePlan{}, approvalPlan{}, legacyPreparationStopped(readProblem.Error())
				}
				return issuePlan{}, approvalPlan{}, legacyPreparationStopped("could not read existing trusted device inventory")
			}
			counts.storedDevices += len(deviceIDs)
			start := len(out.Routes)
			for _, device := range deviceIDs {
				pin, e := op.pins(ctx, old, caller, device)
				if e != nil {
					// Unverified devices in a valid old store are not
					// approvals. The collector must distinguish a corrupt
					// store/failed read from this expected negative result.
					if errors.Is(e, trust.ErrLegacyNotVerified) {
						continue
					}
					return issuePlan{}, approvalPlan{}, legacyPreparationStopped("could not read existing device trust")
				}
				if pin.User != caller || pin.Device != device {
					return issuePlan{}, approvalPlan{}, legacyPreparationStopped("existing device trust does not match the selected identity")
				}
				counts.trustedDevices++
				if pin.OwnerCrossSigned && pin.Master != "" {
					if root := ownerAnchors[caller]; root != "" && root != pin.Master {
						return issuePlan{}, approvalPlan{}, legacyPreparationStopped("legacy routes have conflicting caller master keys")
					}
					ownerAnchors[caller] = pin.Master
				}
				for _, direction := range []string{"incoming", "outgoing"} {
					if !allowsLegacyPortalDirection(levels, caller, direction) {
						continue
					}
					counts.permittedDirections++
					db, e := migrationroute.ReadBridgeEvidence(ctx, op.db, migrationroute.Selector{Room: room, Login: login, Caller: caller, Direction: direction})
					if e != nil || db.Peer != observed.peer || db.Group != group {
						return issuePlan{}, approvalPlan{}, legacyPreparationStopped("WhatsApp login evidence does not match the Matrix portal")
					}
					if !group {
						fromDB, ok := op.ghostForID(db.OtherUser)
						if !ok || fromDB != ghost {
							return issuePlan{}, approvalPlan{}, legacyPreparationStopped("WhatsApp ghost mapping does not match the Matrix portal")
						}
					}
					if target, ok := targets[ghost]; ok && target.Login != login {
						// The current Go migration profile represents one
						// selected login per ghost, not a guessed union.
						return issuePlan{}, approvalPlan{}, legacyPreparationStopped("the same ghost matches conflicting WhatsApp logins")
					} else if !ok {
						master, e := op.masters(ctx, old)
						if e != nil || master == "" {
							return issuePlan{}, approvalPlan{}, legacyPreparationStopped("could not verify an original native identity master key")
						}
						targets[ghost] = issueTarget{Login: login, User: ghost, FallbackDevice: old.Device, ApprovedMaster: master}
					}
					route := allowedRoute{Login: login, Ghost: ghost, Room: room, Slot: "m.call#room", User: caller, Device: device,
						Bot: bot, Provider: db.Peer, Group: group, Direction: direction}
					if routeSeen[route] {
						continue
					}
					routeSeen[route] = true
					out.Routes = append(out.Routes, route)
					k := [2]string{caller, device}
					if previous, ok := masters[k]; ok && previous != pin.Master {
						return issuePlan{}, approvalPlan{}, legacyPreparationStopped("legacy routes have conflicting device trust")
					}
					masters[k] = pin.Master
					if len(out.Routes) > 2048 || len(masters) > 1024 {
						return issuePlan{}, approvalPlan{}, legacyPreparationStopped("legacy migration exceeds its supported route inventory")
					}
				}
			}
			if op.review != nil {
				for _, direction := range []string{"incoming", "outgoing"} {
					if !allowsLegacyPortalDirection(levels, caller, direction) {
						continue
					}
					advanceLegacyReview(op.reviewProgress, ghost, reviewDirectionAllowed)
					selector := migrationroute.Selector{Room: room, Login: login, Caller: caller, Direction: direction}
					ev, verifyErr := migrationroute.ReadBridgeEvidence(ctx, op.db, selector)
					scope := migrationroute.Candidate{Selector: selector, Ghost: ghost, Bot: bot, Peer: observed.peer, Group: group, Slot: "m.call#room"}
					observedRoom := migrationroute.RoomEvidence{Room: observed.Room, Bot: bot, Caller: caller, Peer: observed.peer,
						Group: observed.Kind == "group", Slot: "m.call#room", DMGhosts: observed.Ghosts}
					if verifyErr != nil || migrationroute.ValidatePortalBinding(ctx, scope, ev, observedRoom, op.ghostForID) != nil {
						continue
					}
					advanceLegacyReview(op.reviewProgress, ghost, reviewBindingProved)
					hasSaved := slices.ContainsFunc(out.Routes[start:], func(route allowedRoute) bool { return route.Direction == direction })
					*op.review = append(*op.review, legacyReviewRoute{Login: login, Ghost: ghost, Room: room, Caller: caller, Peer: ev.Peer,
						Group: group, Direction: direction, SavedTrust: hasSaved})
					if len(*op.review) > 2048 {
						return issuePlan{}, approvalPlan{}, legacyPreparationStopped("the review exceeds the supported route inventory")
					}
				}
			}
		}
	}
	if op.preserveCurrentRestrictions {
		if op.review == nil || op.reviewProgress == nil {
			return issuePlan{}, approvalPlan{}, errConfig
		}
		for _, observed := range *op.review {
			// Never fail open when a currently callable route has no
			// original caller root. A pre-existing exact pin can still be
			// retained, but cannot authorize additional devices.
			if ownerAnchors[observed.Caller] == "" {
				if observed.SavedTrust {
					continue
				}
				return issuePlan{}, approvalPlan{}, legacyPreparationStopped("a callable portal has no previously anchored Matrix caller")
			}
			native := byGhost[observed.Ghost]
			if target, found := targets[observed.Ghost]; found {
				if target.Login != observed.Login {
					return issuePlan{}, approvalPlan{}, legacyPreparationStopped("the same ghost matches conflicting WhatsApp logins")
				}
			} else {
				master, e := op.masters(ctx, native)
				if e != nil || master == "" || native.Device == "" {
					return issuePlan{}, approvalPlan{}, legacyPreparationStopped("could not verify an original native identity master key")
				}
				targets[observed.Ghost] = issueTarget{Login: observed.Login, User: observed.Ghost, FallbackDevice: native.Device, ApprovedMaster: master}
			}
			out.OwnerCandidates = append(out.OwnerCandidates, allowedRoute{Login: observed.Login, Ghost: observed.Ghost,
				Room: observed.Room, User: observed.Caller, Bot: bot, Slot: "m.call#room",
				Provider: observed.Peer, Group: observed.Group, Direction: observed.Direction})
		}
		parts := make([]issueTarget, 0, len(targets))
		for _, target := range targets {
			parts = append(parts, target)
		}
		var e error
		base.PreservedNative, e = stageNativePartition(ctx, ready, parts, op.reviewProgress)
		if e != nil {
			return issuePlan{}, approvalPlan{}, legacyPreparationStopped("the native inventory includes an identity without a verified disposition")
		}
	}
	if (!op.preserveCurrentRestrictions && len(targets) != len(ready)) || len(out.Routes) == 0 || ctx.Err() != nil {
		return issuePlan{}, approvalPlan{}, &legacyPreparationProblem{stage: "coverage", ready: len(ready), matched: len(targets), routes: len(out.Routes), evidence: counts}
	}
	base.Profiles = make([]issueTarget, 0, len(targets))
	for _, p := range targets {
		base.Profiles = append(base.Profiles, p)
	}
	slices.SortFunc(base.Profiles, func(a, b issueTarget) int { return strings.Compare(a.User, b.User) })
	for key, master := range masters {
		out.Devices = append(out.Devices, approvalSeed{User: key[0], Device: key[1], Master: master})
	}
	slices.SortFunc(out.Devices, func(a, b approvalSeed) int {
		if a.User == b.User {
			return strings.Compare(a.Device, b.Device)
		}
		return strings.Compare(a.User, b.User)
	})
	return base, out, nil
}

// bootstrapLegacyPlans runs only in the tightly scoped legacy preparation
// container. It derives plans without issuing a device or writing to Matrix.
// Existing operator plans are never updated or mixed with discovery.
func bootstrapLegacyPlans(ctx context.Context, work migrationWorkflowPlan) error {
	cfgRoot := goConfigMount
	if ctx == nil || ctx.Err() != nil || !work.LegacyTrust || !work.Discover || os.Getenv("RTC_GO_PREPARATION_CONTAINER") != "1" ||
		work.Directory != cfgRoot || work.ProfilesFile != filepath.Join(cfgRoot, "profiles.json") ||
		work.ApprovalsFile != filepath.Join(cfgRoot, "approval-plan.json") || !absentFile(work.ProfilesFile) || !absentFile(work.ApprovalsFile) {
		return legacyPreparationStopped("invalid preparation container or plan")
	}
	homeserver, server := os.Getenv("RTC_NATIVE_MATRIX_HOMESERVER"), os.Getenv("RTC_NATIVE_MATRIX_SERVER")
	gid, gok := canonicalNumber(os.Getenv("RTC_EXPECTED_SOCKET_GID"))
	uid, uok := canonicalNumber(os.Getenv("RTC_EXPECTED_CONNECTOR_UID"))
	days, dok := canonicalNumber(os.Getenv("RTC_EXPECTED_REPLAY_RETENTION"))
	if homeserver == "" || server == "" || !gok || !uok || !dok || gid == 0 || uid == 0 || days == 0 || days > 3650 {
		return legacyPreparationStopped("required preparation settings are missing or invalid")
	}
	base := issuePlan{GoState: goStateMount, NativeState: nativeReadOnlyMount, Homeserver: homeserver, MatrixServer: server,
		FocusServer: server, Registration: prepRegistrationMount, Shadow: &shadowSettings{
			Socket: goSocketMount + "/worker.sock", SocketPolicy: &workeripc.LocalWorkerSocketPolicy{GroupID: gid, BridgeUID: uid},
			ReplayDir: replayMount, ReplayRetentionDays: uint16(days), ApprovalFile: filepath.Join(cfgRoot, "approvals.json"),
		}}
	identities := filepath.Join(base.NativeState, "identities")
	if privateDir(identities, false) != nil {
		return legacyPreparationStopped("the native identity directory is not private to the preparation user")
	}
	list, e := os.ReadDir(identities)
	if e != nil || len(list) > 4096 {
		return legacyPreparationStopped("the native identity directory cannot be enumerated")
	}
	ready := []legacyReadyPair{}
	for _, entry := range list {
		if entry.Type()&os.ModeSymlink != 0 {
			return legacyPreparationStopped("the native identity directory contains a symlink")
		}
		if !entry.IsDir() {
			continue
		}
		path := filepath.Join(identities, entry.Name(), "matrixrtc-ready-v1")
		if absentFile(path) {
			continue
		}
		raw, e := readPrivateFile(path, 16<<10)
		var row nativeReadyIdentity
		if e != nil || strictjson.Decode(raw, &row, true) != nil || len(ready) >= 128 {
			return legacyPreparationStopped("a native readiness receipt cannot be read or validated")
		}
		hash := sha256.Sum256([]byte(row.User))
		if hex.EncodeToString(hash[:]) != entry.Name() {
			return legacyPreparationStopped("a native readiness receipt does not match its directory")
		}
		ready = append(ready, legacyReadyPair{User: row.User, Device: row.Device})
	}
	config, e := readPrivateFile(legacyConfigMount, 256<<10)
	defer clear(config)
	if e != nil {
		return legacyPreparationStopped("the private bridge configuration could not be read")
	}
	bridgeCfg, e := parseLegacyBridgeConfig(config, base.MatrixServer)
	if e != nil {
		return legacyPreparationStopped("the existing bridge configuration layout is not supported")
	}
	db, e := openLegacyRouteDB(bridgeCfg)
	if e != nil {
		return legacyPreparationStopped("the existing bridge database could not be opened read-only")
	}
	defer db.Close()
	body, e := readPrivateFile(base.Registration, 128<<10)
	defer clear(body)
	if e != nil {
		return legacyPreparationStopped("the private appservice registration could not be read")
	}
	reg, e := parseAppserviceRegistration(body)
	if e != nil {
		return legacyPreparationStopped("the existing appservice registration format is not supported")
	}
	bot, namespace, e := legacyBotNamespace(bridgeCfg, reg, server)
	if e != nil {
		return legacyPreparationStopped("the existing appservice namespace could not be verified")
	}
	formatter, e := exactLegacyGhostFormatter(bridgeCfg.AppService.UsernameTemplate, server, namespace)
	if e != nil {
		return legacyPreparationStopped("the existing appservice ghost template is not supported")
	}
	auth, e := (initialProvisionPlan{Homeserver: homeserver, FocusServer: server}).auth(reg.Token, nil)
	if e != nil {
		return legacyPreparationStopped("the Matrix homeserver address could not be used for safe discovery")
	}
	reader, e := auth.OpenAppservicePortalReader(ctx, bot)
	if e != nil {
		return legacyPreparationStopped("the existing appservice bot could not be verified for read-only discovery")
	}
	pass, e := readPrivateFile(legacyPassMount, 4096)
	defer clear(pass)
	if e != nil || len(bytes.TrimSpace(pass)) == 0 {
		return legacyPreparationStopped("the native store passphrase could not be read")
	}
	secret := bytes.TrimSpace(pass)
	ops := legacyInventoryOps{db: db, matrix: reader, ghostForID: formatter,
		masters: func(ctx context.Context, pair legacyReadyPair) (string, error) {
			store, snap, e := openLegacyTrustSnapshot(base.GoState, base.NativeState, pair.User, pair.Device)
			if e != nil {
				return "", e
			}
			defer store.Close()
			value, e := trust.LegacyOwnProfileMaster(ctx, store, secret, pair.User, pair.Device)
			next, readErr := inspectLegacyTrustSnapshot(base.GoState, base.NativeState, pair.User, pair.Device)
			if e != nil || readErr != nil || snap != next {
				return "", errConfig
			}
			return value, nil
		},
		deviceIDs: func(ctx context.Context, pair legacyReadyPair, caller string) ([]string, error) {
			store, snap, e := openLegacyTrustSnapshot(base.GoState, base.NativeState, pair.User, pair.Device)
			if e != nil {
				return nil, e
			}
			defer store.Close()
			value, e := trust.LegacyPublicDeviceIDs(ctx, store, secret, caller)
			next, readErr := inspectLegacyTrustSnapshot(base.GoState, base.NativeState, pair.User, pair.Device)
			if e != nil || readErr != nil || snap != next {
				return nil, errConfig
			}
			return value, nil
		},
		pins: func(ctx context.Context, pair legacyReadyPair, caller, device string) (trust.LegacyPin, error) {
			store, snap, e := openLegacyTrustSnapshot(base.GoState, base.NativeState, pair.User, pair.Device)
			if e != nil {
				return trust.LegacyPin{}, e
			}
			defer store.Close()
			value, e := trust.ReadLegacyPublicPin(ctx, store, secret, pair.User, caller, device)
			next, readErr := inspectLegacyTrustSnapshot(base.GoState, base.NativeState, pair.User, pair.Device)
			if readErr != nil || snap != next {
				return trust.LegacyPin{}, errConfig
			}
			return value, e
		},
	}
	wantsReview := os.Getenv("RTC_LEGACY_WRITE_ROUTE_REVIEW") == "1"
	var routes []legacyReviewRoute
	ops.preserveCurrentRestrictions = work.PreserveCurrentRestrictions
	if ops.preserveCurrentRestrictions {
		ops.review = &routes
		ops.reviewProgress = map[string]legacyReviewProgress{}
	}
	if wantsReview {
		if os.Getenv("RTC_LEGACY_DISCOVERY_READ_ONLY") != "1" || ops.preserveCurrentRestrictions {
			return legacyPreparationStopped("a route review cannot run during credential issuance")
		}
		ops.review = &routes
		ops.reviewProgress = map[string]legacyReviewProgress{}
	}
	profiles, approval, e := discoverLegacyPlans(ctx, base, ready, bot, namespace, ops)
	if wantsReview {
		if e != nil {
			var issue *legacyPreparationProblem
			if !errors.As(e, &issue) || issue.stage != "coverage" {
				return e
			}
		}
		return writeLegacyRouteReview(cfgRoot, ready, routes, ops.reviewProgress)
	}
	if e != nil {
		return e
	}
	if os.Getenv("RTC_LEGACY_DISCOVERY_READ_ONLY") == "1" {
		_, e = fmt.Fprintf(os.Stdout, "Legacy discovery verified %d native identities and %d routes. No plans or devices were created.\n", len(profiles.Profiles), len(approval.Routes))
		return e
	}
	first, e := json.Marshal(profiles)
	if e != nil {
		return e
	}
	second, e := json.Marshal(approval)
	if e != nil {
		return e
	}
	// The pair is never silently repaired if another process writes a
	// different plan. The installer holds the surrounding preparation lock.
	if e = durablePrivateCreate(work.ProfilesFile, first); e != nil {
		return e
	}
	return durablePrivateCreate(work.ApprovalsFile, second)
}

func maybeDiscoverLegacyPlans(ctx context.Context, path string) error {
	raw, e := readPrivateFile(path, 32<<10)
	if e != nil {
		return e
	}
	var job migrationWorkflowPlan
	if strictjson.Decode(raw, &job, true) != nil {
		return errConfig
	}
	if !job.Discover {
		return nil
	}
	if !job.LegacyTrust || os.Getenv("RTC_GO_PREPARATION_CONTAINER") != "1" ||
		path != filepath.Join(goConfigMount, "migration-plan.json") || job.Directory != goConfigMount ||
		job.ProfilesFile != filepath.Join(goConfigMount, "profiles.json") || job.ApprovalsFile != filepath.Join(goConfigMount, "approval-plan.json") {
		return errConfig
	}
	lock, e := openSwitchLock(filepath.Join(goConfigMount, ".legacy-discovery.lock"))
	if e != nil {
		return e
	}
	defer lock.Close()
	profiles, approvals := absentFile(job.ProfilesFile), absentFile(job.ApprovalsFile)
	if !profiles && !approvals {
		return nil
	}
	if profiles != approvals {
		return errConfig
	}
	return bootstrapLegacyPlans(ctx, job)
}
