//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"

	_ "github.com/lib/pq"
	"gopkg.in/yaml.v3"
	"maunium.net/go/mautrix/id"
)

const (
	legacyConfigMount = "/run/secrets/mautrix-whatsapp-config.yaml"
	legacyPassMount   = "/run/secrets/matrixrtc_store_passphrase"
	legacyDataMount   = "/run/matrixrtc-native/bridge-data"
)

type legacyBridgeConfig struct {
	Database struct {
		Type string `yaml:"type"`
		URI  string `yaml:"uri"`
	} `yaml:"database"`
	Homeserver struct {
		Domain string `yaml:"domain"`
	} `yaml:"homeserver"`
	AppService struct {
		UsernameTemplate string `yaml:"username_template"`
		Bot              struct {
			Username string `yaml:"username"`
		} `yaml:"bot"`
	} `yaml:"appservice"`
}

func parseLegacyBridgeConfig(raw []byte, server string) (legacyBridgeConfig, error) {
	var cfg legacyBridgeConfig
	var tree, extra yaml.Node
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	spent := 0
	if len(raw) == 0 || len(raw) > 256<<10 || dec.Decode(&tree) != nil || !noAppserviceYAMLAliases(&tree, 0, &spent) ||
		!errors.Is(dec.Decode(&extra), io.EOF) || tree.Decode(&cfg) != nil ||
		cfg.Homeserver.Domain != server || cfg.Database.URI == "" {
		return legacyBridgeConfig{}, errConfig
	}
	return cfg, nil
}

// The Synapse registration's sender can be a random technical account.
// Use the same explicitly configured bot as the old bridge/provisioner. A
// different bot must be inside an exclusive namespace in that registration.
func legacyBotNamespace(cfg legacyBridgeConfig, reg appserviceRegistration, server string) (string, func(string) bool, error) {
	sender, scope, e := eligibleNamespace(reg, server)
	if e != nil {
		return "", nil, e
	}
	localpart := cfg.AppService.Bot.Username
	if localpart == "" {
		return sender, scope, nil
	}
	if strings.ContainsAny(localpart, "@:/") || len(localpart) > 255 {
		return "", nil, errConfig
	}
	bot := "@" + localpart + ":" + server
	if !isLocalMatrixUser(bot, server) || (bot != sender && !scope(bot)) {
		return "", nil, errConfig
	}
	return bot, func(user string) bool { return user != bot && scope(user) }, nil
}

// The bridge username template is not extended with new capabilities
// during migration. The ordinary one-placeholder form can be reproduced
// without evaluating arbitrary Go templates over data from the bridge DB.
func exactLegacyGhostFormatter(src, server string, belongs func(string) bool) (func(string) (string, bool), error) {
	start, end, ok := strings.Cut(src, "{{.}}")
	valid := func(s string) bool {
		return !strings.ContainsFunc(s, func(r rune) bool {
			return (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '_' && r != '-' && r != '.' && r != '=' && r != '/'
		})
	}
	if !ok || len(src) > 128 || !valid(start) || !valid(end) || belongs == nil {
		return nil, errConfig
	}
	return func(key string) (string, bool) {
		if key == "" || len(key) > 256 {
			return "", false
		}
		out := id.NewUserID(start+id.EncodeUserLocalpart(key)+end, server).String()
		return out, len(out) <= 512 && belongs(out)
	}, nil
}

// Open only a read-only connection from the original private bridge config.
// PostgreSQL passwords and raw diagnostics never leave the prep process.
func openLegacyRouteDB(cfg legacyBridgeConfig) (*sql.DB, error) {
	u, e := url.Parse(cfg.Database.URI)
	if e != nil || u.Fragment != "" {
		return nil, errConfig
	}
	var driver string
	switch cfg.Database.Type {
	case "postgres", "postgresql":
		if (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Host == "" || u.Path == "" || u.Opaque != "" {
			return nil, errConfig
		}
		q, e := url.ParseQuery(u.RawQuery)
		if e != nil || q.Get("service") != "" || q.Get("options") != "" {
			return nil, errConfig
		}
		q.Set("default_transaction_read_only", "on")
		q.Set("connect_timeout", "4")
		q.Set("statement_timeout", "3000")
		u.RawQuery = q.Encode()
		driver = "postgres"
	case "sqlite3", "sqlite3-fk-wal":
		// The prep container sees only the original /data mount, read-only
		// and under its private mount name. Never accept another file or URI.
		rel := u.Path
		if u.Scheme == "file" && u.Opaque != "" && rel == "" {
			rel = u.Opaque
		}
		if (u.Scheme != "" && u.Scheme != "file") || u.Host != "" || u.User != nil || u.RawPath != "" ||
			rel == "" || filepath.Clean(rel) != rel || strings.ContainsAny(rel, "%;?#\\") {
			return nil, errConfig
		}
		if filepath.IsAbs(rel) {
			if !strings.HasPrefix(rel, "/data/") {
				return nil, errConfig
			}
			rel = strings.TrimPrefix(rel, "/data/")
		}
		if rel == "." || rel == ".." || strings.HasPrefix(rel, "../") {
			return nil, errConfig
		}
		path := filepath.Join(legacyDataMount, rel)
		if privateSafePath(path, false) != nil {
			return nil, errConfig
		}
		u = &url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro&_query_only=1&_busy_timeout=900"}
		driver = "sqlite3"
	default:
		return nil, errConfig
	}
	db, e := sql.Open(driver, u.String())
	if e != nil {
		return nil, errConfig
	}
	db.SetMaxOpenConns(1)
	return db, nil
}

func newLegacyMigrationPolicy(ctx context.Context, c config, queryAs deviceConfig, reviewed issuePlan, plan approvalPlan, transport http.RoundTripper) ([]byte, error) {
	if ctx == nil || ctx.Err() != nil || len(plan.CallLinks) != 0 || len(plan.GroupPublishers) != 0 {
		return nil, errConfig
	}
	data, e := readPrivateFile(legacyConfigMount, 256<<10)
	defer clear(data)
	if e != nil {
		return nil, errConfig
	}
	legacy, e := parseLegacyBridgeConfig(data, reviewed.MatrixServer)
	if e != nil {
		return nil, e
	}
	db, e := openLegacyRouteDB(legacy)
	if e != nil {
		return nil, e
	}
	defer db.Close()
	regBody, e := readPrivateFile(reviewed.Registration, 128<<10)
	defer clear(regBody)
	if e != nil {
		return nil, errConfig
	}
	reg, e := parseAppserviceRegistration(regBody)
	if e != nil {
		return nil, errConfig
	}
	bot, scope, e := legacyBotNamespace(legacy, reg, reviewed.MatrixServer)
	if e != nil {
		return nil, errConfig
	}
	formatter, e := exactLegacyGhostFormatter(legacy.AppService.UsernameTemplate, reviewed.MatrixServer, scope)
	if e != nil {
		return nil, errConfig
	}
	auth, e := (initialProvisionPlan{Homeserver: reviewed.Homeserver, FocusServer: reviewed.FocusServer}).auth(reg.Token, transport)
	if e != nil {
		return nil, errConfig
	}
	reader, e := auth.OpenAppservicePortalReader(ctx, bot)
	if e != nil {
		return nil, errConfig
	}
	pass, e := readPrivateFile(legacyPassMount, 4096)
	defer clear(pass)
	if e != nil || len(bytes.TrimSpace(pass)) == 0 {
		return nil, errConfig
	}
	return withApprovedDeviceQuery(ctx, c, queryAs, func(query exactDeviceQuery) ([]byte, error) {
		proofs, witnesses, e := collectLegacyRouteEvidenceMode(ctx, c, reviewed, "", bot, scope, formatter, db, reader.RoomState, query,
			bytes.TrimSpace(pass), plan.Routes, len(plan.OwnerCandidates) != 0)
		if e != nil {
			return nil, e
		}
		policy, e := compileMigratedRoutePolicy(c, plan.Revision, proofs)
		if e != nil {
			return nil, e
		}
		if len(plan.OwnerCandidates) != 0 {
			portals, err := collectLegacyOwnerPortals(ctx, c, plan.OwnerCandidates, "", bot, scope, formatter, db, reader.RoomState)
			if err != nil {
				return nil, err
			}
			policy, e = compileLegacyOwnerRoutes(ctx, c, policy, proofs, portals)
			if e != nil {
				return nil, e
			}
		}
		receipt, e := json.Marshal(witnesses)
		if e != nil || len(receipt) > 4<<20 {
			return nil, errConfig
		}
		if e = storeApprovalsWithoutChange(filepath.Join(filepath.Dir(c.ApprovalFile), legacyTrustWitnessName), receipt); e != nil {
			return nil, e
		}
		return policy, nil
	})
}
