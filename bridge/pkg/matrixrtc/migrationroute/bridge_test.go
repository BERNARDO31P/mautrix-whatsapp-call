package migrationroute

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

func bridgeFixture(t *testing.T) (*sql.DB, *sql.DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "bridge.db")
	write, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { write.Close() })
	// Projection of the pinned bridgev2 portal, user_login and user_portal
	// tables. In particular two namespaces may have the same user/login.
	const fixture = `
	CREATE TABLE portal(bridge_id TEXT,id TEXT,receiver TEXT,mxid TEXT,room_type TEXT,other_user_id TEXT,user_blocked BOOLEAN);
	CREATE TABLE user_login(bridge_id TEXT,id TEXT,user_mxid TEXT,metadata TEXT);
	CREATE TABLE user_portal(bridge_id TEXT,user_mxid TEXT,login_id TEXT,portal_id TEXT,portal_receiver TEXT);
	INSERT INTO user_login VALUES
		('','primary','@caller:example.invalid','synthetic-not-read'),
		('','alt','@caller:example.invalid','synthetic-not-read'),
		('foreign','primary','@caller:example.invalid','synthetic-not-read'),
		('','other','@other:example.invalid','synthetic-not-read');
	INSERT INTO portal VALUES
		('','123@s.whatsapp.net','primary','!dm:example.invalid','dm','123',false),
		('','111@g.us','','!group:example.invalid','',NULL,false),
		('','119@s.whatsapp.net','','!shared-dm:example.invalid','dm','119',false),
		('','120@s.whatsapp.net','primary','!blocked:example.invalid','dm','120',true),
		('','121@s.whatsapp.net','primary','!no-ghost:example.invalid','dm',NULL,false),
		('foreign','456@g.us','','!foreign:example.invalid','',NULL,false);
	INSERT INTO user_portal VALUES
		('','@caller:example.invalid','primary','111@g.us',''),
		('foreign','@caller:example.invalid','primary','111@g.us',''),
		('','@caller:example.invalid','alt','111@g.us','old-receiver'),
		('','@other:example.invalid','other','111@g.us','old-receiver');`
	if _, err = write.Exec(fixture); err != nil {
		t.Fatal(err)
	}
	dsn := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}
	read, err := sql.Open("sqlite3", dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { read.Close() })
	return read, write, path
}

func TestReadOnlyLegacyBridgeEvidenceRequiresExactOwnership(t *testing.T) {
	db, write, path := bridgeFixture(t)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	base := Selector{Room: "!dm:example.invalid", Login: "primary", Caller: "@caller:example.invalid", Direction: "outgoing"}
	for _, tc := range []struct {
		name, room, login, user, direction, peer string
		group                                    bool
	}{
		{"exact direct", base.Room, base.Login, base.Caller, base.Direction, "123@s.whatsapp.net", false},
		{"exact shared group", "!group:example.invalid", base.Login, base.Caller, base.Direction, "111@g.us", true},
		{"wrong login", base.Room, "alt", base.Caller, base.Direction, "", false},
		{"wrong owner", base.Room, base.Login, "@other:example.invalid", base.Direction, "", false},
		{"direct never shared", "!shared-dm:example.invalid", base.Login, base.Caller, base.Direction, "", false},
		{"blocked direct", "!blocked:example.invalid", base.Login, base.Caller, base.Direction, "", false},
		{"missing ghost id", "!no-ghost:example.invalid", base.Login, base.Caller, base.Direction, "", false},
		{"wrong group portal receiver", "!group:example.invalid", "alt", base.Caller, "incoming", "", false},
		{"wrong bridge", "!foreign:example.invalid", base.Login, base.Caller, "incoming", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := Selector{Room: tc.room, Login: tc.login, Caller: tc.user, Direction: tc.direction}
			got, err := ReadBridgeEvidence(ctx, db, want)
			if tc.peer == "" {
				if !errors.Is(err, ErrRouteEvidence) || got != (BridgeEvidence{}) {
					t.Fatal("accepted inexact route", err)
				}
			} else if err != nil || got.Peer != tc.peer || got.Group != tc.group || got.Selector != want {
				t.Fatal("missed exact route", err)
			}
		})
	}
	after, err := os.ReadFile(path)
	if err != nil || string(after) != string(before) {
		t.Fatal("query changed SQLite database", err)
	}
	if _, err = write.Exec(`INSERT INTO user_portal VALUES ('','@caller:example.invalid','alt','111@g.us','')`); err != nil {
		t.Fatal(err)
	}
	base.Room = "!group:example.invalid"
	if _, err = ReadBridgeEvidence(ctx, db, base); !errors.Is(err, ErrRouteEvidence) {
		t.Fatal("guessed a currently online login for shared room", err)
	}
	base.Direction = "incoming"
	if _, err = ReadBridgeEvidence(ctx, db, base); err != nil {
		t.Fatal("incoming exact association was lost", err)
	}
	if _, err = write.Exec(`INSERT INTO portal VALUES ('','991@g.us','','!group:example.invalid','',NULL,false)`); err != nil {
		t.Fatal(err)
	}
	if _, err = ReadBridgeEvidence(ctx, db, base); !errors.Is(err, ErrRouteEvidence) {
		t.Fatal("accepted two portals for the same room", err)
	}
}

func TestCandidateLoginsReadsOnlyOwnedAndAssociatedLogins(t *testing.T) {
	db, w, _ := bridgeFixture(t)
	ctx := context.Background()
	caller := "@caller:example.invalid"
	for _, tc := range []struct{ room, caller, expected string }{
		{"!dm:example.invalid", caller, "primary"},
		{"!group:example.invalid", caller, "primary"},
		{"!dm:example.invalid", "@other:example.invalid", ""},
		{"!blocked:example.invalid", caller, ""},
		{"!shared-dm:example.invalid", caller, ""},
		{"!foreign:example.invalid", caller, ""},
	} {
		got, e := CandidateLogins(ctx, db, "", tc.room, tc.caller)
		if e != nil || strings.Join(got, ",") != tc.expected {
			t.Fatal("unexpected DB ownership candidates", e)
		}
	}
	_, e := w.Exec(`INSERT INTO user_portal VALUES ('','@caller:example.invalid','alt','111@g.us','')`)
	if e != nil {
		t.Fatal(e)
	}
	got, e := CandidateLogins(ctx, db, "", "!group:example.invalid", caller)
	if e != nil || strings.Join(got, ",") != "alt,primary" {
		t.Fatal("shared room silently selected one account", e)
	}
}
