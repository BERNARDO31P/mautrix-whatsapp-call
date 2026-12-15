//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import "testing"

func TestLegacyMigrationInputAdaptersRejectBroaderSources(t *testing.T) {
	good := []byte(`homeserver:
  domain: example.invalid
appservice:
  username_template: "whatsapp_{{.}}"
database:
  type: postgres
  uri: postgres://fixture-user:fixture-password@pg.example.invalid/bridge?sslmode=require
`)
	cfg, e := parseLegacyBridgeConfig(good, "example.invalid")
	if e != nil {
		t.Fatal(e)
	}
	db, e := openLegacyRouteDB(cfg)
	if e != nil {
		t.Fatal("safe PostgreSQL URL not accepted", e)
	}
	db.Close() // No database is contacted.
	if _, e = parseLegacyBridgeConfig(good, "foreign.invalid"); e == nil {
		t.Fatal("accepted a different homeserver")
	}
	if _, e = parseLegacyBridgeConfig(append(good, []byte("database: {}\\n")...), "example.invalid"); e == nil {
		t.Fatal("accepted duplicate db configuration")
	}
	for _, bad := range []string{
		"postgres://a:b@pg.example.invalid/bridge?options=-c%20default_transaction_read_only%3Doff",
		"postgres://a:b@pg.example.invalid/bridge?service=foreign",
		"file:/data/bridge.db",
	} {
		cfg.Database.URI = bad
		if db, e := openLegacyRouteDB(cfg); e == nil {
			db.Close()
			t.Fatal("writable override or wrong protocol was accepted")
		}
	}
	allow := func(user string) bool { return user == "@whatsapp_123:example.invalid" }
	ghost, e := exactLegacyGhostFormatter(cfg.AppService.UsernameTemplate, "example.invalid", allow)
	if e != nil {
		t.Fatal(e)
	}
	if got, ok := ghost("123"); !ok || got != "@whatsapp_123:example.invalid" {
		t.Fatal("could not reproduce the original ghost")
	}
	if _, ok := ghost("foreign"); ok {
		t.Fatal("generated an unowned Matrix user")
	}
	if _, e = exactLegacyGhostFormatter("{{print .}}", "example.invalid", allow); e == nil {
		t.Fatal("executed an unsupported legacy template")
	}
}

func TestLegacyDiscoveryUsesConfiguredBridgeBotNotRandomRegistrationSender(t *testing.T) {
	var cfg legacyBridgeConfig
	reg, err := parseAppserviceRegistration([]byte(`id: whatsapp
as_token: fixture-token
sender_localpart: randomtechnicalsender
namespaces:
  users:
    - exclusive: true
      regex: '^@whatsappbot:example\.invalid$'
    - exclusive: true
      regex: '^@whatsapp_.*:example\.invalid$'
    - exclusive: false
      regex: '^@someone:example\.invalid$'
`))
	if err != nil {
		t.Fatal(err)
	}
	const server = "example.invalid"
	cfg.AppService.Bot.Username = "whatsappbot"
	bot, scope, err := legacyBotNamespace(cfg, reg, server)
	if err != nil || bot != "@whatsappbot:example.invalid" || scope(bot) ||
		scope("@randomtechnicalsender:example.invalid") || !scope("@whatsapp_123:example.invalid") {
		t.Fatal("failed to authenticate only the configured, registered bot")
	}
	for _, name := range []string{"someone", "unknown", "whatsappbot:foreign.invalid", "whatsappbot\n"} {
		cfg.AppService.Bot.Username = name
		if _, _, err := legacyBotNamespace(cfg, reg, server); err == nil {
			t.Fatal("accepted a bot outside the exclusive registration")
		}
	}
	cfg.AppService.Bot.Username = ""
	if bot, _, err := legacyBotNamespace(cfg, reg, server); bot != "@randomtechnicalsender:example.invalid" || err != nil {
		t.Fatal("legacy fallback no longer works for a missing configured bot")
	}
}
