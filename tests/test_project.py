"""Offline regression fixtures. No Matrix, WhatsApp or Docker service is used."""
import contextlib
import hashlib
import io
import json
import shutil
import stat
import sqlite3
import struct
from zipfile import ZipFile, ZipInfo
import os
from pathlib import Path
import runpy
import subprocess
import sys
import time
from tempfile import TemporaryDirectory
import unittest
from unittest import mock

ROOT=Path(__file__).resolve().parents[1]
DEPLOY=ROOT/"deployment/mautrix-whatsapp-call"
sys.dont_write_bytecode=True
sys.path[:0]=[str(DEPLOY),str(DEPLOY/"worker")]
import yaml
import config_files

configure = runpy.run_path(str(DEPLOY / "configure-bridge.py"))["update_config"]
merge = runpy.run_path(str(DEPLOY / "merge-synapse.py"))["merge"]


class ProjectRegression(unittest.TestCase):

    def test_history_notification_queue_order_and_scoped_deletion(self):
        source = (ROOT / "bridge/pkg/connector/wadb/hsnotif.go").read_text()
        next_query = source.split("getNextHSNotificationQuery = `", 1)[1].split("`", 1)[0]
        delete_query = source.split("deleteHSNotificationQuery = `", 1)[1].split("`", 1)[0]
        with contextlib.closing(sqlite3.connect(":memory:")) as db:
            db.executescript("""
                CREATE TABLE whatsapp_history_sync_notification (
                    rowid INTEGER PRIMARY KEY, bridge_id TEXT, user_login_id TEXT, data BLOB
                );
                CREATE INDEX notification_reverse ON whatsapp_history_sync_notification
                    (bridge_id, user_login_id, rowid DESC);
                INSERT INTO whatsapp_history_sync_notification VALUES
                    (1, 'bridge-a', 'login-a', X'01'),
                    (2, 'bridge-a', 'login-b', X'02'),
                    (3, 'bridge-b', 'login-a', X'03'),
                    (4, 'bridge-a', 'login-a', X'04');
            """)
            self.assertEqual(db.execute(next_query, {"1": "bridge-a", "2": "login-a"}).fetchall(), [(1, b"\x01")])
            self.assertEqual(db.execute(delete_query, {"1": 1, "2": "bridge-b", "3": "login-a"}).rowcount, 0)
            self.assertEqual(db.execute(delete_query, {"1": 1, "2": "bridge-a", "3": "login-b"}).rowcount, 0)
            self.assertEqual(db.execute(delete_query, {"1": 1, "2": "bridge-a", "3": "login-a"}).rowcount, 1)
            self.assertEqual(db.execute(next_query, {"1": "bridge-a", "2": "login-a"}).fetchall(), [(4, b"\x04")])


    def test_sqlite_history_sender_upgrade_preserves_message_ids(self):
        upgrades = ROOT / "bridge/pkg/connector/wadb/upgrades"
        with contextlib.closing(sqlite3.connect(":memory:")) as db:
            db.executescript("""
                CREATE TABLE whatsapp_history_sync_message (
                    bridge_id TEXT, user_login_id TEXT, chat_jid TEXT,
                    message_id TEXT, timestamp BIGINT, data BLOB, inserted_time BIGINT,
                    PRIMARY KEY (bridge_id, user_login_id, chat_jid, message_id)
                );
                INSERT INTO whatsapp_history_sync_message VALUES
                    ('bridge', 'login', 'chat', 'id-a', 1, X'01', 3),
                    ('bridge', 'login', 'chat', 'id-b', 2, X'02', 4);
            """)
            db.executescript((upgrades / "02-history-sync-message-sender.sqlite.sql").read_text())
            self.assertEqual(db.execute("""
                SELECT sender_jid, message_id, timestamp, data, inserted_time
                FROM whatsapp_history_sync_message ORDER BY message_id
            """).fetchall(), [("", "id-a", 1, b"\x01", 3), ("", "id-b", 2, b"\x02", 4)])


    def test_history_paging_and_acknowledgement_use_exact_row_identity(self):
        source = (ROOT / "bridge/pkg/connector/wadb/message.go").read_text()
        query = source.split("getHistorySyncMessagesBetweenQueryTemplate = `", 1)[1].split("`", 1)[0]
        delete = source.split("deleteAcknowledgedHistorySyncMessageQuery = `", 1)[1].split("`", 1)[0]
        with contextlib.closing(sqlite3.connect(":memory:")) as db:
            db.executescript("""
                CREATE TABLE whatsapp_history_sync_message (
                    bridge_id TEXT,user_login_id TEXT,chat_jid TEXT,sender_jid TEXT,message_id TEXT,
                    timestamp BIGINT,inserted_time BIGINT,data BLOB,
                    PRIMARY KEY(bridge_id,user_login_id,chat_jid,sender_jid,message_id));
                INSERT INTO whatsapp_history_sync_message VALUES
                    ('a','login','chat','two','b',42,7,X'01'),
                    ('a','login','chat','two','a',42,7,X'02'),
                    ('a','login','chat','one','c',42,7,X'03'),
                    ('a','other-login','chat','two','b',42,7,X'01');
            """)
            args = ("a", "login", "chat")

            def params(*values):
                # Preserve the SQL's numbered parameters on Python 3.14+.
                return {str(index): value for index, value in enumerate(args + values, start=1)}

            page = db.execute(query % (" AND timestamp <= $4", "LIMIT 2"), params(42)).fetchall()
            self.assertEqual([(a,b) for a,b,*_ in page], [("two","b"),("two","a")])
            next_page = db.execute(query % (" AND (timestamp,sender_jid,message_id) < ($4,$5,$6)", "LIMIT 2"),
                                   params(page[-1][2], page[-1][0], page[-1][1])).fetchall()
            self.assertEqual([(a,b) for a,b,*_ in next_page], [("one","c")])
            db.execute("INSERT INTO whatsapp_history_sync_message VALUES ('a','login','chat','one','late',42,7,X'04')")
            db.execute("UPDATE whatsapp_history_sync_message SET data=X'ea' WHERE user_login_id='login' AND message_id='a'")
            for row in page:
                db.execute(delete, params(*row))
            self.assertEqual(db.execute("""
                SELECT user_login_id,message_id,hex(data)
                FROM whatsapp_history_sync_message ORDER BY user_login_id,message_id
            """).fetchall(), [("login","a","EA"),("login","c","03"),("login","late","04"),("other-login","b","01")])


    def test_media_retry_migration_matches_full_portal_and_event_scope(self):
        upgrades = ROOT / "bridge/pkg/connector/wadb/upgrades"
        migration = (upgrades / "03-media-backfill-request-pkey.sql").read_text()
        migration = "\n".join(line for line in migration.splitlines()
                              if not (line.startswith("ALTER TABLE") and
                                      (" CONSTRAINT " in line)))
        for mode in ("valid", "missing", "duplicate"):
            with self.subTest(mode=mode), contextlib.closing(sqlite3.connect(":memory:")) as db:
                db.executescript("""
                    PRAGMA foreign_keys = ON;
                    CREATE TABLE user_login (bridge_id TEXT, id TEXT, PRIMARY KEY (bridge_id, id));
                    CREATE TABLE portal (bridge_id TEXT,id TEXT,receiver TEXT,PRIMARY KEY (bridge_id,id,receiver));
                    CREATE TABLE message (bridge_id TEXT,id TEXT,part_id TEXT,mxid TEXT,room_id TEXT,room_receiver TEXT,
                        UNIQUE (bridge_id,mxid), UNIQUE (bridge_id,room_receiver,id,part_id));
                    CREATE TABLE whatsapp_media_backfill_request (
                        bridge_id TEXT,user_login_id TEXT,event_id TEXT,portal_id TEXT,portal_receiver TEXT,
                        media_key bytea,status INTEGER,error TEXT,
                        PRIMARY KEY (bridge_id,user_login_id,event_id));
                    INSERT INTO user_login VALUES ('a','login'),('b','login');
                    INSERT INTO portal VALUES ('a','portal','receiver'),('b','portal','receiver');
                    INSERT INTO message VALUES ('a','a-part','photo','$event','portal','receiver'),
                        ('b','b-part','photo','$event','portal','receiver'),
                        ('a','a-part','caption','$part','portal','receiver');
                    INSERT INTO whatsapp_media_backfill_request VALUES
                        ('a','login','$event','portal','receiver',X'01',0,''),
                        ('b','login','$event','portal','receiver',X'02',2,'fixture-error');
                """)
                if mode != "valid":
                    db.execute("INSERT INTO whatsapp_media_backfill_request VALUES "
                               "('a','login',?,'portal','receiver',X'03',0,'')",
                               ("$missing" if mode == "missing" else "$part",))
                before = db.execute("SELECT * FROM whatsapp_media_backfill_request ORDER BY bridge_id,event_id").fetchall()
                db.commit()
                if mode != "valid":
                    with self.assertRaisesRegex(sqlite3.IntegrityError, "invalid_count = 0"):
                        db.executescript("BEGIN;\n" + migration + "\nCOMMIT;")
                    db.rollback()
                    self.assertEqual(db.execute("SELECT * FROM whatsapp_media_backfill_request ORDER BY bridge_id,event_id").fetchall(), before)
                    continue
                db.executescript("BEGIN;\n" + migration + "\nCOMMIT;")
                self.assertEqual(db.execute(
                    "SELECT bridge_id,message_id,_part_id,media_key,status,error "
                    "FROM whatsapp_media_backfill_request ORDER BY bridge_id").fetchall(),
                    [("a","a-part","photo",b"\x01",0,""),
                     ("b","b-part","photo",b"\x02",2,"fixture-error")])
                self.assertEqual(db.execute("PRAGMA foreign_key_check").fetchall(), [])


    def test_history_lid_upgrade_merges_messages_without_crossing_owner_scope(self):
        migration = (ROOT / "bridge/pkg/connector/wadb/upgrades/10-history-sync-conversation-to-lid.sql").read_text()
        for contradictory in (False, True):
            with self.subTest(contradictory=contradictory), contextlib.closing(sqlite3.connect(":memory:")) as db:
                db.executescript("""
                    PRAGMA foreign_keys=ON;
                    CREATE TABLE whatsapp_history_sync_conversation (
                        bridge_id TEXT, user_login_id TEXT, chat_jid TEXT,
                        last_message_timestamp BIGINT, archived BOOLEAN, pinned BOOLEAN, mute_end_time BIGINT,
                        end_of_history_transfer_type INTEGER, ephemeral_expiration INTEGER,
                        ephemeral_setting_timestamp BIGINT, marked_as_unread BOOLEAN,
                        unread_count INTEGER, synced_login_ts BIGINT,
                        PRIMARY KEY (bridge_id, user_login_id, chat_jid));
                    CREATE TABLE whatsapp_history_sync_message (
                        bridge_id TEXT, user_login_id TEXT, chat_jid TEXT, sender_jid TEXT, message_id TEXT,
                        timestamp BIGINT, data BLOB, inserted_time BIGINT,
                        PRIMARY KEY (bridge_id,user_login_id,chat_jid,sender_jid,message_id),
                        FOREIGN KEY (bridge_id,user_login_id,chat_jid) REFERENCES
                            whatsapp_history_sync_conversation ON UPDATE CASCADE ON DELETE CASCADE);
                    CREATE TABLE whatsmeow_lid_map (pn TEXT PRIMARY KEY, lid TEXT UNIQUE);
                    CREATE TABLE portal (id TEXT, mxid TEXT, room_type TEXT);
                    INSERT INTO portal VALUES ('999@s.whatsapp.net','','');
                    INSERT INTO whatsmeow_lid_map VALUES ('123','456'),('555','666');
                    INSERT INTO whatsapp_history_sync_conversation
                        (bridge_id,user_login_id,chat_jid,last_message_timestamp,archived,pinned,synced_login_ts)
                        VALUES ('a','one','123@s.whatsapp.net',50,true,true,5),
                               ('a','one','456@lid',100,false,NULL,2),
                               ('a','two','456@lid',200,false,false,1),
                               ('b','one','456@lid',300,false,false,1),
                               ('a','one','555@s.whatsapp.net',20,false,false,3);
                    INSERT INTO whatsapp_history_sync_message VALUES
                        ('a','one','123@s.whatsapp.net','sender','only-pn',1,X'01',3),
                        ('a','one','456@lid','sender','only-lid',2,X'02',4),
                        ('a','one','123@s.whatsapp.net','sender','same',3,X'03',5),
                        ('a','one','456@lid','sender','same',3,X'03',4),
                        ('a','two','456@lid','sender','other-login',4,X'04',7),
                        ('b','one','456@lid','sender','other-bridge',4,X'05',7),
                        ('a','one','555@s.whatsapp.net','sender','mapped-only',4,X'06',7);
                """)
                if contradictory:
                    db.execute("UPDATE whatsapp_history_sync_message SET data=X'09' WHERE message_id='same' AND chat_jid='456@lid'")
                    db.commit()
                    with self.assertRaisesRegex(sqlite3.IntegrityError, "conflict_count = 0"):
                        db.executescript("BEGIN;\n" + migration + "\nCOMMIT;")
                    db.rollback()
                    self.assertEqual(db.execute("SELECT COUNT(*) FROM whatsapp_history_sync_message").fetchone(), (7,))
                    continue
                db.executescript("BEGIN;\n" + migration + "\nCOMMIT;")
                self.assertEqual(db.execute("""
                    SELECT bridge_id,user_login_id,chat_jid,message_id
                    FROM whatsapp_history_sync_message ORDER BY bridge_id,user_login_id,chat_jid,message_id
                """).fetchall(), [
                    ("a","one","456@lid","only-lid"), ("a","one","456@lid","only-pn"), ("a","one","456@lid","same"),
                    ("a","one","666@lid","mapped-only"), ("a","two","456@lid","other-login"),
                    ("b","one","456@lid","other-bridge"),
                ])
                self.assertEqual(db.execute("""
                    SELECT last_message_timestamp,archived,pinned,synced_login_ts
                    FROM whatsapp_history_sync_conversation WHERE bridge_id='a' AND user_login_id='one' AND chat_jid='456@lid'
                """).fetchone(), (100,0,1,5))
                self.assertEqual(db.execute("SELECT id FROM portal").fetchall(), [("999@s.whatsapp.net",)])
                self.assertEqual(db.execute("PRAGMA foreign_key_check").fetchall(), [])


    def test_direct_chat_repair_migration(self):
        if not shutil.which("jq"):
            self.skipTest("jq required for room migration")
        bot, human, ghost = "@whatsappbot:example.org", "@user:example.org", "@whatsapp_123:example.org"
        other = "@existing:example.org"
        group, dm, ambiguous, malformed = (f"!{name}:example.org" for name in ("group", "dm", "ambiguous", "malformed"))
        def room(jid, hints, extra=()):
            return {"members": {"joined": {u: {} for u in (bot, human, ghost, *extra)}},
                    "state": [{"type": "m.bridge", "sender": bot, "content": {
                        "bridgebot": bot, "protocol": {"id": "whatsapp"},
                        "channel": {"id": jid}, "com.beeper.room_type.v2": "dm"}}], "hints": hints}
        initial = {"rooms": {
            group: room("123@g.us", None),
            dm: room("123@s.whatsapp.net", None),
            ambiguous: room("456@s.whatsapp.net", {"service_members": [other], "extra": True}, ("@third:example.org",)),
            malformed: room("789@s.whatsapp.net", {"service_members": "invalid"})},
            "direct": {other: ["!existing:example.org"]}, "writes": []}
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            fixture = root / "fixture.json"
            fixture.write_text(json.dumps(initial))
            reg, cfg, token = (root / name for name in ("registration.yaml", "config.yaml", "dp-token"))
            reg.write_text(json.dumps({"as_token": "fixture", "sender_localpart": "whatsappbot",
                "namespaces": {"users": [{"exclusive": True, "regex": r"^@whatsapp_[0-9]+:example\.org$"}]}}))
            cfg.write_text(json.dumps({"appservice": {"username_template": "whatsapp_{{.}}"}}))
            token.write_text("fixture")
            curl = root / "curl"
            curl.write_text(f"#!{sys.executable}\n" + r'''
import json, os, sys
from pathlib import Path
from urllib.parse import urlsplit, unquote, parse_qs
args = sys.argv[1:]
file = Path(os.environ["FIXTURE"])
data = json.loads(file.read_text())
url = urlsplit(args[-1])
path = unquote(url.path)
user = parse_qs(url.query)["user_id"][0]
put = "-X" in args and args[args.index("-X") + 1] == "PUT"
body = json.loads(args[args.index("--data") + 1]) if put else None
code = 200
if path.endswith("/whoami"):
    result = {"user_id": user}
elif path.endswith("/joined_rooms"):
    result = {"joined_rooms": list(data["rooms"])}
elif path.endswith("/account_data/m.direct"):
    assert f"/user/{user}/" in path
    if put:
        data["direct"] = body
        data["writes"].append(["direct", user, body])
    result = {} if put else data["direct"]
else:
    room_id, suffix = path.split("/rooms/", 1)[1].split("/", 1)
    room = data["rooms"][room_id]
    if suffix == "joined_members":
        result = room["members"]
    elif suffix == "state":
        result = room["state"]
    elif suffix == "state/io.element.functional_members/":
        if put:
            room["hints"] = body
            data["writes"].append(["hints", room_id, body])
            result = {"event_id": "$event"}
        elif room["hints"] is None:
            code, result = 404, {"errcode": "M_NOT_FOUND"}
        else:
            result = room["hints"]
    elif suffix == "state/m.room.encryption/":
        code, result = room.get("encryption", (404, {"errcode":"M_NOT_FOUND"}))
    elif suffix == "state/m.room.power_levels/":
        if put:
            code = room.get("power_write_code", 200)
            if code == 200:
                room["power"] = body
                data["writes"].append(["power", room_id, body])
            result = {"event_id": "$event"} if code == 200 else {"errcode": "M_FORBIDDEN"}
        else:
            result = room.get("power", {"users_default": 0, "events_default": 0, "state_default": 50})
    else:
        raise AssertionError("Unexpected endpoint: " + path)
if put:
    file.write_text(json.dumps(data))
print(json.dumps(result), end="")
if "-w" in args:
    print("\n" + str(code), end="")
if "-fsS" in args and code >= 400:
    sys.exit(22)
''')
            curl.chmod(0o755)
            env = {**os.environ, "PATH": str(root) + os.pathsep + os.environ["PATH"],
                   "FIXTURE": str(fixture), "MATRIX_ROOT": str(root), "MATRIXRTC_SERVER_NAME": "example.org",
                   "MATRIXRTC_PUBLIC_HOMESERVER": "https://example.org",
                   "MATRIXRTC_WHATSAPP_REGISTRATION": str(reg), "MATRIXRTC_WHATSAPP_CONFIG": str(cfg),
                   "MATRIXRTC_DOUBLE_PUPPET_TOKEN_FILE": str(token),
                   "MATRIXRTC_WHATSAPP_METADATA_HELPER": str(DEPLOY / "resolve-appservice.py")}
            cmd = ["bash", str(DEPLOY / "migrate-rooms.sh"), "--direct-chats-only"]
            first = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=30)
            self.assertEqual(first.returncode, 4, first.stdout + first.stderr)
            result = json.loads(fixture.read_text())
            self.assertEqual(result["rooms"][dm]["hints"], {"service_members": [bot]})
            self.assertEqual(result["rooms"][group]["hints"], None)
            self.assertEqual(result["rooms"][ambiguous]["hints"], {"service_members": [other, bot], "extra": True})
            self.assertEqual(result["rooms"][malformed]["hints"], {"service_members": "invalid"})
            self.assertEqual(result["direct"], {other: ["!existing:example.org"], ghost: [dm]})
            self.assertEqual(len(result["writes"]), 3)
            self.assertIn("functional_changed=2", first.stdout)
            self.assertIn("direct_unresolved=1", first.stdout)
            # Fix the malformed fixture externally, then verify idempotence.
            del result["rooms"][malformed]
            result["writes"] = []
            fixture.write_text(json.dumps(result))
            second = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=30)
            self.assertEqual(second.returncode, 0, second.stdout + second.stderr)
            self.assertEqual(json.loads(fixture.read_text())["writes"], [])
            self.assertIn("functional_changed=0", second.stdout)
            self.assertIn("direct_changed=0", second.stdout)

            # Full installation distinguishes known legacy absence from an
            # unreadable portal and cannot silently skip a failed policy write.
            full = cmd[:-1]
            result = json.loads(fixture.read_text())
            result["rooms"][dm]["encryption"] = [403, {"errcode": "M_FORBIDDEN"}]
            fixture.write_text(json.dumps(result))
            unreadable = subprocess.run(full, env=env, capture_output=True, text=True, timeout=30)
            self.assertEqual(unreadable.returncode, 4, unreadable.stdout + unreadable.stderr)
            self.assertIn("scan_failed=1", unreadable.stdout)
            self.assertNotIn(f"supported encryption is not MatrixRTC-eligible: {dm}", unreadable.stderr)

            result["rooms"][dm]["encryption"] = [404, {"errcode": "M_NOT_FOUND"}]
            result["rooms"][dm]["power_write_code"] = 403
            fixture.write_text(json.dumps(result))
            denied = subprocess.run(full, env=env, capture_output=True, text=True, timeout=30)
            self.assertEqual(denied.returncode, 4, denied.stdout + denied.stderr)
            self.assertIn("power_failed=1", denied.stdout)

            del result["rooms"][dm]["power_write_code"]
            fixture.write_text(json.dumps(result))
            legacy = subprocess.run(full, env=env, capture_output=True, text=True, timeout=30)
            self.assertEqual(legacy.returncode, 0, legacy.stdout + legacy.stderr)
            self.assertIn("scan_failed=0", legacy.stdout)
            self.assertIn("unencrypted_legacy_dms=2", legacy.stdout)


    def test_bridge_yaml(self):
        raw="network:\n  unknown: preserved\nmatrix: {federate_rooms: false}\nencryption: {allow: false}\n"
        out=configure(raw,"example.org","as_token:test-only")
        data=yaml.safe_load(out)
        self.assertEqual(data, {
            "network": {"unknown": "preserved", "call_start_notices": False,
                        "experimental_whatsapp_voip": True,
                        "rtc_gateway_socket": "/run/mautrix-whatsapp-call/worker.sock"},
            "matrix": {"federate_rooms": False, "sync_direct_chat_list": True},
            "encryption": {"allow": True, "default": True},
            "double_puppet": {"servers": {}, "allow_discovery": False,
                              "secrets": {"example.org": "as_token:test-only"}},
        })
        self.assertEqual(configure(out,"example.org","as_token:test-only"),out)


    def test_bridge_rejects_invalid_configuration_mappings(self):
        for value, key in (("matrix: false", "matrix"), ("encryption: []", "encryption"),
                           ("double_puppet: null", "double_puppet"),
                           ("double_puppet: {servers: false}", "servers"),
                           ("double_puppet: {secrets: []}", "secrets")):
            with self.subTest(value=value):
                with self.assertRaisesRegex(ValueError, f"^{key} mapping required$"):
                    configure("network: {}\n" + value + "\n", "example.org", "as_token:test-only")


    def test_synapse_rejects_invalid_configuration_shapes(self):
        extra = (DEPLOY / "synapse-additions.yaml").read_text()
        for value, error in (
                ("experimental_features: false", "expected Synapse configuration mapping"),
                ("matrix_rtc: null", "expected Synapse configuration mapping"),
                ("matrix_rtc: {transports: {}}", "MatrixRTC transports must be a list"),
                ("app_service_config_files: wrong", "app_service_config_files must be a list")):
            with self.subTest(value=value):
                with self.assertRaisesRegex(ValueError, f"^{error}$"):
                    merge(value + "\n", extra)


    def test_synapse_maps_and_inline_registration_list(self):
        raw=("experimental_features: {other: true}\n"
             "app_service_config_files: [/data/else.yaml] # /data/matrixrtc-registration.yaml\n"
             "matrix_rtc: {transports: [{type: custom, url: x}]}\n"
             "max_event_delay_duration: 12h\n")
        extra=(DEPLOY/"synapse-additions.yaml").read_text()
        out,changes=merge(raw,extra)
        data=yaml.safe_load(out)
        self.assertEqual(data, {
            "experimental_features": {"other": True, "msc4143_enabled": True,
                                      "msc4354_enabled": True, "msc4222_enabled": True,
                                      "msc4502_enabled": True, "msc4512_enabled": True},
            "app_service_config_files": ["/data/else.yaml", "/data/matrixrtc-registration.yaml",
                                         "/data/matrixrtc-doublepuppet-registration.yaml"],
            "matrix_rtc": {"transports": [{"type": "custom", "url": "x"}] + [
                {"type": kind, "url": "wss://__MATRIXRTC_SERVER_NAME__/livekit/sfu",
                 "livekit_service_url": "https://__MATRIXRTC_SERVER_NAME__/livekit/jwt"}
                for kind in ("m.livekit", "livekit")
            ]},
            "max_event_delay_duration": "12h",
        })
        self.assertEqual(changes, ["MatrixRTC settings and registrations"])
        self.assertEqual(merge(out,extra), (out, []))


    def test_modern_homeserver_feature_verification(self):
        # Exercise the actual versions validator from the operator script.
        import contextlib
        import io
        import shlex
        script = (DEPLOY / "verify.sh").read_text()
        code = shlex.split(script.split("python3 -c ", 1)[1].split("\necho", 1)[0])[0]
        validator = compile(code, str(DEPLOY / "verify.sh"), "exec")
        cases = [
            ({"org.matrix.msc4143": True, "org.matrix.msc4354": True}, True),
            ({"org.matrix.msc4143.stable": True, "org.matrix.msc4354": True}, True),
            ({"org.matrix.msc4143": True}, False),
            ({"org.matrix.msc4143": True, "org.matrix.msc4354": False}, False),
            ({"org.matrix.msc4354": True}, False),
            ({"org.matrix.msc4143": True, "org.matrix.msc4354": "true"}, False),
            (None, False),
        ]
        error = "Modern MatrixRTC requires advertised MSC4143 and MSC4354 support"
        for features, expected in cases:
            with self.subTest(features=features):
                payload = json.dumps({"versions": ["v1.17"], "unstable_features": features})
                stdout = io.StringIO()
                with mock.patch.object(sys, "stdin", io.StringIO(payload)), contextlib.redirect_stdout(stdout):
                    if expected:
                        exec(validator, {})
                    else:
                        with self.assertRaises(SystemExit) as exc:
                            exec(validator, {})
                        self.assertEqual(exc.exception.code, error)
                self.assertEqual(stdout.getvalue(), "v1.17\n")
        # Preserve real CLI exit status, stdout and stderr checks for both outcomes.
        for features, expected in (cases[0], cases[-1]):
            result = subprocess.run([sys.executable, "-c", code], text=True,
                input=json.dumps({"versions": ["v1.17"], "unstable_features": features}),
                capture_output=True)
            self.assertEqual(result.returncode, 0 if expected else 1, result.stderr)
            self.assertEqual(result.stdout, "v1.17\n")
            self.assertEqual(result.stderr, "" if expected else error + "\n")


    def test_strict_yaml(self):
        with self.assertRaisesRegex(ValueError, "^duplicate explicit YAML mapping key$"):
            config_files.load("network: {enable: true, enable: false}")
        self.assertEqual(
            config_files.load("base: &b {enabled: false}\nnetwork: {<<: *b, enabled: true}"),
            {"base": {"enabled": False}, "network": {"enabled": True}},
        )
        with self.assertRaisesRegex(ValueError, "^invalid YAML configuration$") as error:
            config_files.load("secret: [unterminated")
        self.assertTrue(error.exception.__suppress_context__)


    def test_hostname_render_is_bounded_and_idempotent(self):
        render = runpy.run_path(str(DEPLOY / "render-hostname.py"))
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            templates = ("synapse-additions.yaml", "verify.sh",
                         "nginx-443-locations.conf")
            expected = {}
            for name in templates:
                original = (DEPLOY/name).read_bytes()
                (root/name).write_bytes(original)
                expected[name] = original.replace(b"__MATRIXRTC_SERVER_NAME__", b"example.org")
                self.assertNotEqual(expected[name], original)
            for name in ("generated", "worker-state"):
                (root/name).mkdir()
            for name in ("generated/private.txt", "worker-state/private.txt", "private.txt"):
                expected[name] = b"__MATRIXRTC_SERVER_NAME__"
                (root/name).write_bytes(expected[name])
            self.assertEqual(render["render"](root, "example.org"), list(templates))
            self.assertEqual(render["render"](root, "example.org"), [])
            self.assertEqual({name: (root/name).read_bytes() for name in expected}, expected)
            # A failed invocation cannot partially render any template or runtime file.
            expected[templates[0]] = (DEPLOY/templates[0]).read_bytes()
            (root/templates[0]).write_bytes(expected[templates[0]])
            with self.assertRaisesRegex(ValueError, "hostname mismatch"):
                render["render"](root, "other.example.org")
            self.assertEqual({name: (root/name).read_bytes() for name in expected}, expected)


    def test_cleanup_preserves_nonrelease_and_incomplete_files(self):
        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp).resolve()
            root = tmp_path / "releases"
            project = tmp_path / "project"
            mock_bin = tmp_path / "bin"
            for directory in (root, project, mock_bin):
                directory.mkdir()
            docker = mock_bin / "docker"
            docker.write_text(
                '#!/bin/sh\n'
                'case "$1:$2" in\n'
                '  context:inspect) echo unix:///var/run/docker.sock ;;\n'
                '  ps:-aq) exit 0 ;;\n'
                '  *) exit 99 ;;\n'
                'esac\n'
            )
            docker.chmod(0o755)
            findmnt = mock_bin / "findmnt"
            findmnt.write_text("#!/bin/sh\necho '" + json.dumps({"filesystems": [{"target": "/"}]}) + "'\n")
            findmnt.chmod(0o755)
            env = {k: v for k, v in os.environ.items() if not k.startswith("DOCKER_")}
            env["PATH"] = f"{mock_bin}{os.pathsep}{env['PATH']}"

            expected = {}
            for stamp in ("20261121", "20261122", "20261123"):
                name = f"mautrix-whatsapp-call-{stamp}-000000.zip"
                for filename in (name, name + ".sha256"):
                    content = filename.encode()
                    (root / filename).write_bytes(content)
                    if stamp != "20261121":
                        expected[filename] = content
            for filename in (
                "mautrix-whatsapp-call-20261120-000000.zip",
                "mautrix-whatsapp-call-20261124-000000.zip",
                "unrelated.zip",
            ):
                expected[filename] = filename.encode()
                (root / filename).write_bytes(expected[filename])
            old_go = root / "mautrix-whatsapp-call-go-20261119-000000.zip"
            old_go.write_bytes(b"older Go bundle without checksum sidecar")
            before = {p.name: p.read_bytes() for p in root.iterdir()}
            cmd = [
                "bash", str(DEPLOY / "server-cleanup.sh"),
                "--release-directory", str(root), "--project-directory", str(project),
            ]
            preview = subprocess.run(cmd, env=env, check=True, capture_output=True, text=True)
            self.assertIn(f"Would remove: {old_go.name}", preview.stdout)
            self.assertIn("Would remove: mautrix-whatsapp-call-20261121-000000.zip", preview.stdout)
            self.assertEqual({p.name: p.read_bytes() for p in root.iterdir()}, before)
            subprocess.run(cmd + ["--apply"], env=env, check=True, capture_output=True)
            self.assertEqual({p.name: p.read_bytes() for p in root.iterdir()}, expected)


if __name__ == "__main__":
    unittest.main()
