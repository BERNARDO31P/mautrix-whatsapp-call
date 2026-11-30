# Operations, updates, recovery and acceptance testing

Use [INSTALLATION.md](INSTALLATION.md) for the complete first-install procedure, generated credentials, configuration, proxy and ports. This guide applies to the installed `/opt/matrix/mautrix-whatsapp-call/` overlay and is also included in future runtime packages.

## 1. Everyday administration

Use the same Compose project and both files every time. Run these commands from a root Bash shell:

```bash
cd /opt/matrix
compose() {
    docker compose -f docker-compose.yml -f mautrix-whatsapp-call/compose.yml "$@"
}
compose ps
bash mautrix-whatsapp-call/verify-worker.sh
compose logs --tail=100 mautrix-whatsapp mautrix-whatsapp-call-worker \
    mautrix-whatsapp-call-provisioner livekit lk-jwt-service synapse
```

`verify-worker.sh` checks the Unix socket in both containers and runs the worker's protocol health check. A healthy worker does not guarantee public ICE/media connectivity, valid MatrixRTC membership, or WhatsApp callability.

The components are:

| Service | Role |
| --- | --- |
| `mautrix-whatsapp` | Existing WhatsApp sessions, portals, message bridge and call signaling; custom local image `mautrix-whatsapp-call-bridge:local`. |
| `mautrix-whatsapp-call-worker` | Rust MatrixRTC participant, encrypted ghost identity store and media conversion; local image `mautrix-whatsapp-call-worker:local`. |
| `mautrix-whatsapp-call-provisioner` | Separate out-of-band ghost identity provisioning using the original WhatsApp registration, not a human token. |
| `livekit` | SFU for Matrix-side media; pinned v1.13.10. |
| `lk-jwt-service` | Matrix-authenticated LiveKit token service; pinned 0.9.0. |
| `synapse` | Existing Matrix homeserver, registration and room state. |

The bridge and worker share a named socket volume, not a public TCP control port. Default socket owner/group/mode is `0:29319 0660`. The provisioner alone receives the ordinary WhatsApp appservice registration. Do not give that registration to the media worker or expose the socket to other containers.

### Disable or re-enable calling

Change `MATRIXRTC_ENABLE_CALLS` to `0` or `1` in `/opt/matrix/.env` and rerun `bash mautrix-whatsapp-call/install-or-upgrade.sh`, followed by `verify-worker.sh`. This recreates services and may interrupt calls/messaging. For an immediate worker-only toggle after a healthy installation, update `.env` first and use:

```bash
compose up -d --no-deps --force-recreate mautrix-whatsapp-call-worker
bash mautrix-whatsapp-call/verify-worker.sh
```

Do not use a plain `restart` to apply a changed environment; it does not recreate the container. Do not assume disabled media also immediately hides every client call button. Verify `RTC_WORKER_ENABLE_CALLS` inside the recreated worker (see installation guide). Normal messaging should continue. To re-enable after a failed installation, diagnose and rerun the full installer rather than bypassing its checks.

### Provisioning and existing rooms

The installer migrates eligible existing rooms (functional bridge-bot membership in confirmed WhatsApp DMs, RTC power levels, direct-chat mappings) and performs one provisioning scan before enabling the background provisioner. Future eligible encrypted DMs receive persistent ghost identities asynchronously. No user access token needs to be stored in `.env`.

To repair only the direct-chat classification of existing WhatsApp portals, without rebuilding binaries, restarting services, or changing RTC power levels, run from the installed overlay:

```bash
cd /opt/matrix
bash mautrix-whatsapp-call/migrate-rooms.sh --direct-chats-only
```

This requires the existing configured WhatsApp and double-puppet registrations. It adds only the registered bridge bot to `io.element.functional_members` for rooms whose bridge metadata confirms a WhatsApp DM, preserves existing service members and other event fields, and merges unambiguous direct-chat mappings into `m.direct`. It does not require encryption for classification; calls still require encryption. New rooms receive functional-member state from the pinned mautrix-go room creation path. Real groups and control rooms are not modified by this mode. Close Matrix clients during the repair to minimise concurrent account-data updates; Matrix does not provide a compare-and-swap operation for this state. Reopen Element and check its room list and call controls afterwards. The counters `functional_failed`, `scan_failed`, and `direct_failed` indicate errors (exit 4 in direct-only mode); `direct_unresolved` counts DMs whose membership did not identify one human and one contact after excluding known service members. Inspect such rooms individually; do not mark extra human or contact accounts as service members merely to force a DM. A repeat run should report zero changes for already repaired rooms. When a confirmed DM has one joined LID ghost and an explicitly departed old PN ghost, the migration also removes the obsolete room association from `m.direct` after preserving a private account-data backup under `generated/`. The `direct_stale_removed` counter reports removed associations. Other rooms associated with the old ghost are preserved; ambiguous membership and unrelated accounts are not normalized by guessing.

To request an immediate additional scan after correcting a room or registration, during a maintenance window stop the provisioner to avoid competing scans, then run the same one-shot command used by the installer:

```bash
compose stop mautrix-whatsapp-call-provisioner
compose run --rm --no-deps mautrix-whatsapp-call-provisioner \
    python3 /usr/local/lib/mautrix-whatsapp-call/auto-provision-whatsapp-ghosts.py --once
compose up -d --no-deps mautrix-whatsapp-call-provisioner
```

Restart the provisioner even if the one-shot command fails. Do not create replacement ghosts or delete their crypto directories as a first troubleshooting step. The scanner validates encryption, room participants, the functional bridge bot and registered ghost namespace. Old unencrypted DMs are not silently converted or recreated. Review migration output and determine an appropriate encrypted-room migration separately. Existing group-call handling uses different bridge-bot/participant semantics; a group is not a one-to-one ghost room.

## 2. Upgrade to a new project release

Prefer tested prebuilt Linux AMD64 runtime assets from <https://github.com/BERNARDO31P/mautrix-whatsapp-call/releases/latest>. Keep the prior known-good ZIP and its checksum. Download and verify the new ZIP and internal `SHA256SUMS`, make a consistent backup, and follow the runtime installation and upgrade steps in [INSTALLATION.md](INSTALLATION.md). Preserve the original `.env` call-enable setting for an ordinary upgrade, unless intentionally disabling calls for a maintenance window. Never delete `generated/` or `worker-state/`.

- Read release notes and confirm compatibility with your Synapse, bridge database schema, clients and pinned base images. Avoid updates while a call is active.
- If you customize the reverse proxy, firewall or deployment templates, review the new versions and reapply supported changes. The installer regenerates configuration and the runtime copy replaces project-owned files; it does not rewrite the host nginx vhost or firewall.
- The installer temporarily disables calls, updates runtime wiring and room metadata, provisions eligible ghosts, restores the configured worker flag and verifies the socket. An error may leave partially updated configuration; the installer attempts to stop the call worker and background provisioner. The installer bounds each shutdown attempt (75 seconds for Compose stop, then at most 10 seconds each for listing and inspection, plus termination grace), refuses to start configuration changes unless the call containers are confirmed stopped or absent, and attempts shutdown again on failure. A timeout does not prove that Docker stopped the containers. Inspect the failure and confirm both are stopped; do not re-enable calls until the configuration and migration are repaired. An interrupted credential render is safe to rerun with the existing canonical credential files; preserve them and the crypto store. Private leftover `.render.*` directories are not reused or automatically deleted. If needed, remove only confirmed abandoned staging directories after stopping the call services and ensuring no preparation process is active.
- An interrupted upgrade can leave a private `.matrixrtc-config-rollback.*` directory directly under `/opt/matrix`. The installer refuses a new transaction while such a journal exists. Before live configuration writes, the installer flushes the journal and its parent directory; a failed flush leaves the journal for review. Before any service recreation, the installer attempts to restore the four original configuration/registration files, after checking all manifest entries and private backup files. Invalid journal metadata or backup files, including older manifests without planned ownership and mode, require manual recovery. Unexpected live file ownership or permissions also prevent automatic recovery. Known intermediate chmod/chown states are accepted; concurrent edits between validation and replacement are not excluded. The installer revalidates the complete private snapshot and all original content digests before writing the restart marker. A `restart-started` marker means services may have consumed the new configuration; automatic file restoration is then disabled. Preserve the journal as sensitive evidence, inspect service status and configuration during a maintenance window, and reconcile with your known-good backup before moving the journal to a protected location and retrying. Never simply remove the marker to force a restore. The journal is not a database, image, or crypto-state backup and does not roll back room migrations. A successful verified upgrade removes the journal.
- Recheck public JWT/SFU/transport endpoints, worker health, media and normal messages. Force-stop/reopen Matrix clients after room changes.

For updating an individual unrelated registry-backed service, use the actual service name from your base Compose file (for example, `postgres` if that is your database service):

```bash
cd /opt/matrix
compose pull postgres
compose up -d --no-deps --pull never postgres
bash mautrix-whatsapp-call/verify-worker.sh
```

Plan any required downtime and use only compatible configured versions. Do not use a blanket pull or recreate the entire stack: this can replace the locally validated JWT image outside the installer. Update the JWT service only through a reviewed project release and its installer. A pull does not advance pinned image tags; a new upstream bridge tag does not update the compiled bridge inside the local custom image. Do not use the base Compose file alone to recreate mautrix-whatsapp: it may remove the call-enabled image/socket integration. Do not prune the known-good local images before verifying and accepting the new release. Maintainers should use the repository's `docs/UPDATING.md` for source pins and dependency updates.

## 3. Backups, rollback and disaster recovery

The complete recoverable state includes all original Matrix/WhatsApp service configurations and databases (including WhatsApp login/session state), Synapse signing keys and media, existing appservice registrations, reverse proxy/TLS configuration, `.env`, the old verified runtime package, and **both** `generated/` and `worker-state/` together. The generated store passphrase is necessary to decrypt the worker's persistent ghost crypto state. The generated MatrixRTC registrations and copies under Synapse must agree. Treat all backups as sensitive production credentials.

Use your database-specific backup process. For PostgreSQL, use `pg_dump`/`pg_dumpall` or your existing tested backup mechanism; service name, database and role depend on your base Compose setup. Do not tar live PostgreSQL data files. For SQLite, use SQLite's online backup facility or stop the service before copying the database and its journal/WAL files. For a consistent point-in-time recovery across services, quiesce writes and coordinate the snapshots. Restore-test backups separately before relying on them.

Example cold snapshot of the call overlay only (not a replacement for database and Matrix backups):

```bash
cd /opt/matrix
umask 077
BACKUP="/root/mautrix-call-backup-$(date -u +%Y%m%d-%H%M%S)"
mkdir -m 700 "$BACKUP"
# During a maintenance window, stop the call components and bridge so state is not being changed.
compose stop mautrix-whatsapp mautrix-whatsapp-call-provisioner mautrix-whatsapp-call-worker
# Preserve all call deployment files, including secrets and state; archive retains permissions.
tar -C /opt/matrix -czf "$BACKUP/call-deployment.tar.gz" mautrix-whatsapp-call
cp -a .env docker-compose.yml "$BACKUP/"
# Complete the coordinated backups for the base stack before resuming service.
compose up -d mautrix-whatsapp-call-worker mautrix-whatsapp mautrix-whatsapp-call-provisioner
```

This example assumes an existing call overlay and `.env`. Restart services even if the backup procedure is interrupted, once safe. Keep backups outside the rsync destination and restrict access. Verify the archive and keep an encrypted off-host copy. For first installation, back up the base stack rather than trying to archive nonexistent call state.

### Roll back the extension release

If a new release fails, first preserve diagnostics (redacted), disable calls and keep the failed release and all state for inspection. For a compatible binary/config rollback, verify the previous runtime ZIP, rsync its deployment directory excluding `generated/` and `worker-state/`, then rerun the installer with calls disabled and verify messages/calls. Enable only after checks pass.

If an install fails after stopping the call services, the saved `.env` may still request enabled calls. The fail-closed trap stops the worker and provisioner but cannot roll back all other mutations. Do not run a blanket Compose restart/up before inspecting and repairing the failure. Verify the two services are stopped; if the administrator intends to keep calls disabled, explicitly set `MATRIXRTC_ENABLE_CALLS=0` before restarting anything.

Do not assume every older binary can read newer persistent stores or bridge schemas. If there were incompatible migrations, restore a coordinated pre-upgrade backup of database, configuration, registrations, call state and matching runtime under maintenance instead. Restoring a database snapshot can discard messages/events after the snapshot; assess that impact first. The installer does not automatically undo Matrix room state or database migrations. Do not restore random subsets of credentials. If reverting entirely to the original upstream bridge, restore compatible original configuration and Compose setup, and review the MatrixRTC registrations, client discovery and room-state changes before removing services. Keep the backup; no blanket `docker compose down -v` or `docker system prune --volumes`.

### Secret recovery and rotation

- Missing standalone LiveKit key/secret files: check for surviving consistent copies before running `prepare.sh`; it reconciles from generated configuration and registration files. It refuses contradictions rather than choosing a new secret.
- Missing `matrixrtc_store_passphrase`: restore the exact old passphrase with the existing encrypted worker-state. A newly generated passphrase cannot unlock old stores.
- Compromised LiveKit key or appservice credentials: isolate the deployment and schedule coordinated rotation across every consumer (LiveKit, JWT, Synapse, double-puppet bridge) and revoke compromised access. The ordinary installer preserves credentials; it is not a rotation command. Do not delete `generated/` to force rotation. Recreate affected services only after all matching copies/configuration have been reconciled and validated. Plan for invalidated sessions/active calls.
- Never expose registrations, access tokens, recovery keys, full worker logs or crypto store files in public issue reports. Use private permissions and review any shared diagnostics.

### Migrate an older MatrixRTC directory

The supported new names are `mautrix-whatsapp-call/`, `compose.yml`, `mautrix-whatsapp-call-worker`, `mautrix-whatsapp-call-provisioner` and `/run/mautrix-whatsapp-call/worker.sock`. Older deployments used `matrixrtc/`, `compose.matrixrtc.yml`, different service/image names and socket paths. The MatrixRTC appservice IDs, token files and persistent identity format are intentionally retained.

Back up the old stack, stop the old worker/provisioner and call-enabled bridge using their **old** combined Compose files, and ensure no scanner or worker still writes the old state. Copy the old `generated/` and `worker-state/` directories together into the new directory, preserving owners and permissions. If the new directory already contains either directory, do not overwrite or merge blindly; resolve which is authoritative before proceeding. Use the new runtime deployment files and combined Compose command in the installation guide. Remove old containers, socket volumes and old deployment paths only after successful acceptance tests and after confirming they are not in use. Do not remove shared Matrix, WhatsApp or LiveKit volumes. Keep the old backup until rollback is no longer required.

## 4. Troubleshooting

First inspect `compose ps`, the worker health and `verify-worker.sh`, the public HTTPS JWT health endpoint, then relevant logs. Check that you are operating on the correct Compose project, release and service names. Redact all Matrix/WhatsApp identifiers, addresses, tokens, headers, session data and secrets before sharing logs. Avoid dumping complete `docker compose config` or `docker inspect` output publicly: they may include environment credentials.

| Symptom | Checks and action |
| --- | --- |
| Installer says missing runtime files | Use the timestamped runtime ZIP, not the source archive. Verify both manifests, deployment directory, and the three compiled executables. |
| `MATRIXRTC_SERVER_NAME is required` | Set the actual Matrix server name in `/opt/matrix/.env` (no scheme), correct duplicate entries/export overrides. |
| `Missing ... appservice registration` | Supply the existing host path via `MATRIXRTC_WHATSAPP_REGISTRATION_PATH`; do not create a substitute WhatsApp registration. |
| Python `ModuleNotFoundError: yaml` | Install host `python3-yaml`; the installer runs Python helpers on the host. |
| Credential conflict | Restore matching surviving credential copies from backup. Do not regenerate everything or overwrite the old worker passphrase. |
| Synapse fails after merge | Check its logs for registration paths/permissions and supported MSC features. Confirm its config directory is mounted at `/data` and loopback 8008 is reachable. Compare backed-up config; do not replace the entire homeserver YAML. |
| JWT endpoint 404 | Check `/livekit/jwt` prefix stripping, upstream port and nginx location order. |
| JWT/SFU endpoint 502 | Check `compose ps`, service logs, loopback bindings and proxy backend. If nginx is containerized, check its network namespace. |
| TLS or WebSocket failure | Check public DNS, certificate chain, HTTPS vhost and Upgrade/Connection headers. Confirm client can reach WSS; avoid TLS verification bypass. |
| Token/transport API 401 or 403 | Use a valid local Matrix user token, confirm homeserver identity and JWT appservice registration/scopes, internal Synapse URL override and room membership. Migration-specific 403s need room permission/registration diagnostics; do not grant arbitrary admin permissions. |
| Signaling works but no audio/video | Check UDP 7882 and TCP 7881 reachability from the client network, advertised external IP, NAT/firewall/CDN, permissions and worker/SFU logs. Try a separate network to distinguish media connectivity from signaling. |
| Port already in use | Identify existing LiveKit/JWT deployment before starting the overlay; do not run duplicate servers. JWT loopback port is configurable; media port changes require matching LiveKit and Docker settings. |
| Socket missing or permission denied | Verify shared volume in both containers, bridge PID 1 GID, worker `0:<gid>`, socket mode 660, and both Compose files. Do not chmod the socket to 777. |
| Call flags not reflected | Check `MATRIXRTC_ENABLE_CALLS` in `.env` and `RTC_WORKER_ENABLE_CALLS` in the recreated worker. A `restart` does not apply new environment. |
| Call icons absent/grey | Confirm client supports MatrixRTC, room encryption/direct mapping and eligibility, ghost provisioning logs, public transports and room permissions. Force-stop/reopen client after migration. Do not enable unsupported rooms by manually raising power levels. |
| Business/Cloud contact cannot be called | WhatsApp may explicitly disable business calling. Authoritative `business_calling enabled="false"` is a hard negative; a `feature/voip` query timeout alone is not proof of a blocked account. Test with a known callable consumer contact first. |
| Note-to-Self or bridge control room | Not a normal callable remote WhatsApp contact. Use a real eligible contact, not your own account or management bot. |
| New ghost not yet ready | Check provisioner is running and scan interval, encrypted eligible room, local human and registered ghost namespace. Do not copy a ghost device from another user. |
| Call fails after upgrade | Confirm custom bridge image and socket integration have not been replaced by a base-only Compose update. Check worker logs, RTC membership/room identity and the actual destination. |
| Calls stopped but messages work | Verify worker flag, worker health, custom bridge image and client discovery. Run installer again after resolving the cause. |
| Repeated calls fail after disconnect | Check prior session cleanup and both endpoint logs. Capture a minimal reproduction including call direction, modes and whether decline/timeout/hangup occurred; do not delete crypto state. |
| Permission warnings after Windows extraction | Deploy a verified runtime package and run the installer, which normalizes permissions. Generated and worker-state directories must remain private. |
| Wrong architecture / exec format error | Use the Linux AMD64 runtime on x86_64; current release does not provide native ARM64 binaries. |

Useful non-secret checks (default ports/group):

```bash
cd /opt/matrix
compose ps
ss -lntup | grep -E ":(443|7880|7881|7882|8008|18080)\\b" || true
compose exec -T mautrix-whatsapp stat -c "%u:%g %a %n" /run/mautrix-whatsapp-call/worker.sock
compose exec -T mautrix-whatsapp sh -c "grep \"^Gid:\" /proc/1/status"
compose logs --since=10m --tail=200 mautrix-whatsapp-call-worker livekit lk-jwt-service
```

`ss` output depends on Docker's proxy/NAT implementation; validate published bindings with Compose and actual network connectivity as well. HTTP checks alone do not verify media. `verify.sh` accepts a Matrix access token interactively; use a trusted administrator session, not a public terminal/CI log.

## 5. Live acceptance checklist for every deployment or dependency update

Use test accounts and consenting participants; do not call arbitrary business numbers as test targets. Record date, release tag/ZIP checksum, Synapse and client versions, network, direction and observed result. A source/build test pass is not evidence that a real cross-network media call passed. The project was reported working by its operator after installing the initial release; the checklist below is a repeatable validation procedure, not a claim that every item was independently tested on every device.

| Test | Expected result |
| --- | --- |
| Matrix to WhatsApp audio and video | Remote device rings, accepts; two-way sound and video as applicable. |
| WhatsApp to Matrix audio and video | Matrix client rings, accepts; media reaches both parties. |
| Decline / cancel / no answer | Correct termination from either side and no lingering ringing or stale session; next call works. |
| Hang up after connection | Either side terminates; media/session and RTC membership are cleaned up. |
| Long accepted call | Continues beyond the original ring timeout. |
| Audio to video, video to audio | Supported mode changes propagate without requiring a new call. |
| Mute/unmute and camera off/on | Local changes work; remote state reflected where WhatsApp protocol exposes it. |
| Portrait/orientation and keyframe recovery | Correct video orientation; image resumes after mode change or recoverable loss. |
| A/V sync and both media directions | No persistent one-way audio/video, excessive drift or frozen image. |
| Wi-Fi vs cellular / different networks | Validate both media paths and observe ICE/TCP fallback where applicable. |
| Unreachable/offline destination | Clear failure/timeout and clean next-call behavior. |
| Business and hosted/Cloud account | Explicitly forbidden calls are unavailable; unknown capability does not alone block a consumer account. |
| Note-to-Self and bridge management room | Not treated as callable WhatsApp DMs. |
| Group / relay configuration if used | Test your actual configured eligible participants, group membership and signaling; no wrong-account or wrong-participant call. |
| Existing encrypted DM and newly created DM | Direct mapping, permissions, ghost provisioning and eligibility work without manual token injection. |
| Unencrypted old DM | Remains intact; no silent recreation or insecure bypass. |
| Room membership changes / already active call | Reject wrong participant or competing RTC slot without leaking media. |
| Repeated calls after all termination paths | No stale reservation, membership, device or worker state blocking subsequent calls. |
| Network interruption and LiveKit reconnect | Observe recovery or clean termination, then verify next call. |
| Worker and bridge restart | Persistent ghost stores remain usable; no assumption of seamless active-call survival. |
| MatrixRTC room scope canonicalization | Upper/lowercase `m.call#ROOM` / `m.call#room` handling does not cause call failure. |
| Ordinary encrypted messages | Send and receive before, during and after calls, and after restarting. |
| Fresh install and repeat installer | Keys remain unchanged; eligible rooms are handled idempotently; no duplicate registrations. |
| Upgrade with retained state | Prior WhatsApp sessions and encrypted RTC identities remain usable; worker flag restored. |

Only mark tests passed after observing the expected outcome. Record not-applicable/unsupported cases explicitly, including client or account limitations.

## 6. Reporting and security

For a bug report include the release tag, platform/architecture, relevant component versions, exact failing step, expected vs actual behavior and sanitized logs around the event. For a security problem use the repository's security reporting guidance; do not publish a proof containing real tokens or session data. Never upload `generated/`, `worker-state/`, bridge/Synapse databases, full `.env`, production registrations or private keys.

### Element X membership compatibility

Element X 26.11.0 defaults to the embedded Element Call UI; its experimental native interface is a separate acceptance target. See `docs/CLIENT-CALL-COMPATIBILITY.md` in the source tree for supported and currently untranslated call controls. A Matrix-local reaction, hand raise or screen-share success is not a WhatsApp success.

For incoming calls the default `MATRIXRTC_INCOMING_MEMBERSHIP_FORMAT=room_state`
uses MSC3401 membership, MSC4075 notifications and legacy SFU authorization.
This matches the Element X client observed in the November 24 deployment.
Set `MATRIXRTC_INCOMING_MEMBERSHIP_FORMAT=msc` in the deployment `.env` only for
clients known to support the newer MSC4143/4354 invite and membership flow.
The bridge must be recreated to apply that environment setting. Outgoing calls
continue to select the dialect from the authenticated caller's invitation and
related membership. An absent or mismatched membership must still prevent dial.
Worker logs report the selected dialect and, on an admission timeout, the two
roster snapshots (which contain identifiers, but not encryption key material).

## Crypto-store ownership during manual repair

Stop only the call worker before repairing an identity it has cached, and restart it after successful preparation. The provisioner may retry busy identities but must not open a worker-owned store. Preserve the persistent `.provision.lock` and `.crypto-owner.lock` files alongside the identity; deleting them is not a way to unlock a live process. All cooperating processes must use the same local state mount.

### Ghost namespace consistency

Auto-provisioning, call-room migration and direct-chat mapping use the same
registration/configuration resolver. Both the bridge username template and an
exclusive appservice user namespace must permit a ghost identity on the
configured homeserver. A template alone or a non-exclusive registration does
not establish ownership. If this check fails, correct the registration/config
pair before retrying; the installer does not rewrite existing registrations.
Custom registration regexes must be compatible with both Python and jq.

### Recovery credential durability

New ghost recovery uses a random per-identity passphrase persisted in `recovery-key.txt` (mode 0600) before the SDK enables recovery on Synapse. The filename is unchanged; older Base58 recovery keys still work. Back up this file together with the matching session and crypto store. Existing externally backed recovery can be supplied through `RTC_GHOST_RECOVERY_KEY`. If enablement is interrupted, preserve the credential and store; retrying may recover a completed server-side setup. If the server has only partially created the backup or no default key, stop and reconcile manually. Do not delete the file or reset the identity automatically. Provisioning now refuses readiness when the existing recovery credential cannot be verified.

### Worker focus authorization

The dedicated calling worker restricts legacy JWT exchanges and SFU connections to the canonical HTTPS/WSS endpoints on `MATRIXRTC_SERVER_NAME`. Its JWT HTTP client does not follow redirects. Rooms using a different focus are not supported by this worker; standalone SDK consumers keep their existing behaviour. Keep the advertised transports, JWT service response and reverse proxy configuration aligned with the generated deployment. This restriction does not modify the WhatsApp message bridge.

The installer checks the rendered Compose JWT image and existing (including stopped) JWT containers before changing deployment files or stopping calls. It accepts only the pinned `ghcr.io/element-hq/lk-jwt-service:0.9.0` image reference, without a custom build. Version 0.9.0 hashes the legacy `m.call#ROOM` slot, whereas 0.10.0 normalizes it to `m.call#room` in its token paths; the aliases are different. Do not change the image pin independently of the calling protocol review. If a different version is already deployed, the installer refuses replacement: review client dialects and room compatibility in staging rather than automatically downgrading. The guard also records the local immutable Docker image ID, refuses a tag that points at different bytes than any existing container, rechecks the ID across installation, and recreates the JWT service without pulling. It checks the running container ID before enabling calls. Only a fresh install with no local image may pull the pinned tag. This is local image continuity, not registry signature verification or mixed-dialect interoperability; never retag the JWT image concurrently with deployment.

### JWT delayed-leave request errors

A JWT service `delegate_delayed_leave: error reading body` message with JSON
EOF indicates that request-body decoding failed, before delegation validation
or processing. It does not establish that an accepted call, a LiveKit session,
or a worker-owned MatrixRTC membership failed to terminate. The legacy worker
uses homeserver delayed-state-event creation, restart and cancellation instead
of this JWT delegation endpoint. Do not replace an empty request with synthetic
JSON or retry it on behalf of a different Matrix identity.

If the error coincides with a stale call indicator, correlate the timestamp
with the client, JWT service, reverse proxy and homeserver access logs. Check
which endpoint received the request, its HTTP method and response status, and
whether the client or proxy supplied a request body. If access logs do not
contain enough metadata, collect client diagnostics and reproduce in staging;
never log authorization headers, request bodies, access tokens or OpenID
credentials. Inspect the worker's separate membership recovery outcome and
confirm the current room membership on the homeserver. Keep the pinned JWT
image and room alias contract unchanged unless the actual sender and failing
request path have been identified. The error alone is not evidence of a proxy
body-stripping bug or a reason to change the JWT image.

### Inconsistent local ghost identity metadata

Provisioning will not automatically replace an existing malformed or incomplete
`session.json`, or create a replacement device when a crypto directory or
readiness/recovery artifact survives (including dangling links). A valid session
with a partially created non-empty crypto directory requires the matching store
to be restored. Conflicting user/device metadata in `matrixrtc-ready-v1` also
requires reconciliation; an intentionally invalidated `{}` marker can be retried
with a valid matching store. Preserve all existing identity files, stop the
worker and provisioner, and reconcile the session, store and recovery credential
from a consistent backup before retrying. These local checks do not establish
native cross-signing or server recovery correctness.

### Unsettled delayed membership operation

If a legacy call is refused because membership ownership is unsettled, stop the
call worker during a maintenance window and preserve its identity directory.
With the worker stopped, run the following read-only inspection on the installed
server (replace the identity directory placeholder with the exact ghost's
persistent identity directory):

```bash
cd /opt/matrix
python3 mautrix-whatsapp-call/inspect-delayed-membership.py \
    /opt/matrix/mautrix-whatsapp-call/worker-state/identities/IDENTITY_DIRECTORY
```

The report contains private room/device identifiers and exact delayed-event IDs;
keep it local. A null ID is an ambiguous create, not proof that nothing was
created. An interrupted ID update may include a candidate server ID. Neither an
elapsed timeout nor `M_NOT_FOUND` is sufficient to conclude that the old state
write cannot still arrive. Confirm departure and settlement of every delayed
operation against the authoritative homeserver before explicitly reconciling the
corresponding operation records and legacy ownership marker. Do not remove
these records as an automatic repair, even when rolling back the worker image.
The pinned API does not provide automatic reconciliation of an unknown ID.

An empty inspection report is different from an inaccessible or absent journal
folder. The inspector returns a nonzero status in the latter case; verify the
identity directory and worker-state mount instead of creating or removing
files. During recovery the worker logs whether cancellation was confirmed or
whether it observed the matching delayed leave publication. A missing pending
event without matching authoritative publication remains unresolved. A healthy
worker socket does not establish that every room has settled its ownership.

For scripted preflight checks, pass `--require-empty` to the read-only inspector.
It returns status 3 for unresolved records, 2 for inspection errors, and 0 only
for a successfully inspected empty journal. The default reporting behavior is
unchanged. This does not settle or delete any operation.

## Source availability

Official releases and their source are available at <https://github.com/BERNARDO31P/mautrix-whatsapp-call/releases>. If you operate a modified AGPL-covered version, provide users interacting with it remotely a prominent offer to obtain the corresponding source of your version, as required by AGPLv3 section 13. Retain upstream licence notices when redistributing the runtime.

### Daily private-chat profile refresh

This setting is disabled by default. Enable it in the existing `network:` section of the bridge YAML. Matrix room topics are unencrypted room state; About text and phone numbers may be retained in state history and by participating servers. The feature formats the available About and known phone number with four newline characters between them, preserves custom topics and leaves real groups unchanged.

When `network.dm_profile_topic` is enabled, the bridge scans existing DM portals
for the current login every five minutes and schedules those whose last successful
refresh is at least 24 hours old. Each About lookup is spaced by at least 15
seconds per login; a WhatsApp 429 triggers a 30-minute cooldown. Offline rooms
and failed lookups remain due. A manual `!wa sync dm-profiles` requests a full
sweep using the same pacing and cooldown. Inspect `DM profile sweep finished`
for eligible, updated, unchanged, custom, failed and pending counts. A sweep
may take longer than 24 hours if the service is unavailable or rate-limits it. The initial scan is scheduled after 30 seconds; a portal attempt has a 90-second budget. Do not repeatedly request manual sweeps or bypass provider limits. The manual request queues work, not a guarantee of completed lookups. The bridge checks the live topic before replacing it; Matrix has no compare-and-swap operation, so concurrent edits cannot be excluded entirely. Disable the setting and restart the bridge to stop future scheduled profile publishing; existing topics and their history are not erased.

Contact and portal resync keys are independent. WhatsApp avatar update/removal events trigger the contact or group avatar path separately; visibility and availability still depend on WhatsApp privacy settings and client/media configuration. The 24-hour scheduler is specifically for DM topics, not a guaranteed full daily avatar refresh.

### Uninstall the calling extension (retain native MatrixRTC)

Run `bash mautrix-whatsapp-call/uninstall.sh --plan` from the Matrix root.
After backing up the databases, sessions, signing keys, generated credentials
and worker state and confirming the original base Compose references a compatible
upstream WhatsApp image, end active calls and run
`UNINSTALL_BACKUP_CONFIRMED=1 bash mautrix-whatsapp-call/uninstall.sh --apply`.
The script stops only the calling worker, provisioner and WhatsApp bridge;
then starts the stock bridge, with a private configuration backup. For native
Matrix calls use `docker compose -f docker-compose.yml -f mautrix-whatsapp-call/compose.native.yml`.
Do not use the old calling overlay after uninstalling. If `COMPOSE_FILE` is configured in `.env` or the shell, update it to use the native overlay. The script checks that the base Compose points to an upstream bridge, pulls that image before stopping the existing bridge and retains a private recovery configuration. It does not validate every possible upstream database downgrade; confirm version compatibility first. If a step fails, keep the backup and inspect the running services before resuming or restoring.

The operation deliberately retains Synapse and LiveKit/JWT registrations,
reverse proxy configuration, encryption, correct DM mappings, databases,
room topics and persisted identities. Native Matrix calls may depend on these.
Existing RTC room power-level overrides and historical profile topic events
are not automatically undone: there is no complete pre-install room-state
journal. Review them against a known-good backup, and remove native RTC
infrastructure only if no other clients depend on it. Never roll back database
state just to remove call support. The uninstall is not a complete erasure of
previously published unencrypted profile data.

### Matrix owner presence (experimental)

The first presence implementation mirrors only the explicitly opted-in Matrix
account's own online state to its linked WhatsApp sessions. Set
`network.matrix_presence_user` to the exact Matrix user ID of the consenting
account owner. Additional consenting owners may be listed under
`network.matrix_presence_users` (a YAML list of exact Matrix user IDs).
Leave both empty to disable. Each linked WhatsApp login obtains its own privacy
settings using the existing WhatsApp client. Online visibility of everyone or
matching a visible last-seen audience permits activity mirroring; WhatsApp
continues to enforce contacts and exclusions. Hidden or unknown online
visibility suppresses activity mirroring, with an unavailable announcement
when required to withdraw a prior online state or initialize push-name
handling. Online and last-seen privacy change notifications invalidate pending policy
checks immediately and request a refresh; unrelated privacy changes do not
trigger a presence refresh. Reconnects
request current settings. No WhatsApp privacy settings are changed. Privacy is rechecked against WhatsApp at least every ten minutes while the owner mirror is active; legacy typing/viewing online announcements also check their own account policy and suppress redundant updates. Synapse presence must be enabled
and the existing double puppet must work. Restart the WhatsApp bridge after
changing this setting. The bridge reads the owner's presence every 30 seconds
and when announcing its own push name. Presence EDUs, if delivered by the
homeserver, trigger an earlier read. Unchanged ordinary writes are suppressed.
Matrix `unavailable` and `offline` both map to WhatsApp unavailable. Unknown
states and failed ordinary reads do not change a previously confirmed state.
An initial announcement without a known state uses unavailable. For this owner,
`network.matrix_activity_seconds` defaults to 60; use 0 to disable the fallback
or set a positive duration (maximum 300 seconds). Explicit outgoing Matrix
messages, poll votes, reactions, edits, redactions, owner-authored room actions,
fresh explicit read receipts, positive typing/recording/uploading notifications
and chat-open callbacks extend that linked account's online deadline. Each event
uses the already selected login; relayed messages and automatic implicit receipts
are not activity. Privacy checks apply before the asynchronous online announcement.
Repeated activity extends the same deadline without performing I/O on the message
path. On expiry the regular Matrix presence decision resumes; if unavailable,
activity-derived online is withdrawn. Network failures can delay the withdrawal.
A native Matrix presence of online takes precedence over expiry. No Element X
modification is required. Stock clients may not send a chat-open callback, and
opening an already-read room or receiving an unread message alone is not a reliable
activity signal. The bridge cannot observe unrelated rooms, private receipts or
client UI actions that the homeserver does not deliver to it.

### Recipient-scoped contact presence (experimental)

A compatible foreground client may request an observation for an explicitly
selected existing WhatsApp direct chat using the bridge provisioning API.
Set `network.contact_presence: true` and opt in the account owner using the
settings above. The default is disabled. The provisioning API must already
be configured to authenticate the owner. Never expose the shared provisioning
secret to clients.

A POST to `/_matrix/provision/v3/whatsapp/contact_presence` uses the existing
provisioning authentication, explicit `user_id` and `login_id` query parameters,
and a JSON body containing only `room_id`. The bridge checks the database portal,
login association, and current homeserver membership before subscribing and
again before returning an observation. Blocked contacts and message requests
are excluded. A valid upstream WhatsApp privacy token is required. No account
is forced online to receive a contact update. Requests are bounded, no history
is retained, and there is no global presence publication or background polling.

The successful result is an `m.presence`-shaped JSON object returned only to the
requesting client. `last_active_ago` is supplied only for an offline observation
with a valid timestamp provided by WhatsApp. A missing, denied or malformed
last-seen value is omitted. If no observation is returned in time, the response
is `{"presence":"unknown"}`, not a fabricated offline result. A compatible
client must discard previously displayed observations on unknown, failure,
room/account change, or expiry; it must not retain an omitted timestamp.

**Compatibility limitation:** this endpoint is not a standard Matrix presence
API, and stock Element X and Element Web do not consume it. The optional Element Web overlay supplies a foreground contact-profile label; native Matrix presence and Sliding Sync integration are not implemented. Ordinary Matrix presence fanout
and Synapse presence-router callbacks cannot safely enforce account-specific
visibility. Do not publish these observations globally or weaken WhatsApp
privacy checks. Full end-to-end validation requires a compatible client and
live linked accounts. Uninstall removes the four presence/activity configuration keys.

Privacy notifications are coalesced per login. Failed authoritative privacy
reads are denied and retried after at least 30 seconds (or on a new privacy
revision). Legacy online announcements are also checked periodically; an
unchanged or inactive legacy session does not issue additional privacy requests.
Contact subscriptions can require the linked account to announce itself online;
never do so simply to obtain someone else’s presence.

Legacy typing and viewing-chat announcements are coalesced in the background
presence loop. They do not block typing delivery or chat metadata handling
while privacy settings are fetched. Online requests expire after 30 seconds
and pending requests from older connections are discarded.
