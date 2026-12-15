# Deploying the Go MatrixRTC worker

The release assumes a working Synapse, compatible MatrixRTC LiveKit focus
and JWT service, and an existing mautrix-whatsapp messaging configuration.
Keep the accounts, bridge database, registrations, room mappings and
homeserver configuration. Never put them in the source checkout or ZIP.

## Upgrade detection and the native worker migration

Verify the downloaded ZIP and unpack it. Run the executable
`install-or-upgrade.sh` in the release (`--release-directory` can point
the source-tree copy at an unpacked ZIP). The default action is a
read-only inspection of the exact existing Docker Compose project:

```bash
project=/opt/matrix
install=( ./install-or-upgrade.sh --project-directory "$project" --project matrix
  --compose "$project/docker-compose.yml"
  --compose "$project/mautrix-whatsapp-call/compose.yml" )
"${install[@]}" --inspect
```

Keep the same Compose files, in the same order, and the effective environment
used by the installed project. Use the paths and project name from your
system, not a new Compose project. The installer requires Linux x86-64,
Docker Compose, and `jq`. It does not install dependencies, pull a new
connector or JWT image, re-register an application service, or start a
fresh stack if any existing worker or private state is detected.

- **`native-upgrade`:** The running connector and native worker already share
  the exact call socket volume, and the native worker and provisioner share
  their state. Use the workflow below.
- **`native-worker-needs-connector-wiring`:** Do not run the fresh installer.
  If the running stock bridge matches the release's reviewed original
  version, the same preparation workflow verifies and stages the connector
  in isolation before preparing the Go worker. To preview just that step,
  use `--stage-detached`. The staged files under the private migration
  configuration are not activated by staging. Cutover changes the bridge
  executable and the socket together, preserving the original data bind
  and connector UID/GID. Rollback restores the original detached connector.
  A different connector revision, mount, or ambiguous process is refused
  before switching services.
- **Existing Go or mixed topology:** Retain the recorded overlay and journal.
  Do not use native preparation to replace its device state. If this
  installer activated it and the exact original sources are available,
  the recorded native rollback path may be invoked separately.
- **Legacy named layout:** Preserve older `matrixrtc/` and
  `compose.matrixrtc.yml` installations. The installer does not treat them
  as new or rename them; review the exact old state, mounts and rollback
  project before moving to the supported layout.
- **Messaging only:** Use the fresh path below, but only if no prior native
  call state exists.

### Preparing an existing native worker

Keep the native worker and provisioner running. Use an administrator with
access to the selected Docker project and the same UID as the native worker
owner. Take a consistent, verified backup of the running deployment before
switching, including configurations, the connector database, old images,
registrations and native recovery material. Do not copy a live PostgreSQL
data directory as a substitute for a database backup. Keep the original
native state and replay ledger; do not copy either over the new Go device
state.

The default private migration directory is
`PROJECT/mautrix-whatsapp-call/go`. For an existing supported native layout
with neither input plan present, `--prepare` attempts to discover both
plans in the read-only migration context. It uses the original bridge DB,
bot-visible encrypted Matrix room state, and the selected legacy
ghost stores. It never infers approvals from a joined room or a device
list alone. If any ready identity or route cannot be proved, it refuses
a partial upgrade. Keep any pre-existing reviewed plans; discovery never
replaces them. Dynamic call links, independent group publishers, multiple
candidate logins for the same ghost and unknown native layouts require
explicit review and are not inferred by this path.

For legacy installations in which the old worker checked devices at call
time, automatic preparation also supports
`--preserve-current-restrictions`. An already verified caller master can
carry to another route for that same caller only when the bridge's exact
login, current encrypted room, peer, ghost, and permitted direction all
match. Device signatures are checked against that pinned root at call
time. This does not infer call links or independent publishers, change
power levels, or allow unmatched logins. An identity positively known to
lack a matching login or a permitted call direction is recorded as
preserved native state, not granted a Go route. Such identities remain
available for rollback. Unknown or ambiguous cases still stop preparation.
An operator must re-prepare if the source room or login policy changes.

Use `--replace-unfinished-preparation` only to replace an earlier failed
preparation with no approved profiles, issued Go credentials, active
socket, or cutover journal. The old generated plans are kept in a private
checkpoint; neither running deployment nor native identity stores change.

For the reviewed-plan workflow, place `profiles.json` and
`approval-plan.json` in its `config` subdirectory, owned by the worker owner.
Set that directory to mode `0700` and the files to `0600`. These are the
worker's migration profile and approval inputs, not secret tokens. The installer writes the verified policy separately to `approvals.json`; do not use that path for the input plan. They must name the exact prior ghost/device and an independently
verified cross-signing master key, plus the exact Matrix device(s) and
route(s) that may place or receive calls. Verify the peer, login and room
association rather than authorizing every discovered room or device.
Do not share these private plans publicly or copy the original broad
appservice token into the running worker.

The native-upgrade path accounts for every ready user/device pair. In
the preservation mode, the prepared and preserved sets must be disjoint
and together cover the full original inventory. Every prepared profile
needs an exact approved route. The upgrade does not add new native
identities, alter room permissions, or discard preserved identities. After preparation it records the ready set and fingerprints of
both reviewed plans and the verified installed policy, then rechecks them before cutover and again after
the native writers stop. If coverage changes, it does not activate the Go
worker. Discovery and `--import-legacy-trust` also record the specific
encrypted source records used to construct the policy and abort if those
records change before or after shutdown. Coverage does not establish
all possible future clients or rooms: the old worker checked caller
trust at call time, and its readiness markers did not store a portable
list of approved caller devices and routes. Where that trust cannot be
established from existing evidence, keep the native installation instead
of silently restricting access or granting new access.

Inside the preparation container the exact paths are:

| Setting | Container path |
| --- | --- |
| New Go state | `/var/lib/mautrix-whatsapp-call-go` |
| Native state (read only) | `/run/matrixrtc-native/worker-state` |
| Shared existing replay ledger | `/var/lib/matrixrtc-replay/seen-calls` |
| Go configuration and plans | `/run/matrixrtc-go/config` |
| Go socket | `/run/mautrix-whatsapp-call-go/worker.sock` |
| Preparation-only registration | `/run/secrets/mautrix-whatsapp-registration.yaml` |

Use the actual live worker replay-retention setting and effective connector
UID. Match the bridge login and ghost to an independently approved profile
in your plan:

```bash
read -r -p 'Approved connector login ID: ' login
read -r -p 'Approved ghost Matrix ID: ' ghost
"${install[@]}" --prepare --query-login "$login" --query-ghost "$ghost"
```

Preparation may issue a new scoped device under the approved ghost identity.
It does not switch the old worker, reuse the native token or crypto store,
or reset keys. It records the existing Compose model, prepares the separate
Go configuration, and writes the checked cutover overlay. Keep these
operator-owned files private. If provisioning refuses the server's device
login, prior identity, or key proof, stop. Do not widen permissions, invent
a new root for the ghost, or discard retry journals.

### Switch and rollback

End active calls and verify the chosen focus/JWT configuration and its
client token flow against the release before the maintenance window. The
worker migration does not upgrade JWT or LiveKit; a change to their versions
is a separate migration for Matrix calls. Apply only after confirming a
usable backup and a verified existing configuration:

```bash
"${install[@]}" --apply --maintenance-confirmed --backup-confirmed --focus-verified
```

The cutover checks the exact previously reviewed Compose model, prebuilds
the worker image, then uses the recorded drain/switch/readiness sequence.
It leaves the connector database and previous native registration in place.
Verify ordinary messages, direct and group calling for approved test routes,
and connector/worker status. Do not activate unapproved routes to work
around a failed test. If you need to restore the previous worker, use the
same project files and migration directory:

```bash
"${install[@]}" --rollback
```

Keep the old native images, their configs, and the replay ledger available.
New cutovers pin and verify the running containers' exact image IDs; rollback
does not pull a moving tag. This does not cover a separate database upgrade.
Do not run `docker compose down -v` or prune volumes or the old images.

## Fresh Go calling installation

Use the verified release's `go-runtime/compose.initial-go.yml` alongside
the existing messaging Compose project. Provide absolute unpacked bridge
and worker image paths and private directories in the overlay variables.
The worker owns its configuration and state (mode `0700`). Its separate
socket directory is owned by its UID and shared GID, mode `0710` or `0750`.
Create the private `seen-calls` directory inside the Go state directory.
Pin the actual connector UID separately. Do not point this mode at any
existing native state or replay ledger.

The private `prepare.json` identifies a profile plan and independently
approved device/route plan. A reserved appservice ghost must already be
registered; do not use a personal account. Inside Compose, use
`/var/lib/mautrix-whatsapp-call-go` and its `seen-calls` directory for state,
`/run/matrixrtc-go/config` for configuration, and
`/run/mautrix-whatsapp-call-go/worker.sock` for the socket. Only the explicit
preparation service mounts the registration at
`/run/secrets/mautrix-whatsapp-registration.yaml`. The running worker never
receives it. Provisioning refuses pre-existing identities in fresh mode and
never silently resubmits an ambiguous device login.

Inspect the effective configuration with `docker compose config` before
applying anything. If the homeserver does not issue a scoped device token,
retain the supported backend. Do not substitute an appservice runtime token.

### Call links

A call link creates a new exclusive Matrix room. If the connector exposes
that feature, a private approvals plan may include a `call_links` entry
with `login_id`, `bridge_bot_mxid`, `expected_user_mxid`, and
`expected_device`. The plan must also include the client's independently
approved device and the exact provisioned bot profile. This does not grant
permissions to ordinary rooms or incoming calls. The worker still checks
the live exclusive room, the original membership and the exact caller's
keys. Link tokens remain in the connector; they are not part of the plan.
