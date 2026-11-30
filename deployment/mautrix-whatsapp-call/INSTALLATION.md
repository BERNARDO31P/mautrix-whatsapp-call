# Installation

The runtime extends an existing Synapse and mautrix-whatsapp Docker Compose deployment. LiveKit, the JWT service, credentials, appservice registrations and room migration are managed by the installer. No Go or Rust build environment is required.

## Requirements

- Linux x86_64, Docker Engine and Docker Compose v2.
- Working Synapse and mautrix-whatsapp services (target Synapse v1.165.0 or newer, mautrix-whatsapp v0.2611.0). Confirm database compatibility before upgrading.
- Public HTTPS Matrix hostname matching Synapse's `server_name`, with a reverse proxy supporting WebSockets.
- A MatrixRTC-capable client such as Element X. Existing direct chats must be encrypted for calling.

The supported layout is:

```text
/opt/matrix/
  docker-compose.yml
  .env
  synapse/homeserver.yaml
  mautrix-whatsapp/config.yaml
  mautrix-whatsapp/registration.yaml
```

The Compose services must be named `synapse` and `mautrix-whatsapp`, with their corresponding directories mounted at `/data` and a shared Docker network. Synapse must be reachable at `http://synapse:8008` within Docker and `http://127.0.0.1:8008` on the host. Other layouts or delegated Matrix hostnames require manual adaptation.

Back up the existing deployment, including its databases and credentials, before installation. The installer restarts services. See [Operations](OPERATIONS.md) for backup and recovery procedures.

## 1. Download and start the installer

Download the runtime ZIP and matching `.zip.sha256` file from [Releases](https://github.com/BERNARDO31P/mautrix-whatsapp-call/releases) into an empty directory on the server. Do not use the source archive.

On Debian or Ubuntu, install the archive extraction utility if necessary:

```bash
sudo apt-get install -y unzip
```

Open a root shell, change to the download directory and run:

```bash
(
    set -euo pipefail
    umask 077
    shopt -s nullglob
    archives=(mautrix-whatsapp-call-*.zip)
    [[ ${#archives[@]} -eq 1 ]] || { echo "Expected one runtime ZIP" >&2; exit 1; }
    ZIP="${archives[0]}"
    sha256sum -c "$ZIP.sha256"
    STAGE="$(mktemp -d)"
    trap 'rm -rf -- "$STAGE"' EXIT
    unzip -q "$ZIP" -d "$STAGE"
    RELEASE="$STAGE/${ZIP%.zip}"
    (cd "$RELEASE" && sha256sum -c SHA256SUMS)
    bash "$RELEASE/deployment/mautrix-whatsapp-call/install-guided.sh"
)
```

The installer detects supported Compose deployments from Docker and common installation directories. It asks for the path only if none or multiple are found. It checks dependencies, offers a private configuration backup, previews changes and guides you through proxy setup. It will not overwrite generated credentials or worker state. The optional backup is not a substitute for a complete database and persistent-state backup.

## 2. Reverse proxy and firewall

During installation, add this line inside the existing Matrix HTTPS server block if using nginx on the host:

```nginx
include /opt/matrix/mautrix-whatsapp-call/nginx-443-locations.conf;
```

Use the deployment path selected in the installer. Do not add duplicate routes. If `MATRIXRTC_JWT_HOST_PORT` is customized, adjust the JWT proxy upstream. For containerized nginx or another proxy, configure equivalent routes with prefix stripping and WebSocket support.

```bash
nginx -t && systemctl reload nginx
```

Allow inbound TCP 7881 and UDP 7882 in the host/provider firewall and NAT as applicable. TCP 443 must already be reachable. Keep ports 7880 (LiveKit signaling), 18080 (JWT) and 8008 (Synapse) on loopback. Restrictive client networks may require a separate LiveKit TURN configuration.

## 3. Finish installation

Check normal WhatsApp messaging before enabling calls. The installer verifies the worker socket and public JWT health endpoint. For a new installation it leaves calling disabled until you enable it. Edit the existing `.env` setting to `MATRIXRTC_ENABLE_CALLS=1` and recreate the worker:

```bash
cd /opt/matrix
docker compose -f docker-compose.yml -f mautrix-whatsapp-call/compose.yml \
    up -d --no-deps --force-recreate mautrix-whatsapp-call-worker
bash mautrix-whatsapp-call/verify-worker.sh
```

Use your selected deployment directory if different. Restart Element X and test audio, video and call termination. For additional public endpoint checks, run `bash mautrix-whatsapp-call/verify.sh`. See [Operations](OPERATIONS.md) for troubleshooting and recovery.

## Upgrades and unattended installation

To upgrade, repeat step 1 using the new runtime ZIP. The guided installer retains the existing call-enable setting. Keep the old release and checksum for rollback. Preserve `generated/` and `worker-state/` together.

For automation, copy the verified runtime deployment files to the existing overlay without replacing persistent state, and run:

```bash
cd /opt/matrix
bash mautrix-whatsapp-call/install-or-upgrade.sh --initialize
```

`--initialize` reads Synapse's server name and adds missing Compose settings without replacing existing ones. The installer builds container images from the compiled binaries, creates or reuses credentials, updates the bridge and Synapse configuration, starts LiveKit and JWT, and provisions eligible rooms. Calls remain disabled during migration; the previous setting is restored after verification.

## Configuration

The installer generates the LiveKit configuration, MatrixRTC registrations and double-puppet configuration; do not replace these files with examples. Keep `generated/` and `worker-state/` private and back them up together.

### Optional private-chat profile descriptions

In the existing `network:` section of `/opt/matrix/mautrix-whatsapp/config.yaml`, add:

```yaml
network:
    dm_profile_topic: true
```

Do not duplicate the `network:` section. The default is `false`. Topics contain the WhatsApp About text and the known phone number, separated by four newline characters when both are available; existing custom topics and real group descriptions are preserved. Matrix room topics are not end-to-end encrypted. Restart only the bridge with the combined Compose files after changing the setting. The scheduler automatically refreshes due DMs; use `!wa sync dm-profiles` once to request a full sweep. See [Operations](OPERATIONS.md#daily-private-chat-profile-refresh) for pacing and monitoring.

### Optional presence and activity mirroring

Merge the following keys into the existing `network:` section of `/opt/matrix/mautrix-whatsapp/config.yaml`. Replace the example Matrix ID with the exact ID of the consenting account owner:

```yaml
network:
    matrix_presence_user: "@owner:example.org"
    matrix_presence_users: []
    matrix_activity_seconds: 60
    contact_presence: false
```

Keep both owner settings empty to disable owner mirroring. The activity timeout is in seconds (0 disables the fallback; maximum 300). Native Matrix presence takes precedence over expiry. WhatsApp privacy settings are not modified. Enable Synapse presence and confirm double puppeting works; only bridge-visible owner activity is observed. With the call overlay installed, restart the bridge after updating its configuration:

```bash
cd /opt/matrix
docker compose -f docker-compose.yml -f mautrix-whatsapp-call/compose.yml restart mautrix-whatsapp
bash mautrix-whatsapp-call/verify-worker.sh
```

The contact-presence API is disabled by default. Enable `contact_presence` only when the existing authenticated provisioning listener is available and a compatible client is configured. The optional [Element Web overlay](../../client-overlays/element-web/README.md) describes the required route and client opt-in. Stock Element Web and Element X do not display this private API's observations. See [owner presence](OPERATIONS.md#matrix-owner-presence-experimental) and [contact presence](OPERATIONS.md#recipient-scoped-contact-presence-experimental) for limits and privacy behaviour. Do not expose a shared provisioning secret to the browser.

To remove the extension while preserving native MatrixRTC and existing data, see [Uninstall](OPERATIONS.md#uninstall-the-calling-extension-retain-native-matrixrtc).

Optional `.env` settings:

| Variable | Default |
| --- | --- |
| `MATRIXRTC_SOCKET_GID` | `29319` |
| `MATRIXRTC_WHATSAPP_REGISTRATION_PATH` | `./mautrix-whatsapp/registration.yaml` |
| `MATRIXRTC_JWT_HOST_PORT` | `18080` |
| `MATRIXRTC_BRIDGE_BASE_IMAGE` | `dock.mau.dev/mautrix/whatsapp:v0.2611.0` |
| `MATRIXRTC_REPLAY_RETENTION_DAYS` | `90` |
| `MATRIXRTC_AUTOPROVISION_INTERVAL_SECONDS` | `15` |
| `MATRIXRTC_AUTOPROVISION_CACHE_TTL_SECONDS` | `21600` |
| `MATRIXRTC_AUTOPROVISION_JOBS` | `4` |

Use one assignment per setting. Do not override these values with conflicting exported shell variables. The generated registrations must remain scoped to the configured homeserver; do not relax authentication or room membership requirements to troubleshoot connectivity. Existing unencrypted rooms are not automatically converted.
