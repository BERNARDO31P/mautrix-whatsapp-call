#!/usr/bin/env bash
set -euo pipefail
umask 077

PAYLOAD="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
[[ -t 0 ]] || { echo "Use install-or-upgrade.sh for unattended installation." >&2; exit 2; }
[[ "$(id -u)" == 0 ]] || { echo "Run this script with sudo or as root." >&2; exit 2; }
[[ "$(uname -m)" == x86_64 ]] || { echo "Linux x86_64 is required." >&2; exit 2; }
ask() {
    local reply
    read -r -p "$1 [y/N] " reply
    [[ "$reply" == y || "$reply" == Y || "$reply" == yes ]]
}
command -v docker >/dev/null && docker compose version >/dev/null || {
    echo "Docker Engine and Compose v2 are required. Install and configure the existing Matrix stack first." >&2
    exit 2
}
missing=()
for command in python3 rsync tar curl flock realpath sha256sum; do
    command -v "$command" >/dev/null || missing+=("$command")
done
if ! command -v python3 >/dev/null || ! python3 -c "import yaml" 2>/dev/null; then
    missing+=(python3-yaml)
fi
if (( ${#missing[@]} )); then
    printf 'Missing prerequisites: %s\n' "${missing[*]}"
    command -v apt-get >/dev/null || { echo "Install the listed prerequisites using your package manager." >&2; exit 2; }
    ask "Install required utilities using apt?" || exit 0
    apt-get update
    apt-get install -y ca-certificates curl rsync python3 python3-yaml util-linux coreutils tar
fi
bash "$PAYLOAD/preflight.sh" --payload-only
printf '\nWhatsApp calling for Matrix\n\n'
# Compose labels expose the working directory of an existing deployment.
# Only consider the supported layout; never select between multiple installations.
is_matrix_root() {
    [[ -d "$1" && -f "$1/docker-compose.yml" && -f "$1/synapse/homeserver.yaml" && -f "$1/mautrix-whatsapp/config.yaml" ]]
}
find_matrix_roots() {
    local candidate canonical
    local -A seen=()
    while IFS= read -r candidate; do
        [[ "$candidate" == /* ]] && is_matrix_root "$candidate" || continue
        canonical="$(cd "$candidate" && pwd -P)" || continue
        [[ -n "${seen[$canonical]:-}" ]] && continue
        seen[$canonical]=1
        printf '%s\n' "$canonical"
    done < <(
        printf '%s\n' "$PWD" "$(dirname "$PAYLOAD")" "$@"
        docker ps -a --filter "label=com.docker.compose.service=synapse" \
            --format '{{.Label "com.docker.compose.project.working_dir"}}' 2>/dev/null || true
        docker ps -a --filter "label=com.docker.compose.service=mautrix-whatsapp" \
            --format '{{.Label "com.docker.compose.project.working_dir"}}' 2>/dev/null || true
    )
}
if [[ -n "${MATRIX_ROOT:-}" ]]; then
    root="$MATRIX_ROOT"
else
    mapfile -t candidates < <(find_matrix_roots /opt/matrix /srv/matrix /var/lib/matrix)
    if (( ${#candidates[@]} == 1 )); then
        root="${candidates[0]}"
        printf 'Detected Matrix installation: %s\n' "$root"
    else
        if (( ${#candidates[@]} > 1 )); then
            printf 'Multiple Matrix installations found:\n'
            printf '  %s\n' "${candidates[@]}"
        else
            echo "No supported Matrix installation found automatically."
        fi
        read -r -p "Matrix Compose directory (Enter to cancel): " root
        [[ -n "$root" ]] || exit 0
    fi
fi
while ! is_matrix_root "$root"; do
    printf 'No supported Matrix Compose layout at %s.\n' "$root" >&2
    read -r -p "Matrix Compose directory (Enter to cancel): " root
    [[ -n "$root" ]] || exit 0
done
root="$(cd "$root" && pwd -P)"
server="$(python3 -B - "$PAYLOAD" "$root" <<'PY'
from pathlib import Path
import sys
sys.path.insert(0, sys.argv[1])
from config_files import initialize_call_environment
try:
    print(initialize_call_environment(Path(sys.argv[2]), check_only=True))
except (OSError, ValueError, KeyError) as exc:
    raise SystemExit(f"Invalid Matrix deployment settings: {exc}") from None
PY
)"
cd "$root"
services="$(docker compose -f docker-compose.yml config --services)"
for service in synapse mautrix-whatsapp; do
    grep -Fxq "$service" <<<"$services" || { echo "Missing Compose service: $service" >&2; exit 2; }
done
destination="$root/mautrix-whatsapp-call"
[[ ! -L "$destination" && ! -L "$destination/bridge" && ! -L "$destination/worker" && ! -L "$destination/generated" && ! -L "$destination/worker-state" ]] || { echo "Deployment and state directories must not be symlinks." >&2; exit 2; }
[[ "$PAYLOAD" != "$destination" ]] || { echo "Run this guide from the extracted release, not the installed directory." >&2; exit 2; }
# Coordinate file replacement with the unattended installer.
exec 7>"$root/.mautrix-whatsapp-call-install.lock"
flock -n 7 || { echo "Another installation is running." >&2; exit 2; }
for journal in "$root"/.matrixrtc-config-rollback.*; do
    [[ ! -e "$journal" && ! -L "$journal" ]] || { echo "Unresolved configuration journal: $journal. See OPERATIONS.md." >&2; exit 2; }
done
printf '\nMatrix server: %s\nDeployment: %s\n' "$server" "$destination"
if [[ -f "$destination/compose.yml" ]]; then echo "Mode: upgrade"; else echo "Mode: first installation"; fi
printf '\nThe installer restarts Matrix and WhatsApp services. End active calls first.\n'
printf 'A configuration backup is not a database or session backup. Follow OPERATIONS.md for a complete recovery plan.\n'
ask "Have you backed up the databases and persistent session state, including generated credentials?" || { echo "Installation cancelled. No changes made."; exit 0; }
if ask "Create an additional configuration and runtime backup?"; then
    read -r -p "Backup parent directory [/root/mautrix-whatsapp-call-backups]: " backup_parent
    backup_parent="${backup_parent:-/root/mautrix-whatsapp-call-backups}"
    [[ "$backup_parent" == /* ]] || { echo "Use an absolute backup path." >&2; exit 2; }
    backup_parent="$(realpath -m -- "$backup_parent")"
    case "$backup_parent/" in "$root/"*) echo "Choose a backup directory outside the Matrix deployment." >&2; exit 2;; esac
    mkdir -p -- "$backup_parent"
    backup_dir="$(mktemp -d "$backup_parent/backup.XXXXXXXX")"
    paths=(docker-compose.yml synapse/homeserver.yaml mautrix-whatsapp/config.yaml)
    for path in .env mautrix-whatsapp/registration.yaml synapse/matrixrtc-registration.yaml synapse/matrixrtc-doublepuppet-registration.yaml; do
        [[ ! -e "$path" && ! -L "$path" ]] || paths+=("$path")
    done
    [[ ! -d "$destination" ]] || paths+=(mautrix-whatsapp-call)
    tar --exclude='mautrix-whatsapp-call/worker-state' --exclude='mautrix-whatsapp-call/generated' \
        -czf "$backup_dir/configuration.tar.gz" -- "${paths[@]}"
    (cd "$backup_dir" && sha256sum configuration.tar.gz > SHA256SUMS && sha256sum -c SHA256SUMS)
    printf 'Private configuration backup: %s\n' "$backup_dir"
else
    echo "Additional configuration backup skipped."
fi
printf '\n[1/3] Preview runtime file changes\n'
rsync -ani --exclude="generated/" --exclude="worker-state/" "$PAYLOAD/" "$destination/"
ask "Apply these runtime changes?" || exit 0
rsync -a --exclude="generated/" --exclude="worker-state/" "$PAYLOAD/" "$destination/"
flock -u 7
exec 7>&-
printf '\n[2/3] Reverse proxy and firewall\n'
printf 'For host nginx, include %s/nginx-443-locations.conf in the existing HTTPS server block.\n' "$destination"
printf 'Check the JWT upstream port if customized. Validate nginx with nginx -t before reloading.\n'
printf 'Allow inbound TCP 7881 and UDP 7882. Keep internal service ports private. See INSTALLATION.md.\n'
if curl --connect-timeout 3 --max-time 5 -fsS -o /dev/null "https://$server/livekit/jwt/healthz"; then
    echo "Existing public JWT route detected."
    ask "Start the upgrade (services will restart)?" || exit 0
else
    ask "Proxy and firewall ready; start installation?" || { echo "Runtime copied. Rerun the installation after configuring the proxy."; exit 0; }
fi
printf '\n[3/3] Install and verify\n'
MATRIX_ROOT="$root" bash "$destination/install-or-upgrade.sh" --initialize
bash "$destination/verify-worker.sh"
if curl --connect-timeout 5 --max-time 15 -fsS -o /dev/null "https://$server/livekit/jwt/healthz"; then
    echo "Public JWT health: PASS"
else
    echo "Public JWT health check failed. Check the reverse proxy before enabling calls." >&2
    exit 1
fi
printf '\nInstallation complete. Verify regular messages and follow INSTALLATION.md to enable calls if this is a new installation.\n'
