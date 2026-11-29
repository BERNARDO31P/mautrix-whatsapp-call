#!/usr/bin/env bash
# Remove the call extension without deleting any messaging or encryption state.
set -Eeuo pipefail
umask 077
ROOT="${MATRIX_ROOT:-/opt/matrix}"
ROOT="$(realpath -e -- "$ROOT")"
RTC="$ROOT/mautrix-whatsapp-call"
mode="${1:---plan}"
[[ $# -le 1 && ( "$mode" == --plan || "$mode" == --apply ) ]] || { echo "Usage: $0 [--plan|--apply]" >&2; exit 2; }
cd "$ROOT"
[[ -f docker-compose.yml && -f mautrix-whatsapp/config.yaml && -f "$RTC/compose.yml" ]] || { echo "Missing deployment files" >&2; exit 2; }
[[ ! -L "$RTC" && ! -L mautrix-whatsapp/config.yaml ]] || { echo "Unexpected symbolic link" >&2; exit 2; }
for journal in "$ROOT"/.matrixrtc-config-rollback.*; do
    [[ ! -e "$journal" && ! -L "$journal" ]] || { echo "Resolve interrupted installation journal first" >&2; exit 2; }
done
base=(docker compose -f docker-compose.yml)
combined=("${base[@]}" -f "$RTC/compose.yml")
# Check the base Compose model without exposing its rendered secrets.
"${base[@]}" config --format json | python3 -c '
import json, sys
services = json.load(sys.stdin)["services"]
wa = services.get("mautrix-whatsapp", {})
image = wa.get("image", "")
if not image.startswith("dock.mau.dev/mautrix/whatsapp:") or wa.get("build"):
    raise SystemExit("Base Compose must reference a compatible upstream mautrix-whatsapp image, not a custom build")
if any(s in services for s in ("mautrix-whatsapp-call-worker", "mautrix-whatsapp-call-provisioner")):
    raise SystemExit("Remove call-only services from the base Compose file first")
if any("mautrix-whatsapp-call" in str(v) for v in wa.get("volumes", [])):
    raise SystemExit("Base bridge has call-only mounts; review base Compose first")
print("Base upstream bridge:", image)
'
cat <<'PLAN'
Uninstall plan:
  - Stop and remove only the dedicated WhatsApp call worker and provisioner containers.
  - Remove the call-extension socket/flags and DM-profile-topic setting from the bridge config.
  - Recreate only the WhatsApp bridge from the base Compose definition.
  - Retain native MatrixRTC (LiveKit/JWT, registrations, proxy and Synapse config),
    encrypted rooms, corrected m.direct, room metadata, databases and credentials.
  - Do not remove Docker volumes, images, directories or account data.
Review OPERATIONS.md for residual room-state restrictions and full infrastructure removal.
PLAN
[[ "$mode" == --apply ]] || { echo "Plan only; no changes made."; exit 0; }
[[ "${UNINSTALL_BACKUP_CONFIRMED:-}" == 1 ]] || { echo "Back up databases, sessions and generated credentials first; then set UNINSTALL_BACKUP_CONFIRMED=1" >&2; exit 2; }
exec 8>"$ROOT/.mautrix-whatsapp-call-install.lock"
flock -n 8 || { echo "Another installer/uninstaller is running" >&2; exit 2; }
for journal in "$ROOT"/.matrixrtc-config-rollback.*; do
    [[ ! -e "$journal" && ! -L "$journal" ]] || exit 2
done
# Resolve the compatible image before stopping the working bridge.
"${base[@]}" pull mautrix-whatsapp
backup="$(mktemp -d "$ROOT/.mautrix-whatsapp-call-uninstall.XXXXXXXX")"
cp -a -- mautrix-whatsapp/config.yaml "$backup/config.yaml"
chmod 600 "$backup/config.yaml"
printf 'Recovery configuration saved in %s\n' "$backup"
# Prepare and validate the config before any service is stopped.
python3 -B "$RTC/uninstall-config.py" "$backup/config.yaml" "$backup/config.stock.yaml"
# A native-only overlay keeps the existing MatrixRTC services manageable without
# accidentally re-enabling WhatsApp calling when Compose is run again.
python3 -B "$RTC/uninstall-config.py" --native-overlay "$RTC/compose.yml" "$backup/compose.native.yml"
"${base[@]}" -f "$backup/compose.native.yml" config --quiet
if [[ -e "$RTC/compose.native.yml" || -L "$RTC/compose.native.yml" ]]; then
    [[ ! -L "$RTC/compose.native.yml" ]] && cmp -s "$backup/compose.native.yml" "$RTC/compose.native.yml" || { echo "Existing native overlay differs; review before uninstalling" >&2; exit 2; }
fi
# Refuse to replace a configuration edited since the snapshot.
cmp -s mautrix-whatsapp/config.yaml "$backup/config.yaml" || { echo "Bridge config changed during preparation" >&2; exit 2; }
"${combined[@]}" stop -t 75 mautrix-whatsapp-call-worker mautrix-whatsapp-call-provisioner
"${combined[@]}" stop -t 75 mautrix-whatsapp
python3 -B "$RTC/uninstall-config.py" --replace "$backup/config.stock.yaml" "$ROOT/mautrix-whatsapp/config.yaml"
# Only remove stopped call-specific containers; never remove their volumes.
"${combined[@]}" rm -f mautrix-whatsapp-call-worker mautrix-whatsapp-call-provisioner
"${base[@]}" up -d --no-deps --force-recreate mautrix-whatsapp
python3 -B "$RTC/uninstall-config.py" --publish-native "$backup/compose.native.yml" "$RTC/compose.native.yml"
"${base[@]}" -f "$RTC/compose.native.yml" ps mautrix-whatsapp synapse livekit lk-jwt-service
printf 'Stock WhatsApp bridge started. Verify messages and encryption before discarding recovery backups.\nUse -f mautrix-whatsapp-call/compose.native.yml instead of the call overlay for native MatrixRTC.\n'
printf 'Recovery files retained: %s\n' "$backup"
