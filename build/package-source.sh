#!/usr/bin/env bash
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
OUT="${1:-$ROOT/dist/mautrix-whatsapp-call-source.zip}"

# Publish only the verified committed tree. A denylist copy of a local
# directory can inadvertently include credentials or runtime state.
GIT_ROOT="$(git -C "$ROOT" rev-parse --show-toplevel 2>/dev/null)" || GIT_ROOT=""
if [[ -z "$GIT_ROOT" || "$(cd "$GIT_ROOT" && pwd -P)" != "$ROOT" ]]; then
    echo "Source packaging requires the project's own Git checkout" >&2
    exit 2
fi
git -C "$ROOT" rev-parse --verify HEAD >/dev/null
[[ -z "$(git -C "$ROOT" status --porcelain --untracked-files=normal)" ]] || {
    echo "Commit or remove local changes before packaging source" >&2; exit 2;
}
bash "$ROOT/build/verify-source.sh"
mkdir -p "$(dirname "$OUT")"
rm -f "$OUT" "$OUT.sha256"
git -C "$ROOT" archive --format=zip --prefix="mautrix-whatsapp-call/" --output="$OUT" HEAD

(
    cd "$(dirname "$OUT")"
    sha256sum -- "$(basename "$OUT")" > "$(basename "$OUT").sha256"
)
echo "Source package: $OUT"
