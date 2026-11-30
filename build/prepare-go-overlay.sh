#!/usr/bin/env bash
# Called after the original modules have passed go mod download/verify.
set -Eeuo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BRIDGE="${1:?bridge source directory required}"
MEOW="${2:?meowcaller source directory required}"
WORK="${3:?private build directory required}"
MANIFEST="$SCRIPT_DIR/dependency-overlays/whatsmeow-presence.json"
MODULE="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["module"])' "$MANIFEST")"
VERSION="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["version"])' "$MANIFEST")"
OVERLAY="$WORK/whatsmeow"
# Resolve the selected module in both original graphs, not just the
# requested version, and reject pre-existing replacement directives.
resolve_original() (
    cd "$1"
    go list -m -json "$MODULE" | python3 -c 'import json,sys; from pathlib import Path
m=json.load(sys.stdin)
if m.get("Path") != sys.argv[1] or m.get("Version") != sys.argv[2] or m.get("Replace") or not m.get("Dir"):
    sys.exit("Unexpected selected Whatsmeow dependency")
print(Path(m["Dir"]).resolve(strict=True))' "$MODULE" "$VERSION"
)
ORIGINAL="$(resolve_original "$BRIDGE")"
[[ "$(resolve_original "$MEOW")" == "$ORIGINAL" ]] || { echo "Whatsmeow module graphs disagree" >&2; exit 20; }
python3 -B "$SCRIPT_DIR/prepare-whatsmeow-overlay.py" "$ORIGINAL" "$OVERLAY" "$VERSION"
prepare_modfile() (
    cd "$1"
    local modfile="$2" sumfile="${2%.mod}.sum"
    [[ ! -e "$modfile" && ! -L "$modfile" && ! -e "$sumfile" && ! -L "$sumfile" ]]
    cp go.mod "$modfile"
    cp go.sum "$sumfile"
    go mod edit -modfile="$modfile" -replace="$MODULE@$VERSION=$OVERLAY"
    go list -modfile="$modfile" -m -json "$MODULE" | python3 -c 'import json,sys; from pathlib import Path
m=json.load(sys.stdin); r=m.get("Replace", {})
if m.get("Path") != sys.argv[1] or m.get("Version") != sys.argv[2] or not r.get("Dir") or Path(r["Dir"]).resolve() != Path(sys.argv[3]).resolve():
    sys.exit("Build did not resolve the reviewed Whatsmeow overlay")' "$MODULE" "$VERSION" "$OVERLAY"
    cmp -s go.sum "$sumfile"
)
prepare_modfile "$BRIDGE" "$WORK/bridge.mod"
prepare_modfile "$MEOW" "$WORK/meowcaller.mod"
# Preserve the exact alternate module inputs for post-build verification.
sha256sum "$WORK/bridge.mod" "$WORK/bridge.sum" "$WORK/meowcaller.mod" "$WORK/meowcaller.sum" > "$WORK/go-overlay.sha256"
python3 -B - "$SCRIPT_DIR" "$OVERLAY" <<'PY'
import runpy, sys
from pathlib import Path
print(runpy.run_path(str(Path(sys.argv[1]) / "source-hashes.py"))["tree_hash"](Path(sys.argv[2])))
PY
