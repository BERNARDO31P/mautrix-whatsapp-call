#!/usr/bin/env bash
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
source "$ROOT/build/versions.env"

python3 -B "$ROOT/build/source-hashes.py" --check || {
    echo "Source checksum verification failed. See docs/BUILD.md for intentional source changes." >&2
    exit 20
}

# Both Go modules must use the same unmodified Whatsmeow version.
python3 -B - "$ROOT" <<'PYVERSIONS'
from pathlib import Path
import re, sys
root = Path(sys.argv[1])
modules = (root / "bridge/go.mod", root / "bridge/third_party/meowcaller/go.mod")
versions = [re.findall(r"(?m)^\s*(?:require\s+)?go\.mau\.fi/whatsmeow\s+(v[^\s]+)", p.read_text()) for p in modules]
if len(versions[0]) != 1 or versions[0] != versions[1]:
    raise SystemExit("Whatsmeow version mismatch between bridge and meowcaller")
PYVERSIONS

grep -F 'replace github.com/purpshell/meowcaller => ./third_party/meowcaller' "$ROOT/bridge/go.mod" >/dev/null
grep -F 'StartVoIPGroupCall' "$ROOT/bridge/pkg/connector/voip.go" >/dev/null
grep -F 'rejectMatrixRTCBridgeBotControlCall' "$ROOT/bridge/pkg/connector/matrixrtc_events.go" >/dev/null
grep -F 'CallKind::Group' "$ROOT/rtc/matrixrtc-worker/src/rtc.rs" >/dev/null
grep -F 'select_bot_control_room' "$ROOT/deployment/mautrix-whatsapp-call/migrate-rooms.sh" >/dev/null

# The canonical project name is mautrix-whatsapp-call. Reject the old typo in
# project-owned paths or text without embedding that typo literally here.
MISSPELLED_NAME="maut""ix-whatsapp-call"
MISSPELLED_ENV="MAUT""IX_WHATSAPP_CALL"
if find "$ROOT" -path "$ROOT/.git" -prune -o -name "*${MISSPELLED_NAME%%-whatsapp-call}"'*' -print -quit | grep -q .; then
    echo "Misspelled project path remains" >&2
    exit 23
fi
if grep -RIl --binary-files=without-match --exclude-dir=.git --exclude-dir=dist --exclude-dir=target --exclude-dir=__pycache__ -e "$MISSPELLED_NAME" -e "$MISSPELLED_ENV" -- "$ROOT" | grep -q .; then
    echo "Misspelled project name remains in repository content" >&2
    exit 24
fi

# Source distributions must not contain intermediate patch sets.
if [[ -d "$ROOT/patches" || -f "$ROOT/FULL-SOURCE.md" ]]; then
    echo "Intermediate patch sets remain" >&2
    exit 25
fi

# On a Git checkout, reject files that belong in caches, releases, runtime state
# or local developer state even if someone bypassed .gitignore.
GIT_ROOT="$(git -C "$ROOT" rev-parse --show-toplevel 2>/dev/null)" || GIT_ROOT=""
if [[ -n "$GIT_ROOT" && "$(cd "$GIT_ROOT" && pwd -P)" == "$ROOT" ]]; then
    python3 - "$ROOT" <<'PYHYGIENE'
from pathlib import Path
import subprocess, sys
root = Path(sys.argv[1])
tracked = subprocess.check_output(["git", "-C", str(root), "ls-files", "-z"]).split(b"\0")
for raw in tracked:
    if not raw:
        continue
    rel = raw.decode("utf-8", "surrogateescape")
    parts = Path(rel).parts
    name = Path(rel).name
    forbidden_parts = {"dist", "target", ".cache", "generated", "worker-state", "__pycache__", "node_modules"}
    forbidden_suffixes = (".zip", ".tar", ".tar.gz", ".tgz", ".xz", ".7z", ".o", ".obj", ".a", ".so", ".dylib", ".dll", ".exe", ".pem", ".key", ".p12", ".pfx", ".db", ".sqlite", ".sqlite3", ".pyc", ".pyo")
    if any(part in forbidden_parts for part in parts) or name == ".env" or name.startswith(".env.") and name != ".env.example" or rel.endswith(forbidden_suffixes) or (root / rel).is_symlink():
        raise SystemExit(f"Forbidden generated/runtime artifact is tracked: {rel}")
PYHYGIENE
fi

while IFS= read -r -d '' script; do bash -n "$script"; done < <(find "$ROOT/build" "$ROOT/bootstrap" "$ROOT/deployment" "$ROOT/tests" -type f -name '*.sh' -print0)
python3 - "$ROOT/deployment/mautrix-whatsapp-call" "$ROOT/tests" "$ROOT/build" <<'PYCODE'
from pathlib import Path
import sys
for base in map(Path, sys.argv[1:]):
    for path in base.rglob("*.py"):
        compile(path.read_text(encoding="utf-8"), str(path), "exec")
PYCODE
python3 - "$ROOT/deployment/mautrix-whatsapp-call/compose.yml" "$ROOT/deployment/mautrix-whatsapp-call/synapse-additions.yaml" <<'PY'
import sys,yaml
for path in sys.argv[1:]:
    with open(path,'r',encoding='utf-8') as f: yaml.safe_load(f)
PY

echo "mautrix-whatsapp-call source verification: PASS"
