#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)
script="$repo/deployment/mautrix-whatsapp-call/server-cleanup.sh"
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
export HOME="$tmp/home" PATH="$tmp/bin:$PATH"
unset DOCKER_HOST DOCKER_CONTEXT
base="$HOME/Downloads/mautrix-whatsapp-call/release"
project="$tmp/project"
config="$project/mautrix-whatsapp-call/go/config"
mkdir -p "$base" "$config" "$tmp/bin"
active=mautrix-whatsapp-call-go-20261214-225150
referenced=mautrix-whatsapp-call-20261213-195409
recent=mautrix-whatsapp-call-go-20261215-091000
old=mautrix-whatsapp-call-go-20261212-110000
modified=mautrix-whatsapp-call-go-20261211-110000
changed=mautrix-whatsapp-call-go-20261210-110000
mounted=mautrix-whatsapp-call-go-20261209-110000
export REF="$base/$referenced/bridge" MOUNT="$base/$mounted/nested" GOSERVICE=1
cat > "$tmp/bin/docker" <<'MOCK'
#!/usr/bin/env bash
case "$1" in
  context) echo unix:///var/run/docker.sock ;;
  ps) echo aabbccddeeff ;;
  inspect) printf '%s\n' "$REF"; if [[ $GOSERVICE == 1 ]]; then echo mautrix-whatsapp-call-go-worker; fi ;;
  *) exit 99 ;;
esac
MOCK
cat > "$tmp/bin/findmnt" <<'MOCK'
#!/usr/bin/env bash
jq -n --arg m "$MOUNT" '{filesystems:[{target:"/"},{target:$m}]}'
MOCK
chmod +x "$tmp/bin/docker" "$tmp/bin/findmnt"
jq -n --arg p "$base/$active" '{verified_go_artifact_dir:$p}' > "$config/cutover-overlay-plan.json"
cd "$base"
package() {
    mkdir -p "$1/sub"
    printf 'release\n' > "$1/sub/file"
    (cd "$1"; sha256sum sub/file >SHA256SUMS)
    zip -qr "$1.zip" "$1"
}
for id in "$old" "$modified" "$changed" "$mounted"; do package "$id"; done
mkdir "$active"
touch "$active.zip" "$referenced.zip" "$recent.zip" "$old.zip.sha256"
touch "$modified/untracked"
printf 'local edit\n' >> "$changed/sub/file"
touch unrelated.zip mautrix-whatsapp-call-discovery-report.zip
ln -s unrelated.zip mautrix-whatsapp-call-route-review.zip
args=(--project-directory "$project" --keep 1 --include-extracted --include-diagnostics)
out=$(bash "$script" "${args[@]}")
grep -Fq "Would remove: $old.zip" <<< "$out"
test -e "$old.zip"; test -e "$old/sub/file"
bash "$script" "${args[@]}" --apply
test ! -e "$old.zip"; test ! -e "$old.zip.sha256"; test ! -e "$old"
test ! -e mautrix-whatsapp-call-discovery-report.zip
test -e "$active.zip"; test -e "$recent.zip"; test -e "$referenced.zip"
test -e "$modified/untracked"; test -e "$modified.zip"
test -e "$changed/sub/file"; test -e "$changed.zip"; test -e "$mounted.zip"
test -e unrelated.zip; test -L mautrix-whatsapp-call-route-review.zip
rm "$config/cutover-overlay-plan.json"
out=$(bash "$script" --project-directory "$project" --keep 0 --apply)
grep -q 'no recorded release pin' <<< "$out"
test -e "$recent.zip"
if DOCKER_HOST=tcp://example.invalid bash "$script" "${args[@]}" --apply; then exit 1; fi
test -e "$recent.zip"
echo 'Server cleanup regressions: PASS'
