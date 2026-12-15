#!/usr/bin/env bash
# Build both Go executables and assemble the verified Go
# runtime. No installer, service change, or native state access is performed.
set -Eeuo pipefail
if [[ $# != 7 ]]; then
  echo 'Usage: assemble-runtime.sh SOURCE BRIDGE_MODULE LIVEKIT_SDK NATIVE_OPUS_LIB MUSL_GCC MUSL_OPUS_LIB RELEASE_DIRECTORY_OR_EMPTY' >&2
  exit 2
fi
here=$(cd "$(dirname "$0")" && pwd -P)
base=$(cd "$1" && pwd -P)
source_dir=$(cd "$2" && pwd -P)
sdk=$(cd "$3" && pwd -P)
native=$(cd "$4" && pwd -P)
compiler=$(realpath -e "$5")
musl=$(cd "$6" && pwd -P)
output="$7"
bash "$here/go-runtime/check-base-source.sh" "$base"
if [[ -z "$output" ]]; then
  # Same default Downloads layout as the installed bridge.
  source "$base/build/paths.sh"
  output="$(project_downloads_root)/release"
fi
test -d "$source_dir/pkg/matrixrtc/workeripc"
test -f "$sdk/LICENSE"
mkdir -p "$output"
output=$(cd "$output" && pwd -P)
work=$(mktemp -d)
revision_args=()
if [[ -n "${MAUTRIX_WHATSAPP_GO_SOURCE_REVISION:-}" ]]; then
    source "$base/build/versions.env"
    [[ ${MAUTRIX_BASE_COMMIT:-} =~ ^[0-9a-f]{40}$ ]]
    [[ ${MAUTRIX_STOCK_LAUNCHER_SHA256:-} =~ ^[0-9a-f]{64}$ ]]
    revision_args=(--source-revision "$MAUTRIX_WHATSAPP_GO_SOURCE_REVISION" --bridge-base-revision "$MAUTRIX_BASE_COMMIT"
                   --bridge-stock-launcher-sha256 "$MAUTRIX_STOCK_LAUNCHER_SHA256")
fi
publish=""
trap 'rm -rf -- "$work"; if [[ -n "$publish" ]]; then rm -rf -- "$publish"; fi' EXIT
mkdir "$work/worker" "$work/bridge"
buildtool() { bash "$here/go-runtime/run-buildtool.sh" "$@"; }
digest() { buildtool source-digest "$source_dir" "$here"; }
before=$(digest)
bash "$here/verify-go-worker.sh" "$source_dir" "$sdk" "$native" "$work/worker" "$compiler" "$musl" | tee "$work/worker.log"
bash "$here/verify-go-connector.sh" "$source_dir" "$compiler" "$musl" "$work/bridge" | tee "$work/bridge.log"
[[ "$before" == "$(digest)" ]]
(cd "$source_dir"; GOWORK=off GOENV=off GOTOOLCHAIN=local GOPROXY=off go mod verify)
[[ "$before" == "$(digest)" ]]
name="mautrix-whatsapp-call-$(date -u +%Y%m%d-%H%M%S)"
archive="$work/$name.zip"
buildtool package --archive "$archive" --runtime "$here/go-runtime" \
  --license-root "$base" --sdk-license "$sdk/LICENSE" --bridge "$work/bridge/mautrix-whatsapp-call-bridge" \
  --worker "$work/worker/matrixrtc-go-worker" --tests "$work/worker/test-results.txt" --source-digest "$before" \
  --worker-proof "$work/worker.log" --bridge-proof "$work/bridge.log" "${revision_args[@]}"
exec 8>"$output/.go-runtime-release.lock"
flock -x 8
[[ ! -e "$output/$name.zip" && ! -L "$output/$name.zip" && ! -e "$output/$name.zip.sha256" && ! -L "$output/$name.zip.sha256" ]]
publish=$(mktemp -d "$output/.go-runtime-publish.XXXXXXXX")
cp -- "$archive" "$publish/$name.zip"
(cd "$publish"; sha256sum "$name.zip" > "$name.zip.sha256"; sha256sum -c "$name.zip.sha256")
buildtool verify "$publish/$name.zip"
[[ "$before" == "$(digest)" ]]
if [[ -n "${MAUTRIX_WHATSAPP_GO_BUILD_EVIDENCE:-}" ]]; then
    evidence="$MAUTRIX_WHATSAPP_GO_BUILD_EVIDENCE"
    [[ "$evidence" == /* && ! -e "$evidence" && ! -L "$evidence" ]]
    mkdir -m 0700 -- "$evidence"
    cp -- "$work/worker/test-results.txt" "$evidence/go-tests.log"
    cp -- "$work/worker.log" "$evidence/worker-build.log"
    cp -- "$work/bridge.log" "$evidence/bridge-build.log"
    cp -- "$work/bridge/version.txt" "$evidence/bridge-version.txt"
    cp -- "$work/worker/elf.txt" "$evidence/worker-elf.txt"
    cp -- "$work/bridge/elf.txt" "$evidence/bridge-elf.txt"
    cp -- "$publish/$name.zip.sha256" "$evidence/package.sha256"
    buildtool extract-record "$publish/$name.zip" "$evidence/BUILD-RECORD.json"
    chmod 0600 -- "$evidence"/*
fi
ln -- "$publish/$name.zip.sha256" "$output/$name.zip.sha256"
if ! ln -- "$publish/$name.zip" "$output/$name.zip"; then
  if [[ "$output/$name.zip.sha256" -ef "$publish/$name.zip.sha256" ]]; then
    rm -- "$output/$name.zip.sha256"
  fi
  exit 21
fi
printf 'Verified Go runtime: %s\n' "$output/$name.zip"
