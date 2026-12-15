#!/usr/bin/env bash
# Build both Go commands in the exact committed source, in the existing
# project cache, with the standard Downloads/release output by default.
set -Eeuo pipefail
[[ $# -le 1 ]] || { echo 'Usage: build/build.sh [RELEASE_DIRECTORY]' >&2; exit 2; }
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)
output="${1:-${MAUTRIX_WHATSAPP_CALL_DIST:-}}"
if [[ -n "$output" ]]; then
    output="$(realpath -m -- "$output")"
fi
here="$root/build/go"
bash "$here/go-runtime/check-build-tools.sh"
jobs="${MAUTRIX_WHATSAPP_GO_BUILD_JOBS:-${MAUTRIX_WHATSAPP_CALL_BUILD_JOBS:-3}}"
[[ "$jobs" =~ ^[1-9][0-9]?$ ]] && (( jobs <= 32 )) || { echo 'Invalid Go build job count.' >&2; exit 2; }
cache="${MAUTRIX_WHATSAPP_CALL_CACHE:-$HOME/.cache/mautrix-whatsapp-call}"
mkdir -p -- "$cache"
cache=$(cd "$cache" && pwd -P)
[[ ! -L "$cache/build.lock" && ( ! -e "$cache/build.lock" || -f "$cache/build.lock" ) ]]
exec 9>>"$cache/build.lock"
flock -n -x 9 || { echo 'Another release build is using this cache.' >&2; exit 2; }
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
mkdir "$work/source"
revision=$(bash "$here/capture-source.sh" "$root" "$work/source")
printf 'Building committed source %s\n' "$revision"
export MAUTRIX_WHATSAPP_GO_SOURCE_REVISION="$revision"
checkout="$work/source"
here="$checkout/build/go"
bash "$here/go-runtime/check-base-source.sh" "$checkout"
goroot=$(bash "$here/go-runtime/prepare-go-toolchain.sh" "$checkout" "$cache")
export PATH="$goroot/bin:$PATH" GOTOOLCHAIN=local GOWORK=off GOENV=off
unset GOROOT GOFLAGS
export GOMODCACHE="$cache/go-mod" GOCACHE="$cache/go-build"
mkdir -p -- "$GOMODCACHE" "$GOCACHE"
GOMODCACHE=$(cd "$GOMODCACHE" && pwd -P)
GOCACHE=$(cd "$GOCACHE" && pwd -P)
[[ -O "$GOMODCACHE" && -O "$GOCACHE" ]] || { echo 'Go module and build caches must be owned by the build user.' >&2; exit 2; }
export MAUTRIX_WHATSAPP_BUILD_TOOL="$work/bridge-buildtool"
bash "$here/go-runtime/run-buildtool.sh" --compile "$MAUTRIX_WHATSAPP_BUILD_TOOL"
module="$checkout/bridge"
(
    cd "$module"
    module_input=$(sha256sum go.mod go.sum)
    CGO_ENABLED=1 go list -buildvcs=false -tags 'goolm liveopus livekit_pinned netgo osusergo' -mod=readonly -deps -test \
        ./cmd/{matrixrtc-go-worker,mautrix-whatsapp} ./pkg/matrixrtc/... >/dev/null
    # Package discovery only warms the selected build. Verification also
    # walks the full module metadata graph, including test-only ancestors.
    # Resolve that pinned graph before switching to strictly offline checks.
    go list -mod=readonly -m all >/dev/null
    # The local SDK replacement is compiled, but the verification step
    # also reconstructs it from the checksummed original upstream archive.
    # An explicit version fetches that archive despite the local replace.
    go mod download github.com/livekit/server-sdk-go/v2@v2.20.1
    GOPROXY=off go mod verify
    if [[ "$(sha256sum go.mod go.sum)" != "$module_input" ]]; then
        echo 'Go dependency preparation changed committed module metadata.' >&2
        exit 3
    fi
)
bash "$checkout/build/prepare-opus.sh" "$cache" "$work/opus" "$jobs" >"$work/opus.log" 2>&1 || {
    tail -n 50 "$work/opus.log" >&2
    exit 3
}
bash "$here/assemble-runtime.sh" "$checkout" "$module" "$module/third_party/livekit-matrixrtc" \
    "$work/opus/native/.libs" "$(command -v musl-gcc)" "$work/opus/musl/.libs" "$output"
