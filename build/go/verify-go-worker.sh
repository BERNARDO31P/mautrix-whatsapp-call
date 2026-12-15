#!/usr/bin/env bash
# Verify and build the Go worker without changing any installed services.
set -Eeuo pipefail
if [[ $# != 4 && $# != 6 ]]; then
  echo 'Usage: verify-go-worker.sh STAGED_BRIDGE VERIFIED_PATCHED_SDK NATIVE_OPUS_LIB_DIRECTORY EMPTY_OUTPUT_DIRECTORY [MUSL_COMPILER MUSL_OPUS_LIB_DIRECTORY]' >&2
  exit 2
fi
base=$(cd "$(dirname "$0")" && pwd -P)
source "$base/go-runtime/opus-link.sh"
candidate=$(cd "$1" && pwd -P)
sdk=$(cd "$2" && pwd -P)
opus=$(cd "$3" && pwd -P)
output=$(cd "$4" && pwd -P)
test -z "$(find "$output" -mindepth 1 -maxdepth 1 -print -quit)"
test -d "$candidate/cmd/matrixrtc-go-worker"
test -f "$opus/libopus.a"
if (( $# == 6 )); then
  cc=$(realpath -e "$5")
  musl_opus=$(cd "$6" && pwd -P)
fi
export GOTOOLCHAIN=local GOPROXY=off CGO_ENABLED=1 GOWORK=off GOENV=off
expected_go=go1.27.5
test "$(go env GOVERSION)" = "$expected_go"
temp=$(mktemp -d)
trap 'rm -rf -- "$temp"' EXIT
cd "$candidate"
buildtool() { bash "$base/go-runtime/run-buildtool.sh" "$@"; }
upstream=$(go mod download -json github.com/livekit/server-sdk-go/v2@v2.20.1 | buildtool livekit-zip)
buildtool materialize-livekit "$upstream" "$temp/sdk"
for p in livekit-pinned-signalling livekit-track-binding livekit-track-envelope livekit-recv-orientation livekit-timed-video livekit-checked-mute livekit-owner-managed-recovery livekit-pinned-handshake-status; do
  git -C "$temp/sdk" apply --check "$base/dependencies/$p.patch"
  git -C "$temp/sdk" apply "$base/dependencies/$p.patch"
done
diff -qr -- "$temp/sdk" "$sdk"
go list -m -json github.com/livekit/server-sdk-go/v2 | buildtool verify-livekit-replace "$sdk"
native_link=$(go_opus_link_dir "$opus") || { echo "Could not prepare the pinned Opus link cache." >&2; exit 3; }
export CGO_LDFLAGS="-L \"$native_link\"" MATRIXRTC_REQUIRE_FFMPEG=1
tags='goolm liveopus livekit_pinned'
test_jobs="${MAUTRIX_WHATSAPP_GO_TEST_JOBS:-3}"
[[ "$test_jobs" =~ ^[1-9][0-9]?$ ]] && (( test_jobs <= 32 )) || exit 2
go test -tags "$tags" -mod=readonly -race -p "$test_jobs" -count=1 -v \
  ./pkg/matrixrtc/... \
  ./cmd/matrixrtc-go-worker >"$output/test-results.txt" 2>&1 || {
    grep -Ein -B 3 -A 2 '(no space left|undefined:|cannot |# go\.|link:|compile:|resource temporarily unavailable|--- FAIL:)' "$output/test-results.txt" | head -n 35 >&2 || true
    if [[ -n "${MAUTRIX_WHATSAPP_GO_BUILD_EVIDENCE:-}" ]]; then
        failed="${MAUTRIX_WHATSAPP_GO_BUILD_EVIDENCE}-failed-worker-tests.log"
        (umask 077; set -o noclobber; cat "$output/test-results.txt" > "$failed") || true
    fi
    tail -n 45 "$output/test-results.txt" >&2
    exit 3
  }
buildtool verify-parity-tests "$output/test-results.txt"
if (( $# == 6 )); then
  test -x "$cc"
  test -f "$musl_opus/libopus.a"
  link=$(go_opus_link_dir "$musl_opus") || { echo "Could not prepare the pinned Opus link cache." >&2; exit 3; }
  env CC="$cc" CXX="$cc" CGO_ENABLED=1 GOOS=linux GOARCH=amd64 CGO_LDFLAGS="-L \"$link\"" \
    go build -tags "$tags netgo osusergo" -mod=readonly -trimpath -buildvcs=false -p 3 \
      -ldflags='-linkmode external -extldflags "-static"' -o "$output/matrixrtc-go-worker" ./cmd/matrixrtc-go-worker
  readelf -l "$output/matrixrtc-go-worker" >"$output/elf.txt"
  if grep -q INTERP "$output/elf.txt"; then
    echo 'The Go worker unexpectedly requires a dynamic ELF interpreter.' >&2
    exit 3
  fi
else
  go build -tags "$tags" -mod=readonly -trimpath -buildvcs=false -p 3 \
    -o "$output/matrixrtc-go-worker" ./cmd/matrixrtc-go-worker
fi
"$output/matrixrtc-go-worker" tls-self-test
"$output/matrixrtc-go-worker" wire-self-test
(cd "$output"; sha256sum matrixrtc-go-worker > SHA256SUMS)
go version -m "$output/matrixrtc-go-worker" | sed "1s|^[^:]*:|matrixrtc-go-worker:|" >"$output/build-info.txt"
printf 'Go worker build and offline tests: PASS\n'
