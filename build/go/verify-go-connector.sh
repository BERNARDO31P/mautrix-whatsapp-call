#!/usr/bin/env bash
# Compile the connector in a verified isolated Go candidate. This does not
# publish a release, enroll a device, or alter the installed Rust fallback.
set -Eeuo pipefail
if [[ $# != 4 ]]; then
  echo 'Usage: verify-go-connector.sh STAGED_BRIDGE MUSL_COMPILER NATIVE_MUSL_OPUS_LIB_DIRECTORY EMPTY_OUTPUT_DIRECTORY' >&2
  exit 2
fi
base=$(cd "$(dirname "$0")" && pwd -P)
source "$base/go-runtime/opus-link.sh"
candidate=$(cd "$1" && pwd -P)
cc=$(realpath -e "$2")
opus=$(cd "$3" && pwd -P)
output=$(cd "$4" && pwd -P)
test -d "$candidate/cmd/mautrix-whatsapp"
test -x "$cc"
test -f "$opus/libopus.a"
test -z "$(find "$output" -mindepth 1 -maxdepth 1 -print -quit)"
export GOTOOLCHAIN=local GOPROXY=off
test "$(go env GOVERSION)" = go1.27.5
cd "$candidate"
link=$(go_opus_link_dir "$opus") || { echo "Could not prepare the pinned Opus link cache." >&2; exit 3; }
env CC="$cc" CXX="$cc" CGO_ENABLED=1 GOOS=linux GOARCH=amd64 CGO_LDFLAGS="-L \"$link\"" \
    go build -p 3 -mod=readonly -buildvcs=false -tags 'goolm,netgo,osusergo,liveopus' -trimpath \
    -ldflags='-linkmode external -extldflags "-static"' \
    -o "$output/mautrix-whatsapp-call-bridge" ./cmd/mautrix-whatsapp
readelf -l "$output/mautrix-whatsapp-call-bridge" > "$output/elf.txt"
if grep -q 'INTERP' "$output/elf.txt"; then
  echo 'The connector unexpectedly requires a dynamic ELF interpreter.' >&2
  exit 3
fi
"$output/mautrix-whatsapp-call-bridge" --version > "$output/version.txt"
(cd "$output"; sha256sum mautrix-whatsapp-call-bridge > SHA256SUMS)
printf 'Go connector build and version check: PASS\n'
