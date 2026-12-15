#!/usr/bin/env bash
# Validate the canonical source layout. Pinned third-party media inputs are
# reconstructed and checked independently by the worker verification step.
set -Eeuo pipefail
[[ $# == 1 ]] || exit 2
base=$(cd "$1" && pwd -P)
for path in bridge/go.mod bridge/go.sum bridge/cmd/matrixrtc-go-worker/main.go \
            bridge/third_party/livekit-matrixrtc/LICENSE build/input-digest.sh \
            build/go/go-runtime/buildtool/main.go build/go/go-runtime/run-buildtool.sh \
            build/versions.env build/prepare-opus.sh build/paths.sh \
            licenses/AGPL-3.0.txt licenses/MAUTRIX-LICENSE-EXCEPTIONS.txt \
            licenses/MEOWCALLER-MIT.txt licenses/OPUS-BSD.txt; do
    [[ -f "$base/$path" && ! -L "$base/$path" ]] || { printf 'Missing canonical Go source: %s\n' "$path" >&2; exit 3; }
done
unexpected=$(find "$base/bridge" -type f \( -name '*.rs' -o -name Cargo.toml -o -name Cargo.lock \) -print -quit)
[[ -z "$unexpected" && ! -e "$base/rtc" ]] || { echo 'The release checkout still contains a native Rust worker tree.' >&2; exit 3; }
