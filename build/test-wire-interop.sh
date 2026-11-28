#!/usr/bin/env bash
# Offline Go <-> Rust codec exchange. Uses the pinned toolchains from build.sh.
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BRIDGE_SRC="${1:-$ROOT/bridge}"
JOBS="${2:-${MAUTRIX_WHATSAPP_CALL_BUILD_JOBS:-}}"
GO_JOBS=() CARGO_JOBS=()
if [[ -n "$JOBS" ]]; then
    [[ "$JOBS" =~ ^[1-9][0-9]{0,2}$ ]] && (( JOBS <= 256 )) || {
        echo "Invalid build job count" >&2; exit 2;
    }
    GO_JOBS=(-p "$JOBS")
    CARGO_JOBS=(-j "$JOBS")
fi
WORK="$(mktemp -d)"
trap 'rm -rf -- "$WORK"' EXIT
export RTC_WIRE_INTEROP_DIR="$WORK"
(
    cd "$BRIDGE_SRC"
    # Build the same test executable once. Each exchange phase still runs
    # in a fresh process, with the package's working directory and timeout.
    go test -mod=readonly "${GO_JOBS[@]}" -c -o "$WORK/go-interop.test" ./pkg/connector/voipbridge/rtcwire
    cd pkg/connector/voipbridge/rtcwire
    "$WORK/go-interop.test" -test.count=1 -test.timeout=10m -test.run='^TestRTCWireInteropExport$'
)
[[ -s "$WORK/go.frames" ]]
(
    cd "$ROOT/rtc"
    cargo test --locked "${CARGO_JOBS[@]}" -p matrixrtc-whatsapp-worker --bin matrixrtc-whatsapp-worker protocol::interop_tests::cross_language_exchange -- --exact
)
[[ -s "$WORK/rust.frames" ]]
(
    cd "$BRIDGE_SRC/pkg/connector/voipbridge/rtcwire"
    "$WORK/go-interop.test" -test.count=1 -test.timeout=10m -test.run='^TestRTCWireInteropImport$'
)
[[ "$(cat "$WORK/go-import.ok")" == PASS ]]
echo "Go/Rust wire interoperability: PASS"
