#!/usr/bin/env bash
# Standard-library-only build tooling. The release builds this once using
# its already verified toolchain; standalone checks can use Go on PATH.
set -Eeuo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
scratch=
if [[ ${1:-} == --compile ]]; then
    [[ $# == 2 && $2 == /* ]] || exit 2
    output=$2
    shift 2
else
    if [[ -n ${MAUTRIX_WHATSAPP_BUILD_TOOL:-} ]]; then
        exec "$MAUTRIX_WHATSAPP_BUILD_TOOL" "$@"
    fi
    scratch=$(mktemp -d)
    trap 'rm -rf -- "$scratch"' EXIT
    output="$scratch/buildtool"
fi
if [[ -n ${scratch:-} ]]; then
    source "$here/find-verification-go.sh"
    go_cmd=$(find_verification_go "$(cd "$here/../../.." && pwd -P)")
else
    go_cmd=$(command -v go)
fi
(
    cd "$here/buildtool"
    env GOTOOLCHAIN=local GOWORK=off GOENV=off GOFLAGS= GO111MODULE=off CGO_ENABLED=0 \
        "$go_cmd" build -trimpath -buildvcs=false -o "$output" .
)
if [[ -n ${scratch:-} ]]; then
    "$output" "$@"
fi
