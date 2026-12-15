#!/usr/bin/env bash
set -Eeuo pipefail
base=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)
bash "$base/build/go/go-runtime/check-base-source.sh" "$base"
source "$base/build/go/go-runtime/find-verification-go.sh"
go_cmd=$(find_verification_go "$base")
(cd "$base/build/go/go-runtime/buildtool"; env GOTOOLCHAIN=local GOWORK=off GOENV=off GOFLAGS= GO111MODULE=off CGO_ENABLED=0 "$go_cmd" test .)
(cd "$base/bridge"; env GOTOOLCHAIN=local GOWORK=off GOENV=off GOFLAGS= CGO_ENABLED=0 "$go_cmd" test -mod=readonly ./internal/releasecheck)
printf 'Canonical Go source and packaging regressions: PASS\n'
