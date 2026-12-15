#!/usr/bin/env bash
set -Eeuo pipefail
[[ $# == 1 ]] || { echo 'Usage: build/verify-package.sh RELEASE_ZIP' >&2; exit 2; }
base=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
exec bash "$base/go/go-runtime/run-buildtool.sh" verify "$1"
