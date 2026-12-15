#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"
source "$root/build/paths.sh"
export HOME="/fixture/user home"
xdg-user-dir() { printf '%s\n' "${TEST_DOWNLOADS:-}"; }
for location in "" relative "$HOME"; do
    TEST_DOWNLOADS="$location"
    [[ "$(project_downloads_root)" = "$HOME/Downloads/mautrix-whatsapp-call" ]]
done
TEST_DOWNLOADS="/fixture/custom downloads/"
[[ "$(project_downloads_root)" = "/fixture/custom downloads/mautrix-whatsapp-call" ]]
printf 'Project download paths: PASS\n'
