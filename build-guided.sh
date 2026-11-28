#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
[[ -t 0 ]] || { echo "For unattended builds, run bash build/build.sh." >&2; exit 2; }
[[ "$(uname -m)" == x86_64 ]] || { echo "An AMD64 Linux build host is required." >&2; exit 2; }
command -v apt-get >/dev/null || { echo "Use a Debian or Ubuntu build host." >&2; exit 2; }
printf 'mautrix-whatsapp-call source build\n\nThe build installs missing dependencies and downloads pinned toolchains.\n'
cache="${MAUTRIX_WHATSAPP_CALL_CACHE:-$HOME/.cache/mautrix-whatsapp-call}"
output="${MAUTRIX_WHATSAPP_CALL_DIST:-$ROOT/dist}"
cpus="$(nproc 2>/dev/null || echo 2)"
(( cpus <= 4 )) || cpus=4
jobs="${MAUTRIX_WHATSAPP_CALL_BUILD_JOBS:-$cpus}"
printf 'Cache: %s\nOutput: %s\nJobs: %s\n' "$cache" "$output" "$jobs"
read -r -p "Customize build settings? [y/N] " customize
if [[ "$customize" == y || "$customize" == Y || "$customize" == yes ]]; then
    read -r -p "Build cache [$cache]: " value; cache="${value:-$cache}"
    read -r -p "Output directory [$output]: " value; output="${value:-$output}"
    read -r -p "Parallel jobs [$jobs]: " value; jobs="${value:-$jobs}"
fi
[[ "$jobs" =~ ^[1-9][0-9]{0,2}$ ]] && (( jobs <= 256 )) || { echo "Jobs must be between 1 and 256." >&2; exit 2; }
printf '\nCache: %s\nOutput: %s\nJobs: %s\n' "$cache" "$output" "$jobs"
read -r -p "Install missing dependencies and build? [y/N] " answer
[[ "$answer" == y || "$answer" == Y || "$answer" == yes ]] || exit 0
MAUTRIX_WHATSAPP_CALL_CACHE="$cache" MAUTRIX_WHATSAPP_CALL_DIST="$output" \
    MAUTRIX_WHATSAPP_CALL_BUILD_JOBS="$jobs" bash "$ROOT/build/build.sh"
printf '\nRuntime ZIP and checksum: %s\n' "$output"
