#!/usr/bin/env bash
# Supplies the pinned Go toolchain under the existing bridge build-cache lock.
# stdout is the selected toolchain; all notices go to stderr.
set -Eeuo pipefail
[[ $# == 2 ]] || { echo 'Usage: prepare-go-toolchain.sh VERIFIED_SOURCE BUILD_CACHE' >&2; exit 2; }
base=$(cd "$1" && pwd -P)
cache=$(cd "$2" && pwd -P)
bash "$(dirname "${BASH_SOURCE[0]}")/check-base-source.sh" "$base"
source "$base/build/versions.env"
[[ $(uname -s) == Linux && $(uname -m) == x86_64 ]] || { echo 'This release target requires Linux x86-64.' >&2; exit 2; }
mkdir -p "$cache/tools" "$cache/downloads"
matches() {
  [[ ! -L "$1" && -d "$1" && -x "$1/bin/go" ]] &&
    [[ $(bash "$base/build/input-digest.sh" "$1") == "$GO_INPUT_TREE_SHA256" ]]
}
go_root="$cache/tools/go"
if matches "$go_root"; then
  echo "Reusing verified Go $GO_VERSION." >&2
  printf '%s\n' "$go_root"
  exit 0
fi
# Check the versioned path even if the old unversioned installation was
# removed. Otherwise a healthy versioned copy becomes a needless download.
versioned="$cache/tools/go-$GO_VERSION"
if matches "$versioned"; then
  echo "Reusing verified Go $GO_VERSION." >&2
  printf '%s\n' "$versioned"
  exit 0
fi
if [[ -e "$versioned" || -L "$versioned" ]]; then
  echo "The pinned Go toolchain at $versioned did not verify; no existing files changed." >&2
  exit 3
fi
if [[ -e "$go_root" || -L "$go_root" ]]; then
  # Older bridge releases may still depend on tools/go. Do not overwrite it.
  go_root="$versioned"
fi
archive="$cache/downloads/go$GO_VERSION.linux-amd64.tar.gz"
partial="$archive.partial"
valid_archive() {
  [[ ! -L "$1" && -f "$1" ]] &&
    [[ "$(sha256sum < "$1")" == "$GO_SHA256  -" ]]
}
work=''
trap 'if [[ -n "$work" ]]; then rm -rf -- "$work"; fi' EXIT
if ! valid_archive "$archive"; then
  if [[ -e "$archive" || -L "$archive" ]]; then
    echo "Cached Go archive failed verification: $archive. It was not overwritten." >&2
    exit 3
  fi
  if [[ -L "$partial" || ( -e "$partial" && ! -f "$partial" ) ]]; then
    echo "Unexpected Go download path: $partial." >&2
    exit 3
  fi
  if ! valid_archive "$partial"; then
    curl --proto '=https' --proto-redir '=https' --fail --location --retry 4 --retry-delay 2 \
      --continue-at - --output "$partial" "https://go.dev/dl/go$GO_VERSION.linux-amd64.tar.gz" >&2
    valid_archive "$partial" || { echo "Downloaded Go archive failed verification: $partial." >&2; exit 3; }
  fi
  ln -- "$partial" "$archive"
  rm -- "$partial"
fi
work=$(mktemp -d "$cache/tools/.go-toolchain.XXXXXXXX")
tar -xzf "$archive" -C "$work"
matches "$work/go" || { echo 'Extracted Go toolchain failed verification.' >&2; exit 3; }
# Do not allow mv to choose a child path if the destination unexpectedly exists.
mv -nT -- "$work/go" "$go_root"
[[ ! -e "$work/go" ]] || { echo 'Go toolchain destination appeared during preparation.' >&2; exit 3; }
printf '%s\n' "$go_root"
