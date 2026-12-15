#!/usr/bin/env bash
set -Eeuo pipefail
declare -A required=(
  [flock]=util-linux [awk]=mawk [git]=git [curl]=curl [tar]=tar
  [sha256sum]=coreutils [realpath]=coreutils [cc]=build-essential [musl-gcc]=musl-tools
  [make]=make [readelf]=binutils [ffmpeg]=ffmpeg
)
missing=()
for tool in flock awk git curl tar sha256sum realpath cc musl-gcc make readelf ffmpeg; do
  if ! command -v "$tool" >/dev/null; then
    printf 'Required Go build command is missing: %s\n' "$tool" >&2
    missing+=("${required[$tool]}")
  fi
done
if (( ${#missing[@]} == 0 )); then
  exit 0
fi
if [[ "${MAUTRIX_WHATSAPP_GO_INSTALL_DEPS:-0}" != 1 ]] || ! command -v apt-get >/dev/null; then
  echo 'Install the listed operating-system build tools, or opt in to automatic package setup on Ubuntu or Debian.' >&2
  exit 2
fi
sudo_cmd=()
if [[ $(id -u) != 0 ]]; then
  command -v sudo >/dev/null || { echo 'Package setup requires sudo.' >&2; exit 2; }
  sudo_cmd=(sudo)
fi
mapfile -t packages < <(printf '%s\n' "${missing[@]}" | sort -u)
"${sudo_cmd[@]}" apt-get update
"${sudo_cmd[@]}" apt-get install -y --no-install-recommends -- "${packages[@]}"
for tool in "${!required[@]}"; do
  command -v "$tool" >/dev/null || { echo "Package setup did not supply $tool." >&2; exit 2; }
done
