#!/usr/bin/env bash
# Go's cgo cache keys do not include the contents of a separately linked
# static archive. Use a stable path containing the verified library digest,
# across runs and without modifying the caller's input directory.
go_opus_link_dir() (
    set -Eeuo pipefail
    umask 077
    local input="$1/libopus.a" digest cache directory temp=""
    [[ -f "$input" && ! -L "$input" ]]
    digest="$(sha256sum < "$input")"
    digest="${digest%% *}"
    [[ "$digest" =~ ^[0-9a-f]{64}$ ]]
    cache="$(go env GOCACHE)"
    [[ "$cache" == /* && ! -L "$cache" ]]
    directory="$cache/mautrix-whatsapp-call-native/$digest"
    mkdir -p "$directory"
    [[ -d "$directory" && ! -L "$directory" && ! -L "${directory%/*}" && -O "$directory" ]]
    if [[ ! -e "$directory/libopus.a" ]]; then
        temp="$(mktemp "$directory/.opus.XXXXXXXX")"
        trap 'if [[ -n "$temp" ]]; then rm -f -- "$temp"; fi' EXIT
        cp -- "$input" "$temp"
        if [[ "$(sha256sum < "$temp" | cut -d ' ' -f1)" != "$digest" ]]; then
            echo "Pinned Opus input changed during preparation" >&2
            exit 2
        fi
        ln "$temp" "$directory/libopus.a" || [[ -f "$directory/libopus.a" ]]
    fi
    [[ -f "$directory/libopus.a" && ! -L "$directory/libopus.a" && -O "$directory/libopus.a" ]]
    [[ "$(sha256sum < "$directory/libopus.a" | cut -d ' ' -f1)" == "$digest" ]]
    printf '%s\n' "$directory"
)
