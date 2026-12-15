#!/usr/bin/env bash
# Operates only on the current WSL user's mautrix-whatsapp-call build cache.
set -euo pipefail
shopt -s nullglob
mode=${1:---preview}
[[ $# -le 1 && ( $mode == --preview || $mode == --apply ) ]] || exit 2
home=$(realpath -e -- "${HOME:?}")
[[ $home == "$HOME" && $home != / ]] || { echo 'WSL: refusing a redirected HOME.' >&2; exit 2; }
cache="$home/.cache/mautrix-whatsapp-call"
if [[ ! -e $cache && ! -L $cache ]]; then
    printf 'WSL: no project build cache at %s\n' "$cache"
    exit 0
fi
real_directory() {
    [[ -d $1 && ! -L $1 && $(realpath -e -- "$1") == "$1" ]]
}
real_directory "$cache" && [[ -O $cache ]] || {
    echo 'WSL: refusing a redirected or foreign project cache.' >&2
    exit 2
}
# Same lock used by the build. Refuse a missing lock rather than create
# files on preview or touch an unrecognized cache.
lock="$cache/build.lock"
[[ -f $lock && ! -L $lock && -O $lock ]] || {
    echo 'WSL: project build lock is missing or unsafe; nothing removed.' >&2
    exit 2
}
exec 9<"$lock"
flock -nx 9 || { echo 'WSL: build cache is in use; nothing removed.' >&2; exit 2; }

unmounted_tree() {
    local encoded decoded
    # Mount IDs and names in mountinfo also expose same-device bind mounts,
    # which st_dev and rm --one-file-system alone cannot distinguish.
    while read -r _ _ _ _ encoded _; do
        printf -v decoded '%b' "$encoded"
        [[ $decoded != "$1" && $decoded != "$1/"* ]] || return 1
    done </proc/self/mountinfo
}
candidates=()
runs="$cache/work/runs"
if real_directory "$runs" && [[ -O $runs ]]; then
    for run in "$runs"/build.*; do
        [[ ${run##*/} =~ ^build\.[A-Za-z0-9]{8}$ ]] || continue
        real_directory "$run" && [[ -O $run ]] || continue
        for name in source opus bin package; do
            child="$run/$name"
            if real_directory "$child" && [[ -O $child ]]; then
                candidates+=("$child")
            fi
        done
    done
fi
scratch="$cache/build-scratch-v1"
marker="$scratch/.mautrix-whatsapp-call-scratch"
if real_directory "$scratch" && [[ -O $scratch && -f $marker && ! -L $marker && -O $marker ]] &&
   [[ $(<"$marker") == 'mautrix-whatsapp-call scratch v1' ]]; then
    candidates+=("$scratch")
fi
# Check the entire plan before deletion, including mount points between
# $HOME and candidates. A mounted /home filesystem itself is legitimate.
for path in "${candidates[@]}"; do
    ancestor=$path
    while [[ $ancestor != "$home" ]]; do
        if ! unmounted_tree "$ancestor"; then
            printf 'WSL: refusing build scratch with a mount at or under %s\n' "$ancestor" >&2
            exit 2
        fi
        ancestor=${ancestor%/*}
    done
done
for path in "${candidates[@]}"; do
    if [[ $mode == --apply ]]; then
        real_directory "$path" && [[ -O $path ]] && unmounted_tree "$path" || exit 2
        rm -rf --one-file-system -- "$path"
        printf 'WSL REMOVED: %s\n' "$path"
    else
        printf 'WSL WOULD REMOVE: %s\n' "$path"
    fi
done
printf 'WSL matched directories: %s. Go tools, downloads, dependencies, compiler cache and build records preserved.\n' "${#candidates[@]}"
