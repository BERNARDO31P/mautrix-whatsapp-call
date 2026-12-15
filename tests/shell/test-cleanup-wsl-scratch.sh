#!/usr/bin/env bash
set -euo pipefail
helper=$(realpath -e -- "$(dirname -- "$0")/../../build/cleanup-wsl-scratch.sh")
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
export HOME="$tmp/home"
cache="$HOME/.cache/mautrix-whatsapp-call"
scratch="$cache/build-scratch-v1"
run="$cache/work/runs/build.abcdefgh"
mkdir -p -- "$scratch" "$run/source" "$run/opus" "$run/bin" "$run/package" "$cache/tools" "$cache/downloads" "$cache/go-build" "$cache/go-mod"
printf '%s\n' 'mautrix-whatsapp-call scratch v1' > "$scratch/.mautrix-whatsapp-call-scratch"
touch "$run/build.log" "$cache/build.lock"
mkdir "$tmp/external"
ln -s "$tmp/external" "$run/source/link"
output=$(bash "$helper")
[[ $output == *'WSL matched directories: 5.'* && -d $run/source && -d $scratch ]]
(
    flock -nx 9
    if bash "$helper" --apply; then echo 'Expected lock contention failure' >&2; exit 1; fi
) 9<"$cache/build.lock"
output=$(bash "$helper" --apply)
[[ $output == *'WSL matched directories: 5.'* && ! -e $run/source && ! -e $scratch && -d $tmp/external ]]
[[ -f $run/build.log && -d $cache/tools && -d $cache/downloads && -d $cache/go-build && -d $cache/go-mod ]]
mv "$HOME/.cache" "$HOME/real-cache"
ln -s "$HOME/real-cache" "$HOME/.cache"
if bash "$helper" --apply; then echo 'Expected redirected cache failure' >&2; exit 1; fi
[[ -f $HOME/real-cache/mautrix-whatsapp-call/build.lock ]]
echo 'WSL helper fixture: PASS (preview, apply, lock, symlink, cache preservation)'
