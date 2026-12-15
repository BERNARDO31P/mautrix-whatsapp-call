#!/usr/bin/env bash
set -Eeuo pipefail
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)
helper="$root/build/go/capture-source.sh"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/source/bridge" "$work/stage" "$work/dirty" "$work/linked" "$work/wsl" "$work/wrong"
cd "$work/source"
git init -q
commit() { git -c user.name=Fixture -c user.email=fixture@example.invalid commit -qm "$1"; }
printf 'module fixture\n' >bridge/go.mod
printf 'locked\n' >bridge/go.sum
git add bridge
commit clean
expected=$(git rev-parse HEAD)
printf 'not a source input\n' >ignored.txt
[[ "$(bash "$helper" "$PWD" "$work/stage")" == "$expected" ]]
[[ -f "$work/stage/bridge/go.mod" && ! -e "$work/stage/ignored.txt" ]]
[[ "$(MAUTRIX_WHATSAPP_GO_WINDOWS_SOURCE="$PWD" bash "$helper" "$PWD" "$work/wsl")" == "$expected" ]]
if MAUTRIX_WHATSAPP_GO_WINDOWS_SOURCE="$work/stage" bash "$helper" "$PWD" "$work/wrong"; then exit 1; fi
[[ -z "$(find "$work/wrong" -mindepth 1 -print -quit)" ]]
printf 'changed\n' >>bridge/go.sum
if bash "$helper" "$PWD" "$work/dirty"; then exit 1; fi
[[ -z "$(find "$work/dirty" -mindepth 1 -print -quit)" ]]
git restore -- bridge/go.sum
ln -s ignored.txt tracked-link
git add tracked-link
commit symlink
if bash "$helper" "$PWD" "$work/linked"; then exit 1; fi
[[ -z "$(find "$work/linked" -mindepth 1 -print -quit)" ]]
printf 'Committed Go release source and unsafe-layout guards: PASS\n'
