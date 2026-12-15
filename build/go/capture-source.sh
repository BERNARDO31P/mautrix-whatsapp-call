#!/usr/bin/env bash
# Capture the exact committed source into the release work directory.
set -Eeuo pipefail
[[ $# == 2 ]] || { echo 'Usage: capture-source.sh CHECKOUT EMPTY_DIRECTORY' >&2; exit 2; }
repo=$(cd "$1" && pwd -P)
root=$(cd "$2" && pwd -P)
test -z "$(find "$root" -mindepth 1 -maxdepth 1 -print -quit)"
git_read=(git -C "$repo" -c core.fsmonitor=false)
if [[ -n "${MAUTRIX_WHATSAPP_GO_WINDOWS_SOURCE:-}" ]]; then
    # WSL's root build reuses the verified root cache, even when DrvFS
    # reports Windows-owned files as belonging to the default Linux UID.
    # Trust only this explicit checkout for these read-only git commands.
    [[ "$(realpath -e -- "$MAUTRIX_WHATSAPP_GO_WINDOWS_SOURCE")" == "$repo" ]]
    git_read+=(-c "safe.directory=$repo")
fi
test "$("${git_read[@]}" rev-parse --show-prefix)" = ""
commit=$("${git_read[@]}" rev-parse --verify 'HEAD^{commit}')
# Omit neither reviewed files nor unstaged edits silently. Untracked files
# are outside release input: ordinary scratch inside source is not bundled.
if ! "${git_read[@]}" -c core.filemode=false diff --quiet --no-ext-diff --no-textconv --ignore-submodules=none "$commit" --; then
    printf 'Tracked source differs from %s. Commit or restore the changes before building a release.\n' "$commit" >&2
    exit 3
fi
# Do not trust archive extraction to traverse links or project submodules.
validate_tree() {
    local row header name
    while IFS= read -r -d '' row; do
        header=${row%%$'\t'*}
        name=${row#*$'\t'}
        if [[ "$header" == "$row" || -z "$name" || ! "$header" =~ ^100(644|755)\ blob\ [0-9a-f]+$ ]]; then
            echo 'Release source contains a symlink or an unpinned submodule.' >&2
            return 3
        fi
    done
}
"${git_read[@]}" ls-tree -rz "$commit" | validate_tree
"${git_read[@]}" archive --format=tar "$commit" | tar -xf - -C "$root"
test -f "$root/bridge/go.mod" && test -f "$root/bridge/go.sum"
[[ "$commit" == "$("${git_read[@]}" rev-parse --verify 'HEAD^{commit}')" ]]
printf '%s\n' "$commit"
