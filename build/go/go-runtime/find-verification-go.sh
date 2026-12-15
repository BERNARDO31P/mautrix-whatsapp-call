#!/usr/bin/env bash
# A standalone verifier can reuse the ordinary release cache without a
# network request. A locally installed Go is also suitable for this tool.
find_verification_go() {
    local base=$1 go_cmd cache candidate go_version
    if go_cmd=$(command -v go); then
        go_version=$(env GOTOOLCHAIN=local GOENV=off GOWORK=off "$go_cmd" env GOVERSION 2>/dev/null) || go_version=
        if [[ $go_version =~ ^go1\.([0-9]+)(\.|$) ]] && (( BASH_REMATCH[1] >= 26 )); then
            printf '%s\n' "$go_cmd"
            return
        fi
    fi
    source "$base/build/versions.env"
    cache="${MAUTRIX_WHATSAPP_CALL_CACHE:-$HOME/.cache/mautrix-whatsapp-call}"
    for candidate in "$cache/tools/go" "$cache/tools/go-$GO_VERSION"; do
        if [[ ! -L "$candidate" && -x "$candidate/bin/go" &&
              $(bash "$base/build/input-digest.sh" "$candidate") == "$GO_INPUT_TREE_SHA256" ]]; then
            realpath -e -- "$candidate/bin/go"
            return
        fi
    done
    echo 'Go is required for standalone verification; use an installed Go or the verified release-build cache.' >&2
    return 3
}
