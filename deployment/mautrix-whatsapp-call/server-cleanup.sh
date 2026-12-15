#!/usr/bin/env bash
# Remove old release downloads, never a running installation or its state.
set -euo pipefail
export LC_ALL=C

die() { printf 'Cleanup stopped: %s\n' "$*" >&2; exit 2; }
usage() {
    cat <<'TXT'
Usage: server-cleanup.sh [--apply] [--release-directory DIR]
                         [--project-directory DIR] [--keep N]
                         [--include-extracted] [--include-diagnostics]
Default: preview only, ~/Downloads/mautrix-whatsapp-call/release, /opt/matrix,
and keep the newest two releases plus any in-use release. Native ZIPs without
a regular checksum sidecar are kept. --keep 0 still
keeps every referenced release. Use --project-directory for a custom layout.
--include-extracted removes an old directory only if it matches the ZIP's
file list and checksums. --include-diagnostics includes known one-off uploads.
Run on the Docker host, not while installing or upgrading.
TXT
}
apply=0 keep=2 extracted=0 diagnostics=0
downloads=
if command -v xdg-user-dir >/dev/null 2>&1; then
    downloads=$(xdg-user-dir DOWNLOAD 2>/dev/null) || downloads=
fi
[[ $downloads == /* && $downloads != "$HOME" ]] || downloads="$HOME/Downloads"
base="$downloads/mautrix-whatsapp-call/release" project=/opt/matrix
while (( $# )); do
    case "$1" in
        --apply) apply=1; shift ;;
        --include-extracted) extracted=1; shift ;;
        --include-diagnostics) diagnostics=1; shift ;;
        --help|-h) usage; exit 0 ;;
        --keep|--release-directory|--project-directory)
            [[ $# -ge 2 && -n $2 && $2 != --* ]] || die "missing value for $1"
            case "$1" in
                --keep) keep=$2 ;;
                --release-directory) base=$2 ;;
                --project-directory) project=$2 ;;
            esac
            shift 2 ;;
        *) die "unknown argument: $1" ;;
    esac
done
[[ $keep =~ ^(0|[1-9][0-9]?)$ ]] || die 'keep must be between 0 and 99'
for dir in "$base" "$project"; do
    [[ $dir == /* && -d $dir && $(realpath -e -- "$dir") == "$dir" ]] ||
        die "use an existing absolute directory with no symlinks: $dir"
done
[[ $base != / && $project != / && $base != "$project" && $base != "$project/"* &&
   $project != "$base/"* ]] || die 'release downloads must be separate from the Compose project'
[[ -z ${DOCKER_HOST:-} || $DOCKER_HOST == unix://* ]] || die 'Docker must be local'
if [[ -z ${DOCKER_HOST:-} || -n ${DOCKER_CONTEXT:-} ]]; then
    endpoint=$(docker context inspect --format '{{.Endpoints.docker.Host}}') || die 'could not verify the Docker endpoint'
    [[ $endpoint == unix://* && $endpoint != *$'\n'* ]] || die 'Docker must be local'
fi
ids=$(docker ps -aq --no-trunc) || die 'could not inventory Docker containers'
references=()
go_container=0
if [[ -n $ids ]]; then
    mapfile -t containers <<< "$ids"
    for id in "${containers[@]}"; do
        [[ $id =~ ^[[:xdigit:]]{12,64}$ ]] || die 'invalid Docker container inventory'
    done
    refs=$(docker inspect --format '{{range .Mounts}}{{println .Source}}{{end}}{{index .Config.Labels "com.docker.compose.project.working_dir"}}{{println}}{{index .Config.Labels "com.docker.compose.project.config_files"}}{{println}}{{index .Config.Labels "com.docker.compose.service"}}' "${containers[@]}") ||
        die 'could not inventory Docker mounts and Compose files'
    if grep -Eq '^mautrix-whatsapp-call-go-(worker|prepare)$' <<< "$refs"; then go_container=1; fi
    refs=${refs//,/$'\n'}
    while IFS= read -r ref; do
        [[ $ref == /* ]] || continue
        references+=("$ref" "$(realpath -m -- "$ref")")
    done <<< "$refs"
fi
config="$project/mautrix-whatsapp-call/go/config"
recorded=0
for plan in cutover-overlay-plan.json docker-cutover.json go-cutover-journal.json; do
    path="$config/$plan"
    [[ -e $path || -L $path ]] || continue
    [[ -f $path && ! -L $path && $(realpath -e -- "$path") == "$path" ]] ||
        die "unexpected deployment plan: $plan"
    refs=$(jq -r 'if type == "object" then .. | strings | select(startswith("/")) else error("invalid plan") end' "$path") ||
        die "could not read deployment plan: $plan"
    while IFS= read -r ref; do
        [[ $ref == /* ]] || continue
        references+=("$ref" "$(realpath -m -- "$ref")")
    done <<< "$refs"
    if [[ $plan == cutover-overlay-plan.json ]]; then
        pin=$(jq -er '.verified_go_artifact_dir | select(type == "string" and startswith("/"))' "$path") ||
            die 'could not verify the Go release pin'
        [[ $pin != / && $pin != "$base" ]] || die 'invalid Go release pin'
        recorded=1
    fi
done

# An unrecorded fresh Go deployment may have no journal. Its mounts still
# protect any direct release dependency. Keep all dated releases if we
# cannot prove that its build context is somewhere else.
if ((go_container && !recorded)); then
    printf 'Go deployment has no recorded release pin; keeping dated releases.\n'
fi
mounts=$(findmnt --json -o TARGET | jq -r '.. | objects | .target // empty') || die 'could not inventory host mounts'
self=$(realpath -e -- "${BASH_SOURCE[0]}")
protected() {
    local p=$1 ref
    [[ $self == "$p" || $self == "$p/"* ]] && return 0
    for ref in "${references[@]}"; do
        [[ $p == "$ref" || $p == "$ref/"* || $ref == "$p/"* ]] && return 0
    done
    awk -v p="$p" '$0 == p || index($0,p"/") == 1 { found=1 } END { exit !found }' <<< "$mounts"
}
purge() {
    local path=$1
    [[ -e $path || -L $path ]] || return 0
    if [[ -L $path || $(realpath -e -- "$path") != "$path" ]] || protected "$path"; then
        printf 'Kept (referenced or unexpected): %s\n' "${path##*/}"
    elif ((apply)); then
        if [[ -d $path ]]; then rm -r --one-file-system -- "$path"
        elif [[ -f $path ]]; then rm -- "$path"
        else die "unexpected file type: ${path##*/}"; fi
        printf 'Removed: %s\n' "${path##*/}"
    else
        printf 'Would remove: %s\n' "${path##*/}"
    fi
}
same_extraction() {
    local stem=$1 root="$base/$1" zip="$base/$1.zip" archive files dirs line hash rel special
    local -a checks=()
    [[ -d $root && ! -L $root && -f $root/SHA256SUMS && ! -L $root/SHA256SUMS && -f $zip && ! -L $zip ]] || return 1
    # Only plain paths from the ZIP may be read or removed. No link, nested
    # mount, extra file, unlisted directory, or edited payload is accepted.
    protected "$root" && return 1
    archive=$(unzip -Z1 "$zip") || return 1
    [[ -n $archive ]] || return 1
    while IFS= read -r line; do
        [[ $line == "$stem/"* ]] || return 1
        rel=${line#*/}
        [[ -z $rel || ( $rel =~ ^[A-Za-z0-9_.-]+(/[A-Za-z0-9_.-]+)*/?$ &&
           "/$rel/" != */../* && "/$rel/" != */./* ) ]] || return 1
    done <<< "$archive"
    cmp -s <(unzip -p "$zip" "$stem/SHA256SUMS") "$root/SHA256SUMS" || return 1
    while IFS=' ' read -r hash rel; do
        [[ $hash =~ ^[0-9a-f]{64}$ && $rel =~ ^[A-Za-z0-9_.-]+(/[A-Za-z0-9_.-]+)*$ &&
           "/$rel/" != */../* && "/$rel/" != */./* ]] || return 1
        checks+=("$stem/$rel")
    done < "$root/SHA256SUMS"
    [[ ${#checks[@]} -gt 0 &&
       "$(printf '%s\n' "${checks[@]}" "$stem/SHA256SUMS" | sort)" == "$(sed '/\/$/d' <<< "$archive" | sort)" ]] || return 1
    files=$(find "$root" -mindepth 1 -xdev ! -type d -printf "$stem/%P\n" | sort) || return 1
    [[ $files == "$(sed '/\/$/d' <<< "$archive" | sort)" ]] || return 1
    special=$(find "$root" -mindepth 1 -xdev ! -type f ! -type d -print -quit) || return 1
    [[ -z $special ]] || return 1
    dirs=$(find "$root" -xdev -type d -printf "$stem/%P\n") || return 1
    while IFS= read -r line; do
        [[ "$archive"$'\n' == *$'\n'"$line/"* || "$archive" == "$line/"* || $line == "$stem/" ]] || return 1
    done <<< "$dirs"
    (cd "$root"; sha256sum --strict -c SHA256SUMS >/dev/null 2>&1)
}

shopt -s nullglob
if (( !go_container || recorded )); then
    releases=()
    for p in "$base"/mautrix-whatsapp-call-*.zip; do
        name=${p##*/}; stem=${name%.zip}
        [[ $stem =~ ^mautrix-whatsapp-call-(go-)?([0-9]{8}-[0-9]{6})$ && -f $p && ! -L $p ]] ||
            continue
        family=${BASH_REMATCH[1]} stamp=${BASH_REMATCH[2]}
        # Native releases historically shipped in ZIP/checksum pairs. A
        # lone native ZIP could be an incomplete upload. Go release bundles
        # may omit the sidecar; the installer uses their internal manifest.
        [[ -n $family || ( -f $p.sha256 && ! -L $p.sha256 ) ]] || continue
        releases+=("$stamp $stem")
    done
    if (( ${#releases[@]} )); then
        order=$(printf '%s\n' "${releases[@]}" | sort -r)
        n=0
        while read -r stamp stem; do
            ((++n))
            (( n > keep )) || continue
            p="$base/$stem"
            if protected "$p" || protected "$p.zip" || protected "$p.zip.sha256"; then
                printf 'Kept (referenced): %s\n' "$stem"
                continue
            fi
            if [[ -e $p || -L $p ]]; then
                if ((!extracted)) || ! same_extraction "$stem"; then
                    printf 'Kept (extracted release not selected or not identical): %s\n' "$stem"
                    continue
                fi
                purge "$p"
            fi
            purge "$p.zip"
            purge "$p.zip.sha256"
        done <<< "$order"
    fi
fi
if ((diagnostics)); then
    for name in mautrix-whatsapp-call-{activation,bot-discovery,discovery-diagnostics,discovery-report,installer-update,preparation-update,route-gaps,route-review,store-discovery}.zip stage-go-connector.sh; do
        p="$base/$name"
        [[ -f $p || -L $p ]] && purge "$p"
    done
fi
if ((apply)); then
    printf 'Cleanup complete. No services, data, images, or volumes changed.\n'
else
    printf 'Preview only. Run with the same options plus --apply to remove the listed files.\n'
fi
