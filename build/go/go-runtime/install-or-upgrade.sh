#!/usr/bin/env bash
# Inspect or upgrade a verified native calling deployment with the Go worker.
# Only --apply can switch the verified connector. Never alters the JWT service.
set -Eeuo pipefail
umask 077

usage() {
    cat <<'TXT'
Usage:
  install-or-upgrade.sh [--inspect|--stage-detached|--prepare|--apply|--rollback]
    --project-directory DIR --project NAME --compose FILE [--compose FILE ...]
    [--release-directory DIR] [--migration-directory DIR]
    [--query-login ID --query-ghost MXID]
    [--import-legacy-trust] [--preserve-current-restrictions] [--replace-unfinished-preparation] [--maintenance-confirmed --backup-confirmed --focus-verified]

Inspect (the default) is read-only. Prepare can discover a complete legacy
migration or use independently reviewed private plans in MIGRATION_DIRECTORY/config.
Those files and their credentials stay on the host. Prepare does not switch
any running services.
Apply requires an explicit maintenance window, verified backup and tested focus.
Stage-detached prepares the connector without switching any service.
Rollback uses the recorded cutover plan, not a fresh installation.
TXT
}
fail() { printf 'Install/upgrade stopped: %s\n' "$*" >&2; exit 3; }

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
release="$here"
action=inspect action_seen=0 project= project_dir= migration= query_login= query_ghost= confirm=0 backup=0 focus=0 legacy_import=false preserve_current=false replace_unfinished=false
files=()
while (( $# )); do
    case "$1" in
        --inspect|--stage-detached|--prepare|--apply|--rollback)
            (( action_seen == 0 )) || fail 'select only one action.'
            action=${1#--}; action_seen=1; shift ;;
        --project-directory|--project|--compose|--release-directory|--migration-directory|--query-login|--query-ghost)
            (( $# >= 2 )) && [[ -n $2 && $2 != --* ]] || fail "missing value for $1."
            case "$1" in
                --project-directory) project_dir=$2 ;;
                --project) project=$2 ;;
                --compose) files+=("$2") ;;
                --release-directory) release=$2 ;;
                --migration-directory) migration=$2 ;;
                --query-login) query_login=$2 ;;
                --query-ghost) query_ghost=$2 ;;
            esac
            shift 2 ;;
        --import-legacy-trust) legacy_import=true; shift ;;
        --preserve-current-restrictions) preserve_current=true; shift ;;
        --replace-unfinished-preparation) replace_unfinished=true; shift ;;
        --maintenance-confirmed) confirm=1; shift ;;
        --backup-confirmed) backup=1; shift ;;
        --focus-verified) focus=1; shift ;;
        --help|-h) usage; exit 0 ;;
        *) fail "unknown argument $1." ;;
    esac
done
[[ $legacy_import == false || $action == prepare ]] || fail '--import-legacy-trust is a preparation option.'
if [[ $preserve_current == true ]]; then
    [[ $action == prepare && -z $query_login && -z $query_ghost ]] ||
        fail '--preserve-current-restrictions requires automatic legacy preparation.'
fi
if [[ $replace_unfinished == true ]]; then
    [[ $action == prepare && -z $query_login && -z $query_ghost ]] ||
        fail '--replace-unfinished-preparation requires automatic legacy preparation.'
fi
[[ $project =~ ^[a-z0-9][a-z0-9_-]*$ && $project_dir == /* && ${#files[@]} -gt 0 && ${#files[@]} -le 8 ]] ||
    { usage >&2; exit 2; }

for cmd in docker jq realpath stat sha256sum; do
    command -v "$cmd" >/dev/null || fail "missing $cmd."
done
[[ -d $project_dir && $(realpath -e -- "$project_dir") == "$project_dir" ]] || fail 'use the actual Compose project directory.'
[[ $(uname -m) == x86_64 ]] || fail 'this release needs an x86-64 Linux host.'
compose=(docker compose --project-directory "$project_dir" --project-name "$project")
for file in "${files[@]}"; do
    [[ $file == "$project_dir/"* && -f $file && ! -L $file && $(realpath -e -- "$file") == "$file" ]] ||
        fail "Compose file is not a regular file inside the selected project: $file"
    compose+=(-f "$file")
done
worker="$release/go-runtime/worker/mautrix-whatsapp-call-worker"
migration=${migration:-"$project_dir/mautrix-whatsapp-call/go"}
[[ $migration == "$project_dir/"* && $(realpath -m -- "$migration") == "$migration" ]] ||
    fail 'the private migration directory must be inside the selected project, without symlinks.'
config="$migration/config"
gos="$migration/state"
socket="$migration/socket"
plan="$config/docker-cutover.json"
stock_base="$config/stock-connector-base.yml"
native_worker=mautrix-whatsapp-call-worker
native_provisioner=mautrix-whatsapp-call-provisioner
connector=mautrix-whatsapp
go_worker=mautrix-whatsapp-call-go-worker
target=/run/mautrix-whatsapp-call
native_target=/var/lib/mautrix-whatsapp-call

# Query the exact project, including stopped containers, to avoid treating
# dormant legacy state as a new install or touching another project.
inventory=$(docker ps -a --filter "label=com.docker.compose.project=$project" --format '{{.ID}} {{.Label "com.docker.compose.service"}}') ||
    fail 'could not read the selected Docker project.'
container() {
    local out
    out=$(awk -v service="$1" '$2 == service {print $1}' <<< "$inventory")
    [[ $out != *$'\n'* ]] || fail "more than one $1 container found."
    [[ -z $out || $out =~ ^[0-9a-f]{12,64}$ ]] || fail "invalid container ID for $1."
    printf '%s' "$out"
}
c=$(container "$connector") || exit $?
n=$(container "$native_worker") || exit $?
p=$(container "$native_provisioner") || exit $?
g=$(container "$go_worker") || exit $?

verify_worker() {
    [[ $release == /* && -d $release && $(realpath -e -- "$release") == "$release" &&
       -x $worker && -f $release/BUILD-RECORD.json ]] || fail 'select an unpacked verified Go release by its exact absolute path.'
    jq -e '.schema == 2 and .backend == "go" and .channel == "go-only"' "$release/BUILD-RECORD.json" >/dev/null ||
        fail 'this is not a Go-only release record.'
    local expected actual
    expected=$(jq -er '.executables["go-runtime/worker/mautrix-whatsapp-call-worker"] | select(test("^[0-9a-f]{64}$"))' "$release/BUILD-RECORD.json") ||
        fail 'missing worker checksum in the release record.'
    actual=$(sha256sum < "$worker")
    [[ ${actual%% *} == "$expected" ]] || fail 'the worker does not match the release record.'
    "$worker" wire-self-test
    "$worker" tls-self-test
}
check_recorded_plan() {
    [[ -f $plan && ! -L $plan && $(stat -c '%u:%a' -- "$plan") == "$(id -u):600" ]] ||
        fail 'the private recorded cutover plan is missing.'
    local args_json
    args_json=$(printf '%s\n' "${files[@]}" | jq -R . | jq -s .)
    jq -e --arg action "$action" --argjson replace "$replace_unfinished" --arg project "$project" --arg directory "$project_dir" --argjson files "$args_json" --arg stock "$stock_base" \
        '.compose_project == $project and .project_directory == $directory and
          (.base_compose_files == $files or (($action == "rollback" or $replace) and .base_compose_files == ($files + [$stock])))' "$plan" >/dev/null ||
        fail 'the recorded cutover plan belongs to a different Compose invocation.'
}
if [[ $action == rollback ]]; then
    check_recorded_plan
    verify_worker
    exec "$worker" --rollback-go-cutover "$plan"
fi

# Replace generated setup from an unsuccessful release without touching
# any native state, prepared Go identities, authorization or active service.
# The small private checkpoint keeps the original exact planning files.
checkpoint_unfinished_preparation() {
    [[ -e $plan || -L $plan ]] || return 0
    command -v flock >/dev/null || fail 'flock is required to replace an unfinished preparation.'
    [[ -d $config && ! -L $config && $(stat -c '%u:%a' -- "$config") == "$(id -u):700" &&
       $(realpath -e -- "$config") == "$config" ]] ||
        fail 'unfinished preparation configuration is not private.'
    check_recorded_plan
    jq -e '.maintenance_window_confirmed==false' "$plan" >/dev/null ||
        fail 'refusing to replace a plan after maintenance was confirmed.'
    [[ ! -L $config/.go-provisioning.lock && ! -L $config/.legacy-discovery.lock ]] ||
        fail 'the unfinished preparation lock is redirected.'
    exec {old_provision_lock}>"$config/.go-provisioning.lock"
    flock -n "$old_provision_lock" || fail 'a Go provisioning job is still running.'
    exec {old_discovery_lock}>"$config/.legacy-discovery.lock"
    flock -n "$old_discovery_lock" || fail 'a legacy discovery job is still running.'
    local name dir entry backup_dir
    for name in profiles.json approval-plan.json approvals.json worker.json shadow-worker.json \
        native-legacy-trust.json native-migration-coverage.json go-cutover-journal.json \
        go-cutover-journal.json.activated go-cutover-journal.json.restored; do
        [[ ! -e $config/$name && ! -L $config/$name ]] ||
            fail "existing reviewed state or a cutover journal was found; did not replace $name."
    done
    for dir in "$gos" "$socket"; do
        if [[ -e $dir || -L $dir ]]; then
            [[ -d $dir && ! -L $dir && $(realpath -e -- "$dir") == "$dir" ]] ||
                fail 'the Go state or runtime socket directory is redirected.'
            entry=$(find "$dir" -mindepth 1 -print -quit) || fail 'cannot read the Go state or socket directory.'
            [[ -z $entry ]] ||
                fail 'the Go state or runtime socket is not empty; no preparation was replaced.'
        fi
    done
    local -a old=()
    for name in docker-cutover.json resolved-base.json migration-plan.json cutover-overlay-plan.json \
        provisioning-overlay-plan.json go-preparation.json go-preparation.json.sha256 \
        go-cutover.json go-cutover.json.sha256 stock-connector-base.yml; do
        if [[ -e $config/$name || -L $config/$name ]]; then
            [[ -f $config/$name && ! -L $config/$name && $(stat -c '%u:%a' -- "$config/$name") == "$(id -u):600" ]] ||
                fail 'a generated preparation entry is not private.'
            old+=("$config/$name")
        fi
    done
    if [[ -e $config/connector-staging || -L $config/connector-staging ]]; then
        [[ -d $config/connector-staging && ! -L $config/connector-staging &&
           $(stat -c '%u:%a' -- "$config/connector-staging") == "$(id -u):700" ]] ||
            fail 'connector staging directory is not private.'
        old+=("$config/connector-staging")
    fi
    backup_dir=$(mktemp -d "$config/.unfinished-preparation.XXXXXXXX")
    mv -t "$backup_dir" -- "${old[@]}" || fail 'could not retain the previous unfinished planning files.'
    # Keep lock file identities stable for the fresh planner/one-shot worker.
    flock -u "$old_discovery_lock"
    flock -u "$old_provision_lock"
    exec {old_discovery_lock}>&-
    exec {old_provision_lock}>&-
    printf '%s\n' 'Retained the previous unfinished plan; no identities or services were changed.'
}

mount_info() {
    docker inspect -f '{{json .Mounts}}' "$1" |
        jq -cer --arg dest "$2" '[.[] | select(.Destination == $dest)] | if length == 1 then .[0] elif length == 0 then {} else error("ambiguous mount") end'
}
mount_value() { jq -r --arg field "$2" '.[$field] // empty' <<<"$1"; }
native_layout() {
    [[ -n $c && -n $n && -n $p ]] || return 1
    local cm nm pm wm
    cm=$(mount_info "$c" "$target") || return 1
    nm=$(mount_info "$n" "$target") || return 1
    pm=$(mount_info "$p" "$native_target") || return 1
    wm=$(mount_info "$n" "$native_target") || return 1
    local source ns
    source=$(mount_value "$cm" Source); ns=$(mount_value "$nm" Source)
    [[ -n $source && $source == "$ns" && $(mount_value "$cm" Type) == volume &&
       $(mount_value "$nm" Type) == volume && $(mount_value "$pm" Type) == bind &&
       $(mount_value "$wm" Type) == bind && $(mount_value "$pm" Source) == "$(mount_value "$wm" Source)" ]]
}
native_state() {
    local m v
    [[ -n "$n" ]] || return 1
    m=$(mount_info "$n" "$native_target") || return 1
    v=$(mount_value "$m" Source) || return 1
    [[ $(mount_value "$m" Type) == bind && $v == /* && -d $v &&
       $(realpath -e -- "$v") == "$v" && -d $v/identities && ! -L $v/identities ]] || return 1
    printf '%s\n' "$v"
}
native_ready_snapshot() {
    local directory=$1
    find "$directory/identities" -mindepth 2 -maxdepth 2 -type f -name matrixrtc-ready-v1 -print0 |
        xargs -0 -r jq -ec '{user_id,device_id}' |
        jq -cse '
            if length > 128 or any(.[]; (.user_id | type)!="string" or (.device_id | type)!="string" or
                (.user_id|length)>512 or (.user_id | test("^@[^:[:space:]]+:[^[:space:]]+$")|not) or
                (.device_id|length)==0 or (.device_id|length)>255 or
                (.device_id|test("[[:space:][:cntrl:]]")))
            then error("invalid or unsupported native identity inventory")
            else sort_by(.user_id) as $rows | if ($rows|unique_by(.user_id)|length)!=($rows|length)
                then error("duplicate native identity")
                else $rows end
            end'
}
full_native_plan() {
    local snapshot=$1
    for f in profiles.json approval-plan.json; do
        [[ -f $config/$f && ! -L $config/$f && $(stat -c %a -- "$config/$f") == 600 &&
           $(stat -c %u -- "$config/$f") == "$(id -u)" ]] ||
            fail "review the private $config/$f first (owner-only mode 0600)."
    done
    # Match existing native user/device pairs exactly; no partial upgrade
    # or opportunistic new profile creation in this legacy upgrade mode.
    local retained=false
    if [[ -f $config/migration-plan.json && ! -L $config/migration-plan.json ]] &&
       jq -e '.preserve_current_restrictions==true and .discover_legacy_routes==true and .import_legacy_trust==true' "$config/migration-plan.json" >/dev/null; then
        retained=true
    fi
    jq -e --argjson ready "$snapshot" --argjson retained "$retained" '
        ($ready|length)>0 and (.profiles|type)=="array" and (.profiles|length)>0 and
        ((.initial_profile_plans // [])|length)==0 and
        (if $retained then
             all((.preserved_native // [])[]; .reason=="no_matching_login" or .reason=="room_call_permissions")
         else ((.preserved_native // [])|length)==0 end) and
        (([.profiles[] | {user_id,device_id:.fallback_device_id}] +
          [(.preserved_native // [])[] | {user_id,device_id}]) | sort_by(.user_id))==$ready
        ' "$config/profiles.json" >/dev/null ||
        fail 'profile plan does not cover every ready native identity exactly; old calling was left unchanged.'
    # An independent group publisher is not the room's controlling
    # ghost. It is covered only if its exact group scope has an approved
    # controlling route. The Go policy validator still checks the keys,
    # device and authorization before an installed policy can be written.
    jq -ne --argjson retained "$retained" --slurpfile profile "$config/profiles.json" --slurpfile approvals "$config/approval-plan.json" '
        ($profile|length)==1 and ($approvals|length)==1 and (
        $approvals[0] as $a |
        ($a.routes|type)=="array" and (($a.group_publishers // [])|type)=="array" and
        ($retained or (($a.owner_candidates // [])|length)==0) and
        all($profile[0].profiles[];
            . as $p |
            any(($a.routes + ($a.owner_candidates // []))[]; .ghost_mxid==$p.user_id and .login_id==$p.login_id) or
            any(($a.group_publishers // [])[];
                . as $pub |
                $pub.ghost_mxid==$p.user_id and $pub.login_id==$p.login_id and
                any($a.routes[];
                    .group==true and .ghost_mxid==.bridge_bot_mxid and .ghost_mxid!=null and
                    .login_id==$pub.login_id and .room_id==$pub.room_id and .slot_id==$pub.slot_id and
                    .peer==$pub.group_jid and (.peer|type)=="string" and (.peer|endswith("@g.us"))))))' >/dev/null ||
        fail 'one or more native identities has no reviewed route in the approval plan.'
}

coverage_record() {
    local ready=$1 ph ah
    ph=$(sha256sum < "$config/profiles.json") || return 1
    ah=$(sha256sum < "$config/approval-plan.json") || return 1
    local retained=false
    if [[ -f $config/migration-plan.json && ! -L $config/migration-plan.json ]] &&
       jq -e '.preserve_current_restrictions==true and .discover_legacy_routes==true and .import_legacy_trust==true' "$config/migration-plan.json" >/dev/null; then
        retained=true
    fi
    jq -cn --argjson ready "$ready" --arg profiles "${ph%% *}" --arg approvals "${ah%% *}" --argjson retained "$retained" \
        '{native_ready:$ready,profiles_sha256:$profiles,approvals_sha256:$approvals} +
         (if $retained then {preserve_current_restrictions:true} else {} end)'
}
installed_coverage() {
    local plans=$1 policy="$config/approvals.json" witness="$config/native-legacy-trust.json" hash legacy
    [[ -f $policy && ! -L $policy && $(stat -c '%u:%a' -- "$policy") == "$(id -u):600" ]] || return 1
    hash=$(sha256sum < "$policy") || return 1
    if [[ -e $witness || -L $witness ]]; then
        [[ -f $witness && ! -L $witness && $(stat -c '%u:%a' -- "$witness") == "$(id -u):600" ]] || return 1
        legacy=$(sha256sum < "$witness") || return 1
        jq -c --arg policy "${hash%% *}" --arg legacy "${legacy%% *}" '. + {installed_policy_sha256:$policy,legacy_trust_sha256:$legacy}' <<< "$plans"
    else
        jq -c --arg policy "${hash%% *}" '. + {installed_policy_sha256:$policy}' <<< "$plans"
    fi
}

# The native overlay can describe a wired bridge that was never applied to
# the stock connector. Retain the full native project, but use exactly the
# connector service from the original Compose file named by the live container.
normalize_detached_compose() {
    local original stock candidate stock_file stage tmp configured
    local section='del(.services."mautrix-whatsapp")'
    local service='.services."mautrix-whatsapp"'
    local detached='
        .services."mautrix-whatsapp" as $c | ($c != null) and
        all($c.volumes[]?; .target != "/run/mautrix-whatsapp-call" and .target != "/usr/bin/mautrix-whatsapp")'
    original=$("${compose[@]}" config --format json) || fail 'cannot resolve the selected Compose model.'
    if jq -e "$detached" <<< "$original" >/dev/null; then
        return
    fi
    (( ${#files[@]} < 8 )) || fail 'no room for the verified detached connector overlay.'
    stock_file=$(docker inspect -f '{{ index .Config.Labels "com.docker.compose.project.config_files" }}' "$c") ||
        fail 'cannot identify the Compose file of the running stock connector.'
    # Do not infer a base when live labels describe multiple layered files.
    [[ $stock_file =~ ^/[a-zA-Z0-9_./-]+$ && -f $stock_file && ! -L $stock_file ]] ||
        fail 'the stock connector needs one verifiable original Compose file.'
    configured=false
    for stage in "${files[@]}"; do [[ $stage != "$stock_file" ]] || configured=true; done
    [[ $configured == true ]] || fail 'the stock connector Compose file is not part of the selected project.'
    stock=$(docker compose --project-directory "$project_dir" --project-name "$project" -f "$stock_file" config --format json) ||
        fail 'cannot render the original stock connector Compose file.'
    jq -e "$detached" <<< "$stock" >/dev/null || fail 'the original stock Compose file no longer describes a detached connector.'
    local live_data
    live_data=$(mount_info "$c" /data | jq -cer 'select(.Type=="bind" and .RW==true)|.Source') ||
        fail 'the running connector does not have its original writable data bind.'
    jq -e --arg source "$live_data" '
        [.services."mautrix-whatsapp".volumes[]? | select(.target=="/data")]
        | length==1 and .[0].type=="bind" and .[0].source==$source and .[0].read_only!=true
    ' <<< "$stock" >/dev/null || fail 'the original stock Compose file does not match the live data bind.'
    # Write no resolved environment or secrets into the overlay. Reference the
    # source file, then independently compare both resolved models.
    mkdir -p -m 0700 -- "$config"
    [[ ! -L $config && $(realpath -e -- "$config") == "$config" &&
       $(stat -c '%u:%a' -- "$config") == "$(id -u):700" ]] ||
        fail 'the connector Compose projection requires a private configuration directory.'
    tmp=$(mktemp "$config/.connector-base.XXXXXXXX.yml")
    if ! (
        trap 'rm -f -- "$tmp"' EXIT
        printf 'services:\n  mautrix-whatsapp: !override\n    extends:\n      file: "%s"\n      service: mautrix-whatsapp\n' "$stock_file" > "$tmp"
        candidate=$("${compose[@]}" -f "$tmp" config --format json) ||
            fail 'Compose could not preserve the original stock connector definition.'
        [[ $(jq -ceS "$service" <<< "$candidate") == "$(jq -ceS "$service" <<< "$stock")" &&
           $(jq -ceS "$section" <<< "$candidate") == "$(jq -ceS "$section" <<< "$original")" ]] ||
            fail 'the stock connector projection would alter another part of the selected project.'
        if [[ -e $stock_base || -L $stock_base ]]; then
            [[ -f $stock_base && ! -L $stock_base &&
               $(stat -c '%u:%a' -- "$stock_base") == "$(id -u):600" ]] &&
                cmp -s -- "$tmp" "$stock_base" || fail 'the recorded stock connector projection differs.'
        else
            ln -- "$tmp" "$stock_base" || fail 'cannot reserve the stock connector projection.'
        fi
    ); then
        fail 'the detached connector Compose model could not be verified.'
    fi
    compose+=(-f "$stock_base")
    files+=("$stock_base")
    printf '%s\n' 'Using the live stock connector definition with the existing native worker project.'
}

# Stage only. Do not stop or recreate a container.
stage_detached() (
    [[ $case_kind == native-worker-needs-connector-wiring && -n $c && -n $n && -n $p && -z $g ]] ||
        fail 'expected a detached stock connector and both original native services.'
    verify_worker
    local bridge="$release/bridge/mautrix-whatsapp-call-bridge" binary=/usr/bin/mautrix-whatsapp
    [[ -f $bridge && -x $bridge && ! -L $bridge && $(realpath -e "$bridge") == "$bridge" ]] ||
        fail 'connector artifact missing or redirected.'
    local expected actual revision version live data uid gid socket_gid owner volume previous key models
    expected=$(jq -er '.executables["bridge/mautrix-whatsapp-call-bridge"]|select(test("^[0-9a-f]{64}$"))' "$release/BUILD-RECORD.json") ||
        fail 'connector checksum missing.'
    actual=$(sha256sum < "$bridge")
    [[ ${actual%% *} == "$expected" ]] || fail 'connector artifact checksum mismatch.'
    revision=$(jq -er '.bridge_base_revision | select(test("^[0-9a-f]{40}$"))' "$release/BUILD-RECORD.json") ||
        fail 'release does not declare its original connector base.'
    version=$(docker exec "$c" "$binary" --version) || fail 'cannot read connector version.'
    [[ $version =~ (^|[^[:xdigit:]])${revision:0:8}([^[:xdigit:]]|$) ]] ||
        fail 'the running connector differs from the reviewed release baseline.'
    live=$(docker inspect -f '{{.Image}}' "$c")
    [[ $live =~ ^sha256:[0-9a-f]{64}$ ]] || fail 'cannot identify the live connector image.'
    local id wm pm
    for id in "$c" "$n" "$p"; do
        [[ $(docker inspect -f '{{.State.Running}}' "$id") == true &&
           $(docker inspect -f '{{ index .Config.Labels "com.docker.compose.project.working_dir" }}' "$id") == "$project_dir" ]] ||
            fail 'the three original services must still run in this project.'
    done
    [[ $(mount_info "$c" "$target") == '{}' && $(mount_info "$c" "$binary") == '{}' ]] ||
        fail 'the live bridge already has a socket or binary override.'
    local native_root
    native_root=$(native_state) || fail 'cannot verify the original native state.'
    [[ $migration != "$native_root" && $migration != "$native_root/"* && $native_root != "$migration/"* ]] ||
        fail 'connector staging must not overlap the native state.'
    wm=$(mount_info "$n" "$native_target"); pm=$(mount_info "$p" "$native_target")
    [[ $(mount_value "$pm" Type) == bind && $(mount_value "$wm" Source) == "$(mount_value "$pm" Source)" ]] ||
        fail 'the original native worker and provisioner do not share their state.'
    data=$(mount_info "$c" /data | jq -cer 'select(.Type=="bind" and .RW==true)|.Source') ||
        fail 'the original connector must have one writable /data bind.'
    [[ $data == /* && -d $data && $(realpath -e "$data") == "$data" ]] || fail 'live data bind redirected.'
    volume=$(mount_info "$n" "$target" | jq -cer 'select(.Type=="volume")|.Name') ||
        fail 'the native socket is not on its original named volume.'
    [[ $volume =~ ^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$ ]] && docker volume inspect "$volume" >/dev/null ||
        fail 'cannot verify the native socket volume.'
    owner=$(docker inspect -f '{{.Config.User}}' "$n")
    [[ $owner =~ ^([0-9]+):([1-9][0-9]*)$ && $(id -u) == "${BASH_REMATCH[1]}" ]] ||
        fail 'stage as the original native worker owner.'
    socket_gid=${BASH_REMATCH[2]}
    # The older stock wrapper changes into /data immediately before
    # dropping root. Docker root may be denied /proc/PID/cwd for that
    # process. Allow the bare argv only if the exact verified launcher
    # and Docker command together establish the original working path.
    local stock_path=0 launcher_hash live_hash
    launcher_hash=$(jq -r '.bridge_stock_launcher_sha256 // ""' "$release/BUILD-RECORD.json")
    if [[ $launcher_hash =~ ^[0-9a-f]{64}$ ]] &&
       [[ $(docker inspect -f '{{json .Config.Cmd}}' "$c") == '["/docker-run.sh"]' ]] &&
       { [[ $(docker inspect -f '{{json .Config.Entrypoint}}' "$c") == null ]] ||
         [[ $(docker inspect -f '{{json .Config.Entrypoint}}' "$c") == '[]' ]]; }; then
        if live_hash=$(docker exec --user 0 "$c" sha256sum /docker-run.sh) && [[ ${live_hash%% *} == "$launcher_hash" ]]; then
            stock_path=1
        fi
    fi
    owner=$(docker exec -i --user 0 "$c" sh -s -- "$stock_path" <<'IDENTITY'
for p in /proc/[0-9]*; do
    [ -r "$p/cmdline" ] && [ -r "$p/comm" ] || continue
    program=$(tr '\000' '\n' 2>/dev/null < "$p/cmdline" | head -n 1) || continue
    case "$program" in /usr/bin/mautrix-whatsapp|mautrix-whatsapp) ;; *) continue ;; esac
    IFS= read -r comm < "$p/comm" || continue
    case "$comm" in mautrix-whatsap|mautrix-whatsapp) ;; *) continue ;; esac
    argv=$(tr '\000' '\n' < "$p/cmdline" | tail -n +2) || continue
    case "$argv" in
        "-c
/data/config.yaml"|"--config
/data/config.yaml") ;;
        "") [ "$1" = 1 ] || [ "$(readlink "$p/cwd" 2>/dev/null)" = /data ] || continue ;;
        *) continue ;;
    esac
    awk '/^Uid:/ {u=$3} /^Gid:/ {g=$3} END{if(u!=""&&g!="")print u ":" g}' "$p/status"
done
IDENTITY
    ) || fail 'cannot inspect the stock connector process.'
    [[ $owner =~ ^([1-9][0-9]*):([0-9]+)$ ]] ||
        fail 'cannot verify one stock connector process with the existing config path.'
    uid=${BASH_REMATCH[1]}; gid=${BASH_REMATCH[2]}
    [[ $uid != "$(id -u)" ]] || fail 'the two service identities must be distinct.'
    key=$(printf '%s' "$project" | sha256sum)
    previous="mautrix-whatsapp-call-rollback:${key:0:12}-${live#sha256:}"
    if actual=$(docker image inspect -f '{{.Id}}' "$previous" 2>/dev/null); then
        [[ $actual == "$live" ]] || fail 'rollback tag already refers to different image bytes.'
    else
        docker image tag "$live" "$previous" || fail 'cannot reserve the existing connector image.'
    fi
    [[ $(docker image inspect -f '{{.Id}}' "$previous") == "$live" ]] || fail 'rollback image changed.'
    docker run --rm --network none --read-only --pull never --user "$uid:$gid" --group-add "$socket_gid" \
        --entrypoint "$binary" --mount "type=bind,source=$bridge,target=$binary,readonly" "$previous" --version ||
        fail 'candidate version check failed in an isolated container.'
    local stage="$config/connector-staging" tmp original candidate rollback unaffected section original_data
    mkdir -p -m 0700 -- "$config" "$stage"
    for id in "$config" "$stage"; do
        [[ ! -L $id && $(realpath -e -- "$id") == "$id" && $(stat -c '%u:%a' "$id") == "$(id -u):700" ]] ||
            fail 'connector staging directories must be private real paths.'
    done
    tmp=$(mktemp -d "$stage/.stage.XXXXXXXX")
    trap 'rm -rf -- "$tmp"' EXIT
    jq -n --arg image "$previous" '{services:{"mautrix-whatsapp":{image:$image,pull_policy:"never"}}}' > "$tmp/connector-rollback.json"
    jq -n --arg image "$previous" --arg bridge "$bridge" --arg volume "$volume" --arg user "$uid:$gid" --arg group "$socket_gid" '
        {services:{"mautrix-whatsapp":{
          image:$image,pull_policy:"never",user:$user,working_dir:"/data",
          entrypoint:["/usr/bin/mautrix-whatsapp"],command:["-c","/data/config.yaml"],
          group_add:[$group],environment:{GID:$group},volumes:[
            {type:"bind",source:$bridge,target:"/usr/bin/mautrix-whatsapp",read_only:true,bind:{create_host_path:false}},
            {type:"volume",source:"verified-native-call-socket",target:"/run/mautrix-whatsapp-call",read_only:true,volume:{nocopy:true}}
          ]}},volumes:{"verified-native-call-socket":{external:true,name:$volume}}}' > "$tmp/connector-candidate.json"
    original=$("${compose[@]}" config --format json) || fail 'cannot resolve original Compose model.'
    candidate=$("${compose[@]}" -f "$tmp/connector-candidate.json" config --format json) || fail 'invalid candidate model.'
    rollback=$("${compose[@]}" -f "$tmp/connector-rollback.json" config --format json) || fail 'invalid rollback model.'
    unaffected='.services | del(."mautrix-whatsapp")'
    section='[.services."mautrix-whatsapp".volumes[] | select(.target=="/data")]'
    original_data=$(jq -ceS --arg source "$data" "$section | select(length==1 and .[0].type==\"bind\" and .[0].source==\$source and (.[0].read_only != true))" <<< "$original") ||
        fail 'Compose model does not match the live data bind.'
    jq -e --arg socket "$target" --arg binary "$binary" '
        .services."mautrix-whatsapp" as $c | ($c != null) and
        all($c.volumes[]; .target != $socket and .target != $binary)
        ' <<< "$original" >/dev/null || fail 'the selected Compose model does not describe the detached connector.'
    jq -e --arg image "$previous" '.services."mautrix-whatsapp"|.image==$image and .pull_policy=="never"' <<< "$rollback" >/dev/null ||
        fail 'rollback model does not preserve the exact image.'
    for models in "$candidate" "$rollback"; do
        [[ $(jq -ceS "$unaffected" <<< "$models") == "$(jq -ceS "$unaffected" <<< "$original")" &&
           $(jq -ceS "$section" <<< "$models") == "$original_data" ]] ||
            fail 'staging would change another service or the original data bind.'
    done
    jq -e --arg image "$previous" --arg bridge "$bridge" --arg volume "$volume" --arg user "$uid:$gid" --arg group "$socket_gid" '
        .services."mautrix-whatsapp" as $c | $c.image==$image and $c.pull_policy=="never" and $c.user==$user and
        (($c.group_add | map(tostring) | index($group)) != null) and
        ([$c.volumes[]|select(.target=="/usr/bin/mautrix-whatsapp" and .source==$bridge and .read_only==true)]|length)==1 and
        ([$c.volumes[]|select(.target=="/run/mautrix-whatsapp-call" and .source=="verified-native-call-socket" and .read_only==true)]|length)==1 and
        .volumes."verified-native-call-socket".name==$volume' <<< "$candidate" >/dev/null ||
        fail 'the resolved candidate does not match the verified socket and runtime identity.'
    [[ $(docker inspect -f '{{.Image}}' "$c") == "$live" ]] || fail 'original connector changed during staging.'
    jq -n --arg project "$project" --arg image "$live" --arg data "$data" --arg sha "$expected" \
        --argjson gid "$gid" '{project:$project,image_id:$image,data_directory:$data,binary_sha256:$sha,original_gid:$gid}' \
        > "$tmp/stage-receipt.json"
    local file dest
    for file in connector-candidate.json connector-rollback.json stage-receipt.json; do
        dest="$stage/$file"
        if [[ -e $dest || -L $dest ]]; then
            [[ -f $dest && ! -L $dest && $(stat -c '%u:%a' "$dest") == "$(id -u):600" ]] &&
                cmp -s "$tmp/$file" "$dest" || fail 'existing private stage differs; it was not overwritten.'
        else
            ln -- "$tmp/$file" "$dest" || fail 'cannot save the connector overlay.'
        fi
    done
    printf '%s\n' 'Connector staging passed; no services were switched.' "Candidate overlay: $stage/connector-candidate.json" "Rollback overlay: $stage/connector-rollback.json"
)

case_kind=unsupported
if [[ -z $c ]]; then
    case_kind=no-connector
elif [[ -n $g ]]; then
    if [[ -f $config/go-cutover-journal.json.activated && ! -e $config/go-cutover-journal.json.restored ]]; then
        case_kind=go-active-with-recorded-native-fallback
    else
        case_kind=existing-go-or-mixed
    fi
elif [[ -z $n && -z $p ]]; then
    # A prior local release may have no containers but still own identities.
    if [[ -e $project_dir/matrixrtc || -L $project_dir/matrixrtc ||
          -e $project_dir/compose.matrixrtc.yml || -L $project_dir/compose.matrixrtc.yml ]] ||
       grep -Eiq ' [^ ]*(matrixrtc.*(worker|provision)|whatsapp.*rtc.*(worker|provision))' <<< "$inventory"; then
        case_kind=legacy-layout-needs-reviewed-migration
    elif [[ -e $project_dir/mautrix-whatsapp-call/worker-state || -L $project_dir/mautrix-whatsapp-call/worker-state ||
            -e $migration || -L $migration ]]; then
        case_kind=unattached-existing-state
    else
        case_kind=messaging-only
    fi
elif native_layout; then
    case_kind=native-upgrade
else
    case_kind=native-worker-needs-connector-wiring
fi
printf 'Deployment: %s\n' "$case_kind"
if [[ $action == inspect ]]; then
    if [[ -n "$n" ]]; then
        if native=$(native_state) && ready=$(native_ready_snapshot "$native"); then
            printf 'Ready native identities: %s\n' "$(jq length <<< "$ready")"
        else
            printf 'Ready native identities: cannot verify; do not treat as a fresh installation.\n'
        fi
    fi
    case "$case_kind" in
        native-upgrade) printf 'Next: prepare private approved migration plans before switching services.\n' ;;
        messaging-only) printf 'Next: use the separate initial Go deployment for an existing messaging bridge.\n' ;;
        native-worker-needs-connector-wiring) printf 'Next: review connector version and rollback; the live bridge is not on the native worker socket.\n' ;;
        *) printf 'Preserve the existing state and review the topology before changing services.\n' ;;
    esac
    exit 0
fi

if [[ $action == stage-detached ]]; then
    [[ $case_kind == native-worker-needs-connector-wiring ]] || fail 'expected a detached stock connector.'
    normalize_detached_compose
    stage_detached
    exit
fi

[[ $case_kind == native-upgrade || $case_kind == native-worker-needs-connector-wiring ]] ||
    fail 'this action requires the existing native worker and provisioner; no fresh install was attempted.'
verify_worker
if [[ $replace_unfinished == true ]]; then checkpoint_unfinished_preparation; fi
connector_stage=null legacy_discover=false
if [[ $action == prepare && -z $query_login && -z $query_ghost ]]; then
    if [[ ! -e $config/profiles.json && ! -L $config/profiles.json && ! -e $config/approval-plan.json && ! -L $config/approval-plan.json ]]; then
        legacy_import=true
        legacy_discover=true
    elif [[ -f $config/migration-plan.json && ! -L $config/migration-plan.json ]] &&
         jq -e '.discover_legacy_routes==true and .import_legacy_trust==true' "$config/migration-plan.json" >/dev/null; then
        legacy_import=true
        legacy_discover=true
    fi
fi
if [[ $action == prepare && -f $config/migration-plan.json && ! -L $config/migration-plan.json ]] &&
   jq -e '.preserve_current_restrictions==true' "$config/migration-plan.json" >/dev/null; then
    preserve_current=true
fi
if [[ $preserve_current == true && $legacy_discover != true ]]; then
    fail 'current restrictions can only be preserved from an automatic legacy discovery.'
fi
if [[ $case_kind == native-worker-needs-connector-wiring ]]; then
    if [[ $action == apply ]]; then
        (( confirm && backup && focus )) || fail 'apply requires --maintenance-confirmed, --backup-confirmed, and --focus-verified.'
    fi
    # Validate all existing local profile and route coverage before even
    # staging the detached connector. Staging never switches a service.
    native=$(native_state) || fail 'cannot verify original native state.'
    ready=$(native_ready_snapshot "$native") || fail 'cannot verify the native identity inventory.'
    if [[ $legacy_discover == false || -e $config/profiles.json ]]; then
        full_native_plan "$ready"
    fi
    normalize_detached_compose
    if [[ $action == apply ]]; then check_recorded_plan; fi
    stage_detached
    connector_stage=$(cat "$config/connector-staging/stage-receipt.json")
fi

if [[ $action == apply ]]; then
    (( confirm && backup && focus )) || fail 'apply requires --maintenance-confirmed, --backup-confirmed, and --focus-verified.'
    check_recorded_plan
    native=$(native_state) || fail 'cannot read the original private native state.'
    ready=$(native_ready_snapshot "$native") || fail 'cannot verify the current native identity inventory.'
    full_native_plan "$ready"
    [[ -f $config/native-migration-coverage.json && ! -L $config/native-migration-coverage.json &&
       $(stat -c '%u:%a' -- "$config/native-migration-coverage.json") == "$(id -u):600" ]] ||
        fail 'no full inventory was recorded after successful preparation.'
    coverage=$(coverage_record "$ready" | { read -r record && installed_coverage "$record"; }) || fail 'could not verify the reviewed plans and prepared policy.'
    [[ $(cat "$config/native-migration-coverage.json") == "$coverage" ]] ||
        fail 'the native ready set or approved plan changed since preparation; no cutover was attempted.'
    [[ -f $plan && ! -L $plan && -f $config/worker.json && ! -L $config/worker.json ]] ||
        fail 'run prepare successfully before applying.'
    # Keep the recorded plan immutable after an apply attempt.
    [[ ! -e $config/go-cutover-journal.json && ! -L $config/go-cutover-journal.json ]] ||
        fail 'a cutover journal already exists; inspect or use the documented rollback.'
    tmp=$(mktemp "$config/.maintenance.XXXXXXXX")
    trap 'rm -f -- "$tmp"' EXIT
    jq '.maintenance_window_confirmed = true' "$plan" > "$tmp"
    mv -Tf -- "$tmp" "$plan"
    "$worker" --build-cutover-image "$plan"
    current_ready=$(native_ready_snapshot "$native") || fail 'could not recheck native coverage after preparing the image.'
    current_coverage=$(coverage_record "$current_ready" | { read -r record && installed_coverage "$record"; }) || fail 'could not recheck plans and installed policy after preparing the image.'
    [[ $current_coverage == "$coverage" ]] || fail 'native identities or approval plans changed; no cutover was attempted.'
    "$worker" --apply-go-cutover "$plan"
    exit
fi

# Prepare is explicit: it can issue a scoped Matrix device, but never stop
# or recreate an existing service. Do not invent a trust plan from a roster.
[[ ( -n $query_login && -n $query_ghost ) || $legacy_discover == true ]] ||
    fail 'prepare requires both approved query selectors or a complete automatic legacy discovery.'
native=$(native_state) || fail 'cannot read the original private native state.'
ready=$(native_ready_snapshot "$native") || fail 'cannot verify the current native identity inventory.'
coverage=
if [[ $legacy_discover == false || -e $config/profiles.json ]]; then
    full_native_plan "$ready"
    coverage=$(coverage_record "$ready") || fail 'could not fingerprint the approved plans.'
    printf 'Prepared coverage: %s native identities matched the reviewed plans.\n' "$(jq length <<< "$ready")"
else
    [[ $(jq length <<< "$ready") -gt 0 ]] || fail 'no native ready identity is available for automatic migration.'
fi
for container_id in "$c" "$n" "$p"; do
    [[ $(docker inspect -f '{{ index .Config.Labels "com.docker.compose.project.working_dir" }}' "$container_id") == "$project_dir" ]] ||
        fail 'the running containers use a different Compose project directory.'
    [[ $(docker inspect -f '{{.State.Running}}' "$container_id") == true ]] ||
        fail 'the previous connector, worker and provisioner must still be running.'
done
owner=$(docker inspect -f '{{.Config.User}}' "$n")
[[ $owner =~ ^([0-9]+):([1-9][0-9]*)$ ]] || fail 'the native worker must declare explicit numeric UID and non-root socket GID.'
uid=${BASH_REMATCH[1]}; gid=${BASH_REMATCH[2]}
[[ $(id -u) == "$uid" ]] || fail "run prepare as native worker UID $uid with authorized Docker access."
s=$(mount_info "$n" "$native_target")
native=$(mount_value "$s" Source)
[[ $(mount_value "$s" Type) == bind && $native == /* && -d $native && $(realpath -e -- "$native") == "$native" &&
   -d $native/identities && -d $native/seen-calls && ! -L $native/seen-calls ]] || fail 'the original state/replay ledger must be a real private bind.'
if [[ $migration == "$native" || $migration == "$native/"* || $native == "$migration/"* ]]; then
    fail 'the Go preparation must not overlap the original native state.'
fi
# Docker root may not be allowed to inspect the executable symlink of a
# connector that dropped root. Match argv[0] and comm, then read its UID.
effective_uid=$(docker exec -i --user 0 "$c" sh -s <<'IDENTITY'
for p in /proc/[0-9]*; do
    [ -r "$p/cmdline" ] && [ -r "$p/comm" ] || continue
    program=$(tr '\000' '\n' 2>/dev/null < "$p/cmdline" | head -n 1) || continue
    case "$program" in /usr/bin/mautrix-whatsapp|mautrix-whatsapp) ;; *) continue ;; esac
    IFS= read -r comm < "$p/comm" || continue
    case "$comm" in mautrix-whatsap|mautrix-whatsapp) ;; *) continue ;; esac
    awk '/^Uid:/ {print $3; exit}' "$p/status"
done
IDENTITY
)
[[ $effective_uid =~ ^[1-9][0-9]*$ && $effective_uid != "$uid" ]] || fail 'could not verify a separate effective connector UID.'
for dir in "$migration" "$config" "$gos" "$socket"; do
    [[ ! -L $dir ]] || fail "refusing a symlink: $dir"
done
mkdir -p -m 0700 -- "$config"
mkdir -p -- "$gos" "$socket"
chmod 0700 -- "$gos"
chmod 0710 -- "$socket"
chgrp "$gid" "$socket"
[[ $(stat -c '%u:%g:%a' -- "$socket") == "$uid:$gid:710" && $(stat -c '%u:%a' -- "$config") == "$uid:700" ]] ||
    fail 'incorrect private configuration or socket directory ownership.'
private_create() {
    local destination=$1 scratch
    scratch=$(mktemp "$config/.plan.XXXXXXXX")
    cat > "$scratch"
    if [[ -e $destination || -L $destination ]]; then
        if [[ -f $destination && ! -L $destination && $(stat -c '%u:%a' -- "$destination") == "$uid:600" ]] &&
            cmp -s -- "$scratch" "$destination"; then
            rm -- "$scratch"; return
        fi
        rm -- "$scratch"; fail "existing private file differs: $destination"
    fi
    if ! ln -- "$scratch" "$destination"; then rm -- "$scratch"; fail "could not reserve $destination"; fi
    rm -- "$scratch"
}

base="$config/resolved-base.json"
prep_overlay="$config/go-preparation.json"
go_overlay="$config/go-cutover.json"
prepare_overlay_plan="$config/provisioning-overlay-plan.json"
cutover_plan="$config/cutover-overlay-plan.json"
resolved=$("${compose[@]}" config --format json) || fail 'could not render the exact existing Compose configuration.'
printf '%s\n' "$resolved" | private_create "$base"
unset resolved
write_overlay_plan() {
    jq -n --arg base "$base" --arg run "$socket" --arg old "$native" --arg state "$gos" --arg config "$config" \
        --arg release "$release" --arg overlay "$2" --argjson uid "$effective_uid" --argjson stage "$connector_stage" --argjson import "$legacy_import" '{
          resolved_base_compose_file:$base, go_runtime_host_dir:$run, native_state_host_dir:$old,
          go_state_host_dir:$state, go_config_host_dir:$config, verified_go_artifact_dir:$release,
          new_overlay_file:$overlay, observed_connector_uid:$uid
        } + (if $stage==null then {} else {detached_connector:$stage} end)
          + (if $import then {import_legacy_trust:true} else {} end)' | private_create "$1"
}
write_overlay_plan "$prepare_overlay_plan" "$prep_overlay"
write_overlay_plan "$cutover_plan" "$go_overlay"
jq -n --arg login "$query_login" --arg ghost "$query_ghost" --argjson import "$legacy_import" --argjson discover "$legacy_discover" --argjson preserve "$preserve_current" '{
  profiles_plan_file:"/run/matrixrtc-go/config/profiles.json", approvals_plan_file:"/run/matrixrtc-go/config/approval-plan.json",
  go_config_directory:"/run/matrixrtc-go/config", query_login_id:$login, query_ghost_user_id:$ghost, one_time_key_target:25
 } + (if $import then {import_legacy_trust:true} else {} end)
   + (if $discover then {discover_legacy_routes:true} else {} end)
   + (if $preserve then {preserve_current_restrictions:true} else {} end)' | private_create "$config/migration-plan.json"
files_json=$(printf '%s\n' "${files[@]}" | jq -R . | jq -s .)
jq -n --arg project "$project" --arg directory "$project_dir" --arg overlay "$cutover_plan" \
    --arg coverage "$config/native-migration-coverage.json" --argjson files "$files_json" '{
  compose_project:$project, project_directory:$directory, base_compose_files:$files, overlay_plan_file:$overlay,
  native_coverage_file:$coverage, maintenance_window_confirmed:false
}' | private_create "$plan"

recorded_overlay() {
    local flag=$1 input=$2 out=$3 recorded=$3.sha256 actual
    if [[ -e $out || -L $out ]]; then
        [[ -f $out && ! -L $out && -f $recorded && ! -L $recorded &&
           $(stat -c '%u:%a' -- "$out") == "$uid:600" &&
           $(stat -c '%u:%a' -- "$recorded") == "$uid:600" ]] ||
            fail "unverified existing overlay: $out"
        actual=$(sha256sum < "$out")
        [[ ${actual%% *} == "$(cat -- "$recorded")" ]] || fail "existing overlay was changed: $out"
    else
        [[ ! -e $recorded && ! -L $recorded ]] || fail "orphaned overlay checksum: $recorded"
        "$worker" "$flag" "$input"
        actual=$(sha256sum < "$out")
        printf '%s\n' "${actual%% *}" | private_create "$recorded"
    fi
}
recorded_overlay --prepare-provisioning-overlay "$prepare_overlay_plan" "$prep_overlay"
run_preparation() (
    # The live connector owns its inputs. A capability-dropped preparation
    # container needs its own owner-only copies, but only for this invocation.
    # Keep the persistent overlay free of copied credentials and clean up on
    # success or failure. Do not chmod/chown the original input files.
    local container=mautrix-whatsapp-call-go-prepare
    local inputs rebind json row target_path source_path mode owner temp='' dest
    local -a extra=()
    trap 'if [[ -n $temp ]]; then rm -rf -- "$temp"; fi' EXIT
    inputs=$(jq -ce --arg service "$container" --argjson legacy "$legacy_import" '
      .services[$service].volumes as $v |
      ["/run/secrets/mautrix-whatsapp-registration.yaml"] +
        (if $legacy then ["/run/secrets/mautrix-whatsapp-config.yaml", "/run/secrets/matrixrtc_store_passphrase"] else [] end)
      | map(. as $t | [$v[] | select(.target==$t)] |
        if length==1 and .[0].type=="bind" and .[0].read_only==true and (.[0].source|type)=="string"
        then .[0] else error("missing private preparation bind") end)
    ' "$prep_overlay") || fail 'cannot verify the preparation input mounts.'
    rebind='[]'
    while IFS= read -r row; do
        target_path=$(jq -er '.target' <<< "$row")
        source_path=$(jq -er '.source' <<< "$row")
        [[ $source_path == /* && -f $source_path && ! -L $source_path &&
           $(realpath -e -- "$source_path") == "$source_path" ]] || fail 'preparation input must be a regular local file.'
        read -r owner mode < <(stat -c '%u %a' -- "$source_path")
        [[ $owner =~ ^[0-9]+$ && ( $mode == 600 || $mode == 400 ) ]] ||
            fail 'preparation input must be private to its owner (0400 or 0600).'
        [[ $owner != "$uid" ]] || continue
        [[ $owner == "$effective_uid" ]] || fail 'unexpected owner of a private preparation input.'
        [[ -n $temp ]] || temp=$(mktemp -d "$config/.private-inputs.XXXXXXXX")
        dest="$temp/${target_path##*/}"
        install -m 0600 -- "$source_path" "$dest" || fail 'cannot stage an owner-only preparation input.'
        [[ $(stat -c '%u:%a' -- "$dest") == "$uid:600" ]] ||
            fail 'temporary preparation input is not private to the container user.'
        rebind=$(jq -cn --argjson list "$rebind" --arg source "$dest" --arg target "$target_path"             '$list + [{type:"bind",source:$source,target:$target,read_only:true,bind:{create_host_path:false}}]')
    done < <(jq -c '.[]' <<< "$inputs")
    if [[ -n $temp ]]; then
        jq -n --arg service "$container" --argjson volumes "$rebind"             '{services:{($service):{volumes:$volumes}}}' > "$temp/compose.json"
        extra=(-f "$temp/compose.json")
        printf '%s\n' 'Staged temporary owner-only copies of the original connector inputs.'
    fi
    "${compose[@]}" -f "$prep_overlay" "${extra[@]}" --profile matrixrtc-go-preparation run --rm --no-deps --build "$container"
)
run_preparation
recorded_overlay --prepare-cutover-overlay "$cutover_plan" "$go_overlay"
current_ready=$(native_ready_snapshot "$native") || fail 'could not recheck native identity coverage after preparation.'
[[ "$current_ready" == "$ready" ]] || fail 'native identities changed during preparation; no cutover was attempted.'
full_native_plan "$current_ready"
current_coverage=$(coverage_record "$current_ready") || fail 'could not recheck approved plans after preparation.'
[[ -z "$coverage" || "$current_coverage" == "$coverage" ]] ||
    fail 'the approved plans changed during preparation; no cutover was attempted.'
coverage="$current_coverage"
if [[ $legacy_import == true ]]; then
    [[ -f $config/native-legacy-trust.json && ! -L $config/native-legacy-trust.json ]] ||
        fail 'no verified legacy trust receipt was created.'
fi
coverage=$(installed_coverage "$coverage") || fail 'could not fingerprint the prepared policy.'
printf '%s\n' "$coverage" | private_create "$config/native-migration-coverage.json"
printf 'Go configuration and cutover plan prepared. Running services were not switched.\n'
