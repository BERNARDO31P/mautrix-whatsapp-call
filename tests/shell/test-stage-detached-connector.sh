#!/usr/bin/env bash
set -Eeuo pipefail
repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)
root=$(mktemp -d)
trap 'rm -rf -- "$root"' EXIT
export TEST_ROOT="$root" TEST_UID="$(id -u)"
export TEST_GID="$(id -g)"; if [[ $TEST_GID == 0 ]]; then export TEST_GID=29319; fi
mkdir -p "$root/bin" "$root/project/data" "$root/native/identities" "$root/release/bridge" "$root/release/go-runtime/worker"
cat > "$root/project/compose.yml" <<'YAML'
services:
  mautrix-whatsapp:
    image: stock
    volumes:
      - ./data:/data
YAML
cat > "$root/project/native.yml" <<'YAML'
services:
  mautrix-whatsapp:
    depends_on: [synapse]
    volumes:
      - ./data:/usr/bin/mautrix-whatsapp:ro
      - ./data:/run/mautrix-whatsapp-call
  synapse:
    image: unchanged
YAML
mkdir "$root/private"
(umask 077; for f in mautrix-whatsapp-registration.yaml mautrix-whatsapp-config.yaml matrixrtc_store_passphrase; do
    printf 'synthetic input\n' > "$root/private/$f"
done)
cat > "$root/bin/stat" <<'MOCK'
#!/usr/bin/env bash
if [[ $1 == -c && $2 == '%u %a' && ${*: -1} == "$TEST_ROOT/private/"* && $FIXTURE == layered ]]; then
    printf '%s 600\n' "$((TEST_UID+100))"
else
    exec /usr/bin/stat "$@"
fi
MOCK
chmod +x "$root/bin/stat"
cat > "$root/release/go-runtime/worker/mautrix-whatsapp-call-worker" <<'WORKER'
#!/usr/bin/env bash
set -Eeuo pipefail
case "$1" in
wire-self-test|tls-self-test) ;;
--prepare-provisioning-overlay|--prepare-cutover-overlay)
    jq -e '.detached_connector.project=="matrix" and (.detached_connector.image_id|startswith("sha256:"))' "$2" >/dev/null
    out=$(jq -r .new_overlay_file "$2")
    (umask 077
     jq -n --arg dir "$TEST_ROOT/private" '
       {services:{"mautrix-whatsapp-call-go-prepare":{image:"example.invalid/go-prepare",volumes:
        (["mautrix-whatsapp-registration.yaml","mautrix-whatsapp-config.yaml","matrixrtc_store_passphrase"]
          | map({source:($dir+"/"+.),type:"bind",read_only:true,target:("/run/secrets/"+.)}))}}}
     ' > "$out");;
--build-cutover-image|--apply-go-cutover)
    jq -e '.maintenance_window_confirmed==true' "$2" >/dev/null
    printf '%s\n' "$1" >> "$TEST_ROOT/docker-actions";;
*) exit 96;;
esac
WORKER
printf '#!/bin/sh\nexit 0\n' > "$root/release/bridge/mautrix-whatsapp-call-bridge"
chmod +x "$root/release/go-runtime/worker/mautrix-whatsapp-call-worker" "$root/release/bridge/mautrix-whatsapp-call-bridge"
hash=$(sha256sum < "$root/release/bridge/mautrix-whatsapp-call-bridge")
worker_hash=$(sha256sum < "$root/release/go-runtime/worker/mautrix-whatsapp-call-worker")
jq -n --arg hash "${hash%% *}" --arg worker_hash "${worker_hash%% *}" '{schema:2,backend:"go",channel:"go-only",bridge_base_revision:"d69a1eeb45ce83d42c0359bb1b2f17788ef96f92",bridge_stock_launcher_sha256:"4877fff3eb0c7fdda7d0e9221aaae5c6babb8fa69787e4f7f778c84684588762",executables:{"bridge/mautrix-whatsapp-call-bridge":$hash,"go-runtime/worker/mautrix-whatsapp-call-worker":$worker_hash}}' > "$root/release/BUILD-RECORD.json"
cat > "$root/bin/docker" <<'MOCK'
#!/usr/bin/env bash
set -Eeuo pipefail
c=aaaaaaaaaaaa n=bbbbbbbbbbbb p=cccccccccccc
live=sha256:$(printf '%064d' 1)
case "$1" in
ps)
    printf '%s mautrix-whatsapp\n%s mautrix-whatsapp-call-worker\n%s mautrix-whatsapp-call-provisioner\n' "$c" "$n" "$p";;
inspect)
    case "$3" in
        *Mounts*)
            if [[ $4 == "$c" ]]; then
                jq -n --arg path "$TEST_ROOT/project/data" '[{Type:"bind",Destination:"/data",Source:$path,RW:true}]'
            else
                jq -n --arg path "$TEST_ROOT/native" '[{Type:"bind",Destination:"/var/lib/mautrix-whatsapp-call",Source:$path,RW:true},
                    {Type:"volume",Name:"matrix-native-socket",Destination:"/run/mautrix-whatsapp-call",Source:"/docker/volumes/matrix-native-socket",RW:true}]'
            fi;;
        *State.Running*) echo true;;
        *config_files*)
            if [[ $FIXTURE == ambiguous-files ]]; then echo "$TEST_ROOT/project/compose.yml,$TEST_ROOT/project/native.yml"; else echo "$TEST_ROOT/project/compose.yml"; fi;;
        *working_dir*) echo "$TEST_ROOT/project";;
        *Config.User*) echo "$TEST_UID:$TEST_GID";;
        *Config.Cmd*) echo '["/docker-run.sh"]';;
        *Config.Entrypoint*) echo null;;
        *Image*) echo "$live";;
        *) exit 90;;
    esac;;
exec)
    if [[ $2 == "$c" && $4 == --version ]]; then
        if [[ $FIXTURE == wrong-revision ]]; then echo 'mautrix-whatsapp outdated.abc12345'; else touch "$TEST_ROOT/staging-owner"; echo 'mautrix-whatsapp v26.11+dev.d69a1eeb'; fi
    elif [[ $2 == --user && $4 == "$c" && $5 == sha256sum && $6 == /docker-run.sh ]]; then
        if [[ $FIXTURE == wrong-launcher ]]; then
            printf '%064d  /docker-run.sh\n' 9
        else
            echo '4877fff3eb0c7fdda7d0e9221aaae5c6babb8fa69787e4f7f778c84684588762  /docker-run.sh'
        fi
    elif [[ $2 == -i && $5 == "$c" ]]; then
        cat >/dev/null
        if [[ -f "$TEST_ROOT/staging-owner" ]]; then
            rm -- "$TEST_ROOT/staging-owner"
            # The mock represents a reviewed bare argv and unreadable
            # /proc/PID/cwd: only an authenticated launcher supplies path.
            [[ "${9:-0}" == 1 ]] || exit 0
            echo "$((TEST_UID+100)):100"
        else
            echo "$((TEST_UID+100))"
        fi
    else exit 91; fi;;
volume) [[ $2 == inspect && $3 == matrix-native-socket ]];;
image)
    if [[ $2 == inspect ]]; then
        [[ -f "$TEST_ROOT/tagged" ]] || exit 1
        if [[ $FIXTURE == wrong-image ]]; then echo "sha256:$(printf '%064d' 2)"; else echo "$live"; fi
    elif [[ $2 == tag && $3 == "$live" ]]; then
        touch "$TEST_ROOT/tagged"
    else exit 92; fi;;
run)
    [[ " $* " == *" --network none "* && " $* " == *" --pull never "* && " $* " != *"target=/data"* ]] || exit 93
    printf 'isolated-version\n' >> "$TEST_ROOT/docker-actions";;
compose)
    if [[ " $* " == *" run --rm --no-deps --build mautrix-whatsapp-call-go-prepare "* ]]; then
        cfg="$TEST_ROOT/project/mautrix-whatsapp-call/go/config"
        if [[ $FIXTURE == layered ]]; then
            staged=()
            for arg; do [[ $arg != */.private-inputs.*/compose.json ]] || staged+=("$arg"); done
            [[ ${#staged[@]} == 1 ]]
            doc="${staged[0]}"
            if [[ ${MATRIXRTC_TEST_COMPOSE:-} ]]; then
                args=("$@")
                for ((x=1; x<${#args[@]}; x++)); do [[ ${args[x]} != run ]] || break; done
                doc=$(mktemp "$TEST_ROOT/resolved-prep.XXXXXXXX")
                "$MATRIXRTC_TEST_COMPOSE" "${args[@]:1:x-1}" config --format json > "$doc"
            fi
            inputs=$(jq -er '.services["mautrix-whatsapp-call-go-prepare"].volumes | select(length==3) | .[] | select(.read_only==true) | .source' "$doc")
            [[ $(wc -l <<< "$inputs") == 3 ]]
            while IFS= read -r input; do
                [[ $input == "$cfg"/.private-inputs.* && $(stat -c '%u:%a' "$input") == "$TEST_UID:600" ]]
                cmp -s "$input" "$TEST_ROOT/private/${input##*/}"
            done <<< "$inputs"
            if [[ ${MATRIXRTC_TEST_COMPOSE:-} ]]; then rm -- "$doc"; fi
            printf 'checked-private-inputs\n' >> "$TEST_ROOT/docker-actions"
        fi
        if jq -e '.discover_legacy_routes == true' "$cfg/migration-plan.json" >/dev/null; then
            jq -e '.import_legacy_trust == true and .query_login_id=="" and .query_ghost_user_id==""' "$cfg/migration-plan.json" >/dev/null
            (umask 077
             printf '{"profiles":[{"login_id":"login","user_id":"@fixture:example.invalid","fallback_device_id":"NATIVE"}]}\n' > "$cfg/profiles.json"
             printf '{"routes":[{"login_id":"login","ghost_mxid":"@fixture:example.invalid"}]}\n' > "$cfg/approval-plan.json"
             printf '[{"proof":"synthetic-only"}]\n' > "$cfg/native-legacy-trust.json")
            printf 'auto-discovery\n' >> "$TEST_ROOT/docker-actions"
        fi
        (umask 077; printf '{"revision":1}\n' > "$cfg/approvals.json"; printf '{"enable_calls":true}\n' > "$cfg/worker.json")
        printf 'prepare-only\n' >> "$TEST_ROOT/docker-actions"
        exit
    fi
    [[ " $* " == *" config --format json "* ]] || {
        printf 'unexpected mutation\n' >> "$TEST_ROOT/docker-actions"; exit 94;
    }
    if [[ ${MATRIXRTC_TEST_COMPOSE:-} ]]; then
        shift
        exec "$MATRIXRTC_TEST_COMPOSE" "$@"
    fi
    original=$(jq -nc --arg path "$TEST_ROOT/project/data" '{services:{"mautrix-whatsapp":{image:"stock",volumes:[{type:"bind",source:$path,target:"/data"}]},synapse:{image:"unchanged"}}}')
    stock=$original
    if [[ " $* " == *" $TEST_ROOT/project/native.yml "* ]]; then
        original=$(jq -c '.services."mautrix-whatsapp" |= (.depends_on=["synapse"] | .volumes += [{type:"bind",target:"/run/mautrix-whatsapp-call"},{type:"bind",target:"/usr/bin/mautrix-whatsapp"}])' <<< "$original")
    fi
    for arg in "$@"; do
        case "$arg" in
            */.connector-base.*.yml|*/stock-connector-base.yml)
                grep -Fq "file: \"$TEST_ROOT/project/compose.yml\"" "$arg"
                original=$stock;;
            */connector-candidate.json)
                jq -c --argjson base "$original" '
                  .services."mautrix-whatsapp".volumes = ($base.services."mautrix-whatsapp".volumes + .services."mautrix-whatsapp".volumes)
                  | .services.synapse = $base.services.synapse
                ' "$arg"
                exit;;
            */connector-rollback.json)
                jq -c --argjson base "$original" '
                  .services."mautrix-whatsapp".volumes = $base.services."mautrix-whatsapp".volumes
                  | .services.synapse = $base.services.synapse
                ' "$arg"
                exit;;
        esac
    done
    echo "$original";;
*) exit 95;;
esac
MOCK
chmod +x "$root/bin/docker"
export PATH="$root/bin:$PATH"
run() {
    local fixture=$1; shift
    if (( $# == 0 )); then set -- --stage-detached; fi
    local -a extra=()
    case "$fixture" in layered|ambiguous-files) extra=(--compose "$root/project/native.yml");; esac
    FIXTURE=$fixture bash "$repo/build/go/go-runtime/install-or-upgrade.sh" --project-directory "$root/project" \
        --project matrix --compose "$root/project/compose.yml" "${extra[@]}" --release-directory "$root/release" "$@"
}
if run wrong-revision; then exit 1; fi
if run wrong-launcher; then exit 1; fi
[[ ! -e "$root/tagged" && ! -e "$root/docker-actions" ]]
for i in 1 2; do run correct | grep -Fx 'Connector staging passed; no services were switched.'; done
if run wrong-image; then exit 1; fi
stage="$root/project/mautrix-whatsapp-call/go/config/connector-staging"
[[ $(stat -c '%a' "$stage/connector-rollback.json") == 600 && $(stat -c '%a' "$stage/connector-candidate.json") == 600 ]]
jq -e '.services."mautrix-whatsapp".pull_policy=="never"' "$stage/connector-rollback.json" >/dev/null
[[ $(sort -u "$root/docker-actions") == 'isolated-version' ]]
if run correct --apply --maintenance-confirmed --backup-confirmed --focus-verified; then exit 1; fi
if run correct --prepare --query-login login --query-ghost '@fixture:example.invalid'; then exit 1; fi
cfg="$root/project/mautrix-whatsapp-call/go/config"
mkdir "$root/native/identities/fixture" "$root/native/seen-calls"
printf '{"user_id":"@fixture:example.invalid","device_id":"NATIVE"}\n' > "$root/native/identities/fixture/matrixrtc-ready-v1"
(umask 077; printf '{"profiles":[{"login_id":"login","user_id":"@fixture:example.invalid","fallback_device_id":"NATIVE"}]}\n' > "$cfg/profiles.json"
printf '{"routes":[{"login_id":"login","ghost_mxid":"@fixture:example.invalid"}]}\n' > "$cfg/approval-plan.json")
run correct --prepare --query-login login --query-ghost '@fixture:example.invalid'
if run correct --prepare --replace-unfinished-preparation; then exit 1; fi
[[ $(grep -c '^prepare-only$' "$root/docker-actions") == 1 ]]
! grep -q '^--apply-go-cutover$' "$root/docker-actions"
run correct --apply --maintenance-confirmed --backup-confirmed --focus-verified
[[ $(grep -c '^--apply-go-cutover$' "$root/docker-actions") == 1 ]]
! grep -q 'unexpected mutation' "$root/docker-actions"
mv "$root/project/mautrix-whatsapp-call/go" "$root/existing-review"
: > "$root/docker-actions"
if run ambiguous-files --prepare; then exit 1; fi
mkdir -p -m 0700 "$cfg"
(umask 077; jq -n --arg dir "$root/project" --arg cfg "$cfg" '{
  compose_project:"matrix", project_directory:$dir, maintenance_window_confirmed:false,
  base_compose_files:[$dir+"/compose.yml",$dir+"/native.yml",$cfg+"/stock-connector-base.yml"]
}' > "$cfg/docker-cutover.json")
run layered --prepare --replace-unfinished-preparation --preserve-current-restrictions
saved=$(find "$cfg" -mindepth 2 -maxdepth 2 -path '*/.unfinished-preparation.*/docker-cutover.json' -print -quit)
[[ -n $saved && $(stat -c '%a' "$(dirname "$saved")") == 700 ]]
jq -e '.preserve_current_restrictions==true' "$cfg/native-migration-coverage.json" >/dev/null
jq -e '.base_compose_files|length==3 and (.[2]|endswith("/stock-connector-base.yml"))' "$cfg/docker-cutover.json" >/dev/null
[[ $(stat -c '%a' "$cfg/stock-connector-base.yml") == 600 ]]
jq -e '.services."mautrix-whatsapp"|((.depends_on // {})|length)==0 and all(.volumes[]; .target=="/data")' "$cfg/resolved-base.json" >/dev/null
jq -e '.services.synapse.image=="unchanged"' "$cfg/resolved-base.json" >/dev/null
jq -e '.legacy_trust_sha256 | test("^[0-9a-f]{64}$")' "$cfg/native-migration-coverage.json" >/dev/null
[[ $(grep -c '^auto-discovery$' "$root/docker-actions") == 1 ]]
[[ $(grep -c '^checked-private-inputs$' "$root/docker-actions") == 1 ]]
[[ -z $(find "$cfg" -mindepth 1 -maxdepth 1 -name '.private-inputs.*' -print -quit) ]]
! grep -q '^--apply-go-cutover$' "$root/docker-actions"
printf '[]\n' > "$cfg/native-legacy-trust.json"
if run layered --apply --maintenance-confirmed --backup-confirmed --focus-verified; then exit 1; fi
! grep -q '^--apply-go-cutover$' "$root/docker-actions"
printf 'Detached connector staging, automatic preparation and gated activation fixture: PASS\n'
