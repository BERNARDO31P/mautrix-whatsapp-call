#!/usr/bin/env bash
set -Eeuo pipefail
repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)
script="$repo/build/go/go-runtime/install-or-upgrade.sh"
command -v jq >/dev/null || { echo 'jq is required for migration fixture tests.' >&2; exit 1; }
state=$(mktemp -d)
trap 'rm -rf -- "$state"' EXIT
export TEST_ROOT="$state"
export TEST_UID="$(id -u)" TEST_GID="$(id -g)"
if [[ $TEST_GID == 0 ]]; then export TEST_GID=29319; fi
mkdir -p "$state/bin" "$state/project/mautrix-whatsapp-call/go/config" "$state/native/identities" "$state/native/seen-calls"
chmod 0700 "$state/project/mautrix-whatsapp-call/go/config"
touch "$state/project/docker-compose.yml"
(umask 077; printf 'fixture registration\n' > "$state/registration.yaml")
mkdir -p "$state/release/go-runtime/worker"
cat >"$state/bin/docker" <<'MOCK'
#!/usr/bin/env bash
set -Eeuo pipefail
c=aaaaaaaaaaaa n=bbbbbbbbbbbb p=cccccccccccc g=dddddddddddd
if [[ $1 == ps ]]; then
    printf '%s mautrix-whatsapp\n' "$c"
    case "$FIXTURE" in
        native|disconnected|different|mixed|duplicate)
            printf '%s mautrix-whatsapp-call-worker\n%s mautrix-whatsapp-call-provisioner\n' "$n" "$p" ;;
    esac
    [[ $FIXTURE != mixed ]] || printf '%s mautrix-whatsapp-call-go-worker\n' "$g"
    [[ $FIXTURE != duplicate ]] || printf '%s mautrix-whatsapp-call-worker\n' ffffffffffff
elif [[ $1 == inspect ]]; then
    if [[ $3 == *Mounts* ]]; then
        id=$4
        if [[ $id == "$c" && $FIXTURE == disconnected ]]; then echo '[]'; exit; fi
        if [[ $id == "$c" || $id == "$n" ]]; then
            socket=matrix-old-socket
            [[ $id != "$c" || $FIXTURE != different ]] || socket=other
            jq -n --arg socket "$socket" --arg state "$TEST_ROOT/native" '[
                 {Type:"volume", Source:$socket, Destination:"/run/mautrix-whatsapp-call"},
                 {Type:"bind", Source:$state, Destination:"/var/lib/mautrix-whatsapp-call"}]'
        else
            jq -n --arg state "$TEST_ROOT/native" '[{Type:"bind", Source:$state, Destination:"/var/lib/mautrix-whatsapp-call"}]'
        fi
    elif [[ $3 == *working_dir* ]]; then
        echo "$TEST_ROOT/project"
    elif [[ $3 == *Config.User* ]]; then
        echo "$TEST_UID:$TEST_GID"
    elif [[ $3 == *State.Running* ]]; then
        echo true
    else
        exit 90
    fi
elif [[ $1 == exec ]]; then
    echo "$((TEST_UID + 123))"
elif [[ $1 == compose ]]; then
    case " $* " in
        *" config --format json "*) echo '{"services":{"fixture":{}}}';;
        *" run --rm --no-deps --build mautrix-whatsapp-call-go-prepare "*)
            cfg="$TEST_ROOT/project/mautrix-whatsapp-call/go/config"
            jq -e '.approvals_plan_file == "/run/matrixrtc-go/config/approval-plan.json"' "$cfg/migration-plan.json" >/dev/null
            (umask 077; printf '{"revision":1}\n' > "$cfg/approvals.json")
            printf '{"enable_calls":true}\n' > "$TEST_ROOT/project/mautrix-whatsapp-call/go/config/worker.json"
            printf 'prepare-run\n' >> "$TEST_ROOT/docker-operations";;
        *) exit 91 ;;
    esac
else
    exit 92
fi
MOCK
cat > "$state/release/go-runtime/worker/mautrix-whatsapp-call-worker" <<'MOCK'
#!/usr/bin/env bash
set -Eeuo pipefail
case "$1" in
    wire-self-test|tls-self-test) ;;
    --prepare-provisioning-overlay|--prepare-cutover-overlay)
        out=$(jq -r .new_overlay_file "$2")
        (umask 077; set -C
         jq -n --arg source "$TEST_ROOT/registration.yaml" '{services:{"mautrix-whatsapp-call-go-prepare":{volumes:[
           {source:$source,type:"bind",read_only:true,target:"/run/secrets/mautrix-whatsapp-registration.yaml"}
         ]}}}' > "$out")
        printf '%s\n' "$1" >> "$TEST_ROOT/worker-operations" ;;
    --build-cutover-image|--apply-go-cutover|--rollback-go-cutover)
        jq -e '.maintenance_window_confirmed == true' "$2" >/dev/null
        printf '%s\n' "$1" >> "$TEST_ROOT/worker-operations" ;;
    *) exit 93 ;;
esac
MOCK
chmod +x "$state/bin/docker" "$state/release/go-runtime/worker/mautrix-whatsapp-call-worker"
digest=$(sha256sum < "$state/release/go-runtime/worker/mautrix-whatsapp-call-worker")
jq -n --arg h "${digest%% *}" '{schema:2, backend:"go", channel:"go-only", executables:{"go-runtime/worker/mautrix-whatsapp-call-worker":$h}}' > "$state/release/BUILD-RECORD.json"
export PATH="$state/bin:$PATH"
run() {
    FIXTURE=$1 bash "$script" "${@:2}" --project-directory "$state/project" --project matrix \
        --compose "$state/project/docker-compose.yml" --release-directory "$state/release"
}
run native | grep -Fx 'Deployment: native-upgrade'
run disconnected | grep -Fx 'Deployment: native-worker-needs-connector-wiring'
run different | grep -Fx 'Deployment: native-worker-needs-connector-wiring'
run mixed | grep -Fx 'Deployment: existing-go-or-mixed'
run fresh | grep -Fx 'Deployment: unattached-existing-state'
if run duplicate; then exit 1; fi
if run disconnected --prepare; then exit 1; fi
if run native --apply --maintenance-confirmed --backup-confirmed; then exit 1; fi
[[ ! -e $state/docker-operations && ! -e $state/worker-operations ]]
config="$state/project/mautrix-whatsapp-call/go/config"
mkdir -p "$state/native/identities/one" "$state/native/identities/two"
printf '{"user_id":"@one:example.invalid","device_id":"D1"}\n' > "$state/native/identities/one/matrixrtc-ready-v1"
printf '{"user_id":"@two:example.invalid","device_id":"D2"}\n' > "$state/native/identities/two/matrixrtc-ready-v1"
(umask 077; cat > "$config/profiles.json" <<'PROFILE'
{"profiles":[{"user_id":"@one:example.invalid","fallback_device_id":"D1","login_id":"login"}]}
PROFILE
cat > "$config/approval-plan.json" <<'APPROVAL'
{"routes":[{"login_id":"login","ghost_mxid":"@one:example.invalid"}]}
APPROVAL
)
run native | grep -Fx 'Ready native identities: 2'
if run native --prepare --query-login login --query-ghost '@one:example.invalid'; then exit 1; fi
[[ ! -e $state/docker-operations && ! -e $state/worker-operations ]]
(umask 077; cat > "$config/profiles.json" <<'PROFILE'
{"profiles":[{"user_id":"@one:example.invalid","fallback_device_id":"D1","login_id":"login"},{"user_id":"@two:example.invalid","fallback_device_id":"D2","login_id":"login"}]}
PROFILE
)
if run native --prepare --query-login login --query-ghost '@one:example.invalid'; then exit 1; fi
[[ ! -e $state/docker-operations && ! -e $state/worker-operations ]]
(umask 077; cat > "$config/approval-plan.json" <<'APPROVAL'
{"routes":[{"login_id":"login","ghost_mxid":"@one:example.invalid","bridge_bot_mxid":"@one:example.invalid","room_id":"!group:example.invalid","slot_id":"m.call#room","peer":"123@g.us","group":true}],"group_publishers":[{"login_id":"login","ghost_mxid":"@two:example.invalid","room_id":"!group:example.invalid","slot_id":"m.call#room","group_jid":"123@g.us"}]}
APPROVAL
)
cp "$config/approval-plan.json" "$state/matching-approval.json"
for bad in     '.group_publishers[0].room_id="!another:example.invalid"'     '.group_publishers[0].group_jid="456@g.us"'     '.group_publishers[0].slot_id="m.call#other"'     '.group_publishers[0].login_id="other-login"'     '.routes[0].group=false'     '.routes[0].bridge_bot_mxid="@another:example.invalid"'; do
    jq "$bad" "$state/matching-approval.json" > "$config/approval-plan.json"
    if run native --prepare --query-login login --query-ghost '@one:example.invalid'; then exit 1; fi
    [[ ! -e $state/docker-operations && ! -e $state/worker-operations ]]
done
cat "$state/matching-approval.json" > "$config/approval-plan.json"
run native --prepare --query-login login --query-ghost '@ghost:example.invalid'
run native --prepare --query-login login --query-ghost '@ghost:example.invalid'
[[ $(grep -c '^prepare-run$' "$state/docker-operations") == 2 ]]
[[ $(grep -c '^--prepare-cutover-overlay$' "$state/worker-operations") == 1 ]]
jq -e '.maintenance_window_confirmed == false' "$config/docker-cutover.json" >/dev/null
jq -e '.native_ready | length==2' "$config/native-migration-coverage.json" >/dev/null
printf '\n' >> "$config/approval-plan.json"
if run native --apply --maintenance-confirmed --backup-confirmed --focus-verified; then exit 1; fi
if test "$(grep -c '^--apply-go-cutover$' "$state/worker-operations" || true)" != 0; then exit 1; fi
sed -i '$d' "$config/approval-plan.json"
printf '{"revision":2}\n' > "$config/approvals.json"
if run native --apply --maintenance-confirmed --backup-confirmed --focus-verified; then exit 1; fi
if test "$(grep -c '^--apply-go-cutover$' "$state/worker-operations" || true)" != 0; then exit 1; fi
printf '{"revision":1}\n' > "$config/approvals.json"
run native --apply --maintenance-confirmed --backup-confirmed --focus-verified
run mixed --rollback
grep -Fx -- '--apply-go-cutover' "$state/worker-operations"
grep -Fx -- '--rollback-go-cutover' "$state/worker-operations"
mv "$state/project/mautrix-whatsapp-call" "$state/archived-test-state"
run fresh | grep -Fx 'Deployment: messaging-only'
mkdir "$state/project/matrixrtc"
run fresh | grep -Fx 'Deployment: legacy-layout-needs-reviewed-migration'
if run fresh --prepare; then exit 1; fi
printf 'Upgrade detection, safe staging, activation gate and rollback invocation: PASS\n'
