#!/usr/bin/env bash
set -euo pipefail

curl() { command curl --connect-timeout 5 --max-time 30 "$@"; }

RTC_EVENT_TYPES=(
    "m.rtc.slot"
    "org.matrix.msc4143.rtc.slot"
    "m.rtc.member"
    "org.matrix.msc4143.rtc.member"
    "org.matrix.msc3401.call.member"
    "m.call.member"
    "m.rtc.invite"
    "m.rtc.notification"
    "org.matrix.msc4075.rtc.notification"
    "m.rtc.decline"
    "org.matrix.msc4310.rtc.decline"
)

# Keep the same event classification and restriction markers as the bridge.
# Sticky member/slot events also use message-event authorization, so preserve
# the stricter inherited rule when either event form is used.
rtc_power_policy() {
    local json="$1" mode="$2" floor="${3:-100}"
    jq -c --arg mode "$mode" --argjson floor "$floor" \
        --argjson types "$(printf '%s\n' "${RTC_EVENT_TYPES[@]}" | jq -R . | jq -s .)" '
        def state_only($k): $k == "org.matrix.msc3401.call.member" or $k == "m.call.member";
        def state_or_message($k): $k == "m.rtc.slot" or $k == "org.matrix.msc4143.rtc.slot" or $k == "m.rtc.member" or $k == "org.matrix.msc4143.rtc.member";
        def inherited($k):
            if state_only($k) then [(.state_default // 50)]
            elif state_or_message($k) then [(.state_default // 50), (.events_default // 0)]
            else [(.events_default // 0)] end;
        reduce $types[] as $key (.;
            ("org.mautrix.whatsapp.rtc.previous." + $key) as $previous |
            ("org.mautrix.whatsapp.rtc.inherited." + $key) as $inherited |
            (inherited($key)) as $defaults |
            ((.events // {}) | has($key)) as $explicit |
            .events[$inherited] as $old_inherited |
            ($explicit and $old_inherited != null and
                .events[$key] == (if $old_inherited == 0 then 100 else $old_inherited end)) as $owned_inherited |
            (if $explicit then .events[$key] else ($defaults | min) end) as $effective |
            (([$floor] + $defaults) | max) as $inherited_floor |
            if $mode == "enable" then
                # Migration deliberately enables ordinary legacy portals, but
                # never overrides custom inherited defaults or managed restrictions.
                if ($explicit | not) and ((.events // {}) | (has($previous) or has($inherited)) | not)
                    and (if state_only($key) then (.state_default // 50) == 50
                         elif state_or_message($key) then (.state_default // 50) == 50 and (.events_default // 0) == 0
                         else (.events_default // 0) == 0 end)
                then .events[$key] = 0 else . end
            elif $mode == "restrict" and ($owned_inherited or ($explicit | not)) then
                if ($defaults | min) < $floor then
                    .events[$inherited] = (if $inherited_floor == 100 then 0 else $inherited_floor end)
                    | .events[$key] = $inherited_floor | del(.events[$previous])
                elif $owned_inherited then
                    del(.events[$key], .events[$inherited], .events[$previous])
                else . end
            elif $mode == "restrict" and $effective < $floor then
                .events[$previous] = $effective | .events[$key] = $floor | del(.events[$inherited])
            elif $mode == "control" and $effective < $floor then
                .events[$key] = (if $explicit then $floor else $inherited_floor end)
            else . end)
    ' <<<"$json"
}

merge_power_levels() {
    rtc_power_policy "$1" enable
}

restrict_power_levels() {
    rtc_power_policy "$1" restrict
}

bot_control_levels() {
    local json="$1"
    local human="$2"
    local bot="$3"
    jq -c --arg human "$human" --arg bot "$bot" '{
        human: ((.users[$human] // .users_default // 0) | tonumber),
        bot: ((.users[$bot] // .users_default // 0) | tonumber)
    }' <<<"$json"
}

restrict_bot_control_power_levels() {
    local json="$1"
    local human="$2"
    local bot="$3"
    local levels human_level bot_level

    levels="$(bot_control_levels "$json" "$human" "$bot")"
    human_level="$(jq -r '.human' <<<"$levels")"
    bot_level="$(jq -r '.bot' <<<"$levels")"

    if (( bot_level <= human_level )); then
        printf '%s\n' "$json"
        return 0
    fi

    # Preserve stronger explicit and inherited restrictions.
    rtc_power_policy "$json" control "$bot_level"
}

merge_direct_mapping() {
    local direct_json="$1"
    local ghost="$2"
    local room="$3"
    jq -c --arg ghost "$ghost" --arg room "$room" \
        '.[$ghost] = (((.[$ghost] // []) + [$room]) | unique)' <<<"$direct_json"
}

# Only remove an old PN association when the authoritative DM has a joined
# LID ghost, one human, and no other active members aside from the bridge bot.
# The caller must already have verified WhatsApp DM portal metadata.
stale_pn_targets() {
    local state="$1" bot="$2" human="$3" ghost="$4" server="$5" regexes="$6"
    jq -c --arg bot "$bot" --argjson regexes "$regexes" \
        --arg human "$human" --arg ghost "$ghost" --arg server "$server" '
        def is_ghost($u): any($regexes[]; . as $rx | ($u | test($rx)));
        def localpart: split(":")[0];
        [.[] | select(.type == "m.room.member")] as $members
        | [$members[] | select(.content.membership == "join" or .content.membership == "invite")
            | .state_key as $u | select($u != $bot) | $u] | unique as $active
        | if ($ghost | endswith(":" + $server)) and ($ghost | localpart | test("^@whatsapp_lid-[0-9]+$"))
             and is_ghost($ghost) and ($active == ([$human, $ghost] | sort))
             and any($members[]; .state_key == $ghost and .content.membership == "join")
             and any($members[]; .state_key == $human and .content.membership == "join")
          then [$members[] | select(.content.membership == "leave") | .state_key
            | select(endswith(":" + $server) and (localpart | test("^@whatsapp_[0-9]+$")))
            | . as $u | select(is_ghost($u) and $u != $bot)] | unique
          else [] end
    ' <<<"$state"
}

normalize_direct_mapping() {
    local direct_json="$1" ghost="$2" room="$3" stale="$4"
    jq -c --arg ghost "$ghost" --arg room "$room" --argjson stale "$stale" '
        .[$ghost] = (((.[$ghost] // []) + [$room]) | unique)
        | reduce $stale[] as $old (. ;
            if $old != $ghost and ((.[$old] // []) | index($room)) != null
            then .[$old] |= map(select(. != $room))
                | if .[$old] == [] then del(.[$old]) else . end
            else . end)
    ' <<<"$direct_json"
}

# Only the known bridge bot may be added. Preserve other service members and
# unknown content fields, and reject malformed state rather than replacing it.
merge_functional_members() {
    local hints_json="$1" bot="$2"
    jq -ce --arg bot "$bot" '
        select(type == "object")
        | select((has("service_members") | not) or
                 (.service_members | type == "array" and all(.[]; type == "string")))
        | if ((.service_members // []) | index($bot)) == null
          then .service_members = ((.service_members // []) + [$bot])
          else . end
    ' <<<"$hints_json"
}

select_direct_candidate() {
    local members_json="$1" hints_json="$2" bot_mxid="$3" server="$4" ghost_regexes_json="$5"
    jq -cn --argjson members "$members_json" --argjson hints "$hints_json" \
        --argjson ghost_regexes "$ghost_regexes_json" --arg bot "$bot_mxid" --arg server "$server" '
        def is_ghost($u): any($ghost_regexes[]; . as $rx | ($u | test($rx)));
        ($hints.service_members // []) as $service
        | ($members.joined | keys) as $joined
        | [$joined[] | select(. != $bot)] as $humans
        | [$humans[] as $u | select(is_ghost($u)) | $u] as $ghosts
        | [$humans[] as $u | select(is_ghost($u) | not) | $u] as $realHumans
        | if (($service | index($bot)) != null and ($joined | index($bot)) != null
            and ($humans | length) == 2 and ($ghosts | length) == 1
            and ($realHumans | length) == 1 and ($realHumans[0] | endswith(":" + $server)))
          then {ghost:$ghosts[0], human:$realHumans[0]} else empty end
    '
}

# The protocol and channel come from the bridge info it published for its portal.
# Fail closed on ambiguous or foreign bridge metadata. A group can have one remaining ghost.
portal_kind() {
    python3 -B "$(dirname "${BASH_SOURCE[0]}")/worker/portal_kind.py" "$2" "$3" <<<"$1"
}

select_group_candidate() {
    local members_json="$1"
    local hints_json="$2"
    local encryption_json="$3"
    local bot_mxid="$4"
    local server="$5"
    local ghost_regexes_json="$6"
    jq -cn \
        --argjson members "$members_json" \
        --argjson hints "$hints_json" \
        --argjson encryption "$encryption_json" \
        --argjson ghost_regexes "$ghost_regexes_json" \
        --arg bot "$bot_mxid" \
        --arg server "$server" '
        def is_ghost($u): any($ghost_regexes[]; . as $rx | ($u | test($rx)));
        select($encryption.algorithm == "m.megolm.v1.aes-sha2")
        | ($hints.service_members // []) as $service
        | ($members.joined | keys) as $joined
        | [$joined[] as $u | select(($service | index($u)) == null) | $u] as $humans
        | [$humans[] as $u | select(is_ghost($u)) | $u] as $ghosts
        | [$humans[] as $u | select(is_ghost($u) | not) | $u] as $realHumans
        | if (
            ($service | index($bot)) != null
            and ($joined | index($bot)) != null
            and any($realHumans[]; endswith(":" + $server))
          ) then {human:$realHumans[0], ghosts:$ghosts} else empty end
    '
}

select_bot_control_room() {
    local members_json="$1"
    local bot_mxid="$2"
    local server="$3"
    local ghost_regexes_json="$4"
    jq -cn \
        --argjson members "$members_json" \
        --argjson ghost_regexes "$ghost_regexes_json" \
        --arg bot "$bot_mxid" \
        --arg server "$server" '
        def is_ghost($u): any($ghost_regexes[]; . as $rx | ($u | test($rx)));
        ($members.joined | keys) as $joined
        | [$joined[] | select(. != $bot)] as $others
        | [$others[] as $u | select(is_ghost($u)) | $u] as $ghosts
        | [$others[] as $u | select(is_ghost($u) | not) | $u] as $humans
        | if (($joined | index($bot)) != null and ($ghosts|length)==0 and ($humans|length)==1 and ($humans[0]|endswith(":"+$server)))
          then {human:$humans[0]} else empty end
    '
}

run_self_test() {
    local b="@whatsappbot:example.org" state input_kind
    state='[{"type":"m.bridge","sender":"@whatsappbot:example.org","content":{"bridgebot":"@whatsappbot:example.org","protocol":{"id":"whatsapp"},"channel":{"id":"42@g.us"},"com.beeper.room_type.v2":"dm"}}]'
    [[ "$(portal_kind "$state" "$b" '[]')" == group ]]
    input_kind="$(jq -c '.[0].content.channel.id="1@s.whatsapp.net"' <<<"$state")"
    [[ "$(portal_kind "$input_kind" "$b" '[]')" == dm ]]
    [[ "$(portal_kind "$(jq -c '.[0].sender="@foreign:example.org"' <<<"$state")" "$b" '[]')" == other ]]
    [[ "$(portal_kind '[]' "$b" '[]')" == none ]]
    local mixed
    mixed="$(jq -c '. + [.[0] | .sender="@foreign:example.org"]' <<<"$input_kind")"
    [[ "$(portal_kind "$mixed" "$b" '[]')" == other ]]
    mixed="$(jq -c '. + [.[0] | .type="uk.half-shot.bridge"]' <<<"$input_kind")"
    [[ "$(portal_kind "$mixed" "$b" '[]')" == dm ]]

    local input='{"users":{"@whatsappbot:example.org":100},"users_default":0,"events_default":0,"state_default":50,"events":{"m.room.name":0}}'
    local merged
    merged="$(merge_power_levels "$input")"
    jq -e '
        .events["m.room.name"] == 0 and
        .events["m.rtc.slot"] == 0 and
        .events["org.matrix.msc4143.rtc.slot"] == 0 and
        .events["m.rtc.member"] == 0 and
        .events["org.matrix.msc4143.rtc.member"] == 0 and
        .events["org.matrix.msc3401.call.member"] == 0 and
        .events["m.call.member"] == 0 and
        .events["m.rtc.invite"] == 0 and
        .events["m.rtc.notification"] == 0 and
        .events["org.matrix.msc4075.rtc.notification"] == 0 and
        .events["m.rtc.decline"] == 0 and
        .events["org.matrix.msc4310.rtc.decline"] == 0 and
        .state_default == 50 and
        .users["@whatsappbot:example.org"] == 100
    ' <<<"$merged" >/dev/null

    local restricted='{"events":{"m.rtc.slot":100,"m.rtc.invite":50}}'
    restricted="$(merge_power_levels "$restricted")"
    jq -e '.events["m.rtc.slot"] == 100 and .events["m.rtc.invite"] == 50 and .events["m.rtc.member"] == 0' <<<"$restricted" >/dev/null

    local custom='{"state_default":75,"events_default":40,"events":{"m.room.name":5}}'
    local custom_after
    custom_after="$(merge_power_levels "$custom")"
    jq -e --argjson before "$custom" '. == $before' <<<"$custom_after" >/dev/null
    local mixed_defaults='{"state_default":50,"events_default":60,"events":{}}'
    jq -e '.events == {"org.matrix.msc3401.call.member":0,"m.call.member":0}' \
        <<<"$(merge_power_levels "$mixed_defaults")" >/dev/null
    local high='{"state_default":120,"events_default":110,"events":{}}'
    jq -e --argjson before "$high" '. == $before' <<<"$(restrict_power_levels "$high")" >/dev/null
    local split='{"state_default":120,"events_default":40,"events":{}}'
    split="$(restrict_power_levels "$split")"
    jq -e '.events["m.rtc.member"] == 120 and .events["org.mautrix.whatsapp.rtc.inherited.m.rtc.member"] == 120' <<<"$split" >/dev/null
    split="$(restrict_power_levels "$(jq -c '.state_default = 130' <<<"$split")")"
    jq -e '.events["m.rtc.member"] == 130' <<<"$split" >/dev/null
    split="$(restrict_power_levels "$(jq -c '.events_default = 110' <<<"$split")")"
    jq -e '.events == {}' <<<"$split" >/dev/null

    local owned='{"state_default":75,"events_default":40,"events":{"m.rtc.invite":12,"m.room.name":5}}'
    local owned_after
    owned_after="$(restrict_power_levels "$owned")"
    jq -e '
        .events["m.rtc.member"] == 100 and
        .events["org.mautrix.whatsapp.rtc.inherited.m.rtc.member"] == 0 and
        (.events | has("org.mautrix.whatsapp.rtc.previous.m.rtc.member") | not) and
        .events["m.rtc.invite"] == 100 and
        .events["org.mautrix.whatsapp.rtc.previous.m.rtc.invite"] == 12 and
        (.events | has("org.mautrix.whatsapp.rtc.inherited.m.rtc.invite") | not) and
        .events["m.room.name"] == 5 and .state_default == 75 and .events_default == 40
    ' <<<"$owned_after" >/dev/null
    jq -e --argjson before "$owned_after" '. == $before' <<<"$(restrict_power_levels "$owned_after")" >/dev/null
    jq -e --argjson before "$owned_after" '. == $before' <<<"$(merge_power_levels "$owned_after")" >/dev/null
    local stale_marker='{"events":{"org.mautrix.whatsapp.rtc.previous.m.rtc.slot":25}}'
    jq -e '.events | has("m.rtc.slot") | not' <<<"$(merge_power_levels "$stale_marker")" >/dev/null
    local control_high='{"users":{"@human:example.org":20,"@bot:example.org":100},"state_default":150,"events_default":120,"events":{}}'
    jq -e --argjson before "$control_high" '. == $before' \
        <<<"$(restrict_bot_control_power_levels "$control_high" "@human:example.org" "@bot:example.org")" >/dev/null

    local tied_admin='{"users":{"@owner:example.org":100,"@whatsappbot:example.org":100},"users_default":0,"events":{"m.rtc.slot":100,"m.rtc.invite":100}}'
    local tied_after
    tied_after="$(restrict_bot_control_power_levels "$tied_admin" '@owner:example.org' '@whatsappbot:example.org')"
    jq -e --argjson before "$tied_admin" '. == $before' <<<"$tied_after" >/dev/null
    local human_above='{"users":{"@human:example.org":100,"@whatsappbot:example.org":50},"users_default":0,"events":{"m.room.name":75}}'
    local human_after
    human_after="$(restrict_bot_control_power_levels "$human_above" '@human:example.org' '@whatsappbot:example.org')"
    jq -e --argjson before "$human_above" '. == $before' <<<"$human_after" >/dev/null

    local elevated_bot='{"users":{"@owner:example.org":75,"@whatsappbot:example.org":9001},"users_default":0,"events":{"m.rtc.slot":100,"m.rtc.invite":9500,"m.room.name":42},"state_default":50,"invite":70}'
    elevated_bot="$(restrict_bot_control_power_levels "$elevated_bot" '@owner:example.org' '@whatsappbot:example.org')"
    jq -e '
        .users["@owner:example.org"] == 75 and
        .users["@whatsappbot:example.org"] == 9001 and
        .events["m.rtc.slot"] == 9001 and
        .events["m.rtc.invite"] == 9500 and
        .events["m.rtc.member"] == 9001 and
        .events["m.rtc.decline"] == 9001 and
        .events["m.room.name"] == 42 and .state_default == 50 and .invite == 70
    ' <<<"$elevated_bot" >/dev/null

    local default_tie='{"users_default":100,"events":{}}'
    local default_after
    default_after="$(restrict_bot_control_power_levels "$default_tie" '@owner:example.org' '@whatsappbot:example.org')"
    jq -e --argjson before "$default_tie" '. == $before' <<<"$default_after" >/dev/null

    local direct='{"@existing:example.org":["!existing:example.org"]}'
    direct="$(merge_direct_mapping "$direct" '@whatsapp_123:example.org' '!wa:example.org')"
    jq -e '."@existing:example.org" == ["!existing:example.org"] and ."@whatsapp_123:example.org" == ["!wa:example.org"]' <<<"$direct" >/dev/null

    local members='{"joined":{"@whatsappbot:example.org":{},"@owner:example.org":{},"@whatsapp_123:example.org":{}}}'
    local hints='{"service_members":["@whatsappbot:example.org"]}'
    local encryption='{"algorithm":"m.megolm.v1.aes-sha2"}'
    local candidate
    local ghost_regexes='["^@whatsapp_.+:example\\.org$"]'
    candidate="$(select_direct_candidate "$members" "$hints" '@whatsappbot:example.org' 'example.org' "$ghost_regexes")"
    jq -e '.ghost == "@whatsapp_123:example.org" and .human == "@owner:example.org"' <<<"$candidate" >/dev/null

    local repaired
    repaired="$(merge_functional_members '{}' "$b")"
    jq -e --arg bot "$b" '.service_members == [$bot]' <<<"$repaired" >/dev/null
    [[ "$(merge_functional_members "$repaired" "$b")" == "$repaired" ]]
    repaired="$(merge_functional_members '{"service_members":["@service:example.org"],"extension":{"keep":true}}' "$b")"
    jq -e --arg bot "$b" '.service_members == ["@service:example.org",$bot] and .extension.keep' <<<"$repaired" >/dev/null
    ! merge_functional_members '{"service_members":"invalid"}' "$b" >/dev/null
    ! merge_functional_members '{"service_members":[null]}' "$b" >/dev/null
    ! merge_functional_members '[]' "$b" >/dev/null
    ! merge_functional_members '{"service_members":null}' "$b" >/dev/null
    candidate="$(select_direct_candidate "$members" "$hints" "$b" 'example.org' "$ghost_regexes")"
    jq -e '.ghost == "@whatsapp_123:example.org" and .human == "@owner:example.org"' <<<"$candidate" >/dev/null
    [[ -z "$(select_direct_candidate '{"joined":{"@owner:example.org":{},"@whatsapp_123:example.org":{}}}' "$hints" "$b" 'example.org' "$ghost_regexes")" ]]

    local group='{"joined":{"@whatsappbot:example.org":{},"@owner:example.org":{},"@alice:example.org":{},"@whatsapp_123:example.org":{}}}'
    [[ -z "$(select_direct_candidate "$group" "$hints" '@whatsappbot:example.org' 'example.org' "$ghost_regexes")" ]]
    local extra_hints='{"service_members":["@whatsappbot:example.org","@alice:example.org"]}'
    [[ -z "$(select_direct_candidate "$group" "$extra_hints" "$b" 'example.org' "$ghost_regexes")" ]]

    local group_members='{"joined":{"@whatsappbot:example.org":{},"@owner:example.org":{},"@whatsapp_123:example.org":{},"@whatsapp_456:example.org":{}}}'
    local group_candidate
    group_candidate="$(select_group_candidate "$group_members" "$hints" "$encryption" '@whatsappbot:example.org' 'example.org' "$ghost_regexes")"
    jq -e '.human == "@owner:example.org" and (.ghosts|length) == 2' <<<"$group_candidate" >/dev/null

    local bot_control='{"joined":{"@whatsappbot:example.org":{},"@owner:example.org":{}}}'
    jq -e '.human == "@owner:example.org"' <<<"$(select_bot_control_room "$bot_control" '@whatsappbot:example.org' 'example.org' "$ghost_regexes")" >/dev/null
    [[ -z "$(select_bot_control_room "$members" '@whatsappbot:example.org' 'example.org' "$ghost_regexes")" ]]

    local custom_members='{"joined":{"@whatsappbot:example.org":{},"@owner:example.org":{},"@wa-custom-123:example.org":{}}}'
    local custom_regexes='["^@wa-custom-.+:example\\.org$"]'
    candidate="$(select_direct_candidate "$custom_members" "$hints" '@whatsappbot:example.org' 'example.org' "$custom_regexes")"
    jq -e '.ghost == "@wa-custom-123:example.org" and .human == "@owner:example.org"' <<<"$candidate" >/dev/null

    local lid="@whatsapp_lid-456:example.org" pn="@whatsapp_123:example.org"
    local human="@owner:example.org" room="!wa:example.org"
    local state='[{"type":"m.room.member","state_key":"@whatsapp_123:example.org","content":{"membership":"leave"}},{"type":"m.room.member","state_key":"@whatsapp_lid-456:example.org","content":{"membership":"join"}},{"type":"m.room.member","state_key":"@owner:example.org","content":{"membership":"join"}},{"type":"m.room.member","state_key":"@whatsappbot:example.org","content":{"membership":"join"}}]'
    local stale original normalized invited
    stale="$(stale_pn_targets "$state" "$b" "$human" "$lid" "example.org" "$ghost_regexes")"
    jq -e --arg pn "$pn" '. == [$pn]' <<<"$stale" >/dev/null
    original='{"@whatsapp_123:example.org":["!wa:example.org","!other:example.org"],"@whatsapp_lid-456:example.org":["!wa:example.org"],"@unrelated:example.org":["!unrelated:example.org"]}'
    normalized="$(normalize_direct_mapping "$original" "$lid" "$room" "$stale")"
    jq -e --arg pn "$pn" --arg lid "$lid" '.[$pn] == ["!other:example.org"] and .[$lid] == ["!wa:example.org"] and .["@unrelated:example.org"] == ["!unrelated:example.org"]' <<<"$normalized" >/dev/null
    [[ "$(normalize_direct_mapping "$normalized" "$lid" "$room" "$stale")" == "$normalized" ]]
    jq -e --arg pn "$pn" 'has($pn) | not' <<<"$(normalize_direct_mapping '{"@whatsapp_123:example.org":["!wa:example.org"]}' "$lid" "$room" "$stale")" >/dev/null
    invited="$(jq -c '. + [{"type":"m.room.member","state_key":"@extra:example.org","content":{"membership":"invite"}}]' <<<"$state")"
    [[ "$(stale_pn_targets "$invited" "$b" "$human" "$lid" "example.org" "$ghost_regexes")" == "[]" ]]
    [[ "$(stale_pn_targets "$(jq -c '.[0].content.membership = "ban"' <<<"$state")" "$b" "$human" "$lid" "example.org" "$ghost_regexes")" == "[]" ]]

    echo "migrate-rooms self-test: PASS"
}

if [[ "${1:-}" == "--self-test" ]]; then
    command -v jq >/dev/null
    run_self_test
    exit 0
fi

DIRECT_ONLY=0
if [[ "${1:-}" == "--direct-chats-only" ]]; then
    DIRECT_ONLY=1
    shift
fi
if (( $# != 0 )); then
    echo "Usage: $0 [--direct-chats-only|--self-test]" >&2
    exit 2
fi

ROOT="${MATRIX_ROOT:-/opt/matrix}"
REGISTRATION="${MATRIXRTC_WHATSAPP_REGISTRATION:-$ROOT/mautrix-whatsapp/registration.yaml}"
CONFIG="${MATRIXRTC_WHATSAPP_CONFIG:-$ROOT/mautrix-whatsapp/config.yaml}"
SERVER="${MATRIXRTC_SERVER_NAME:-}"
DP_TOKEN_FILE="${MATRIXRTC_DOUBLE_PUPPET_TOKEN_FILE:-$ROOT/mautrix-whatsapp-call/generated/double_puppet_as_token}"
METADATA_HELPER="${MATRIXRTC_WHATSAPP_METADATA_HELPER:-$ROOT/mautrix-whatsapp-call/resolve-appservice.py}"

command -v curl >/dev/null
command -v jq >/dev/null
command -v python3 >/dev/null

if [[ -z "$SERVER" && -f "$ROOT/.env" ]]; then
    SERVER="$(sed -n 's/^MATRIXRTC_SERVER_NAME=//p' "$ROOT/.env" | tail -1 | tr -d '\r\"')"
fi
[[ -n "$SERVER" ]] || { echo "MATRIXRTC_SERVER_NAME is required" >&2; exit 2; }
[[ -f "$REGISTRATION" ]] || { echo "WhatsApp appservice registration not found: $REGISTRATION" >&2; exit 2; }
[[ -s "$DP_TOKEN_FILE" ]] || { echo "Double-puppet appservice token not found: $DP_TOKEN_FILE" >&2; exit 2; }

[[ -f "$METADATA_HELPER" ]] || { echo "WhatsApp metadata helper not found: $METADATA_HELPER" >&2; exit 2; }

META_JSON="$(python3 "$METADATA_HELPER" \
    --registration "$REGISTRATION" \
    --config "$CONFIG" \
    --server "$SERVER")"
AS_TOKEN="$(jq -r '.as_token // empty' <<<"$META_JSON")"
BOT_LOCALPART="$(jq -r '.bot_localpart // empty' <<<"$META_JSON")"
GHOST_REGEXES_JSON="$(jq -c '.ghost_regexes // []' <<<"$META_JSON")"
DP_TOKEN="$(tr -d '\r\n' < "$DP_TOKEN_FILE")"
[[ -n "$AS_TOKEN" && -n "$BOT_LOCALPART" && -n "$DP_TOKEN" && "$GHOST_REGEXES_JSON" != "[]" ]] || { echo "Could not read required appservice metadata" >&2; exit 2; }
umask 077
PRIVATE_DIR="$(mktemp -d)"
trap 'rm -rf -- "$PRIVATE_DIR"' EXIT
printf "Authorization: Bearer %s\n" "$AS_TOKEN" > "$PRIVATE_DIR/wa.header"
printf "Authorization: Bearer %s\n" "$DP_TOKEN" > "$PRIVATE_DIR/dp.header"
unset AS_TOKEN DP_TOKEN META_JSON
DP_AUTH=(-H "@$PRIVATE_DIR/dp.header")

BOT_MXID="@${BOT_LOCALPART}:${SERVER}"
BOT_ESC="$(jq -rn --arg v "$BOT_MXID" '$v|@uri')"
HS="${MATRIXRTC_PUBLIC_HOMESERVER:-https://$SERVER}"
[[ "$HS" == https://* ]] || { echo "Migration requires an HTTPS homeserver URL" >&2; exit 2; }
AUTH=(-H "@$PRIVATE_DIR/wa.header")
AS_QUERY="user_id=$BOT_ESC"
MAP_FILE="$PRIVATE_DIR/direct.tsv"
: > "$MAP_FILE"
chmod 0600 "$MAP_FILE"

WHOAMI="$(curl -fsS "${AUTH[@]}" "$HS/_matrix/client/v3/account/whoami?$AS_QUERY")"
ACTUAL="$(jq -r '.user_id // empty' <<<"$WHOAMI")"
[[ "$ACTUAL" == "$BOT_MXID" ]] || {
    echo "WhatsApp appservice token authenticated as $ACTUAL, expected $BOT_MXID" >&2
    exit 1
}

JOINED="$(curl -fsS "${AUTH[@]}" "$HS/_matrix/client/v3/joined_rooms?$AS_QUERY")"
if ! JOINED_LIST="$(jq -er '.joined_rooms | if type == "array" and all(.[]; type == "string" and startswith("!") and (test("[[:cntrl:]]") | not)) then (join("\n")) else error("invalid joined rooms") end' <<<"$JOINED")"; then
    echo "Invalid bridge-bot joined rooms response" >&2
    exit 4
fi
SCANNED=0
FUNCTIONAL_CHANGED=0
FUNCTIONAL_FAILED=0
SCAN_FAILED=0
DIRECT_UNRESOLVED=0
POWER_FAILED=0
ELIGIBLE=0
UNENCRYPTED_DMS=0
CHANGED=0
UNCHANGED=0
GROUP_ELIGIBLE=0
BOT_CONTROL_RESTRICTED=0
BOT_CONTROL_RUNTIME_ONLY=0

scan_failure() {
    echo "Room scan failed for $ROOM: $1" >&2
    SCAN_FAILED=$((SCAN_FAILED + 1))
}

apply_portal_power_policy() {
    local policy="$1" description="$2" power updated
    local power_url="$HS/_matrix/client/v3/rooms/$ROOM_ESC/state/m.room.power_levels/?$AS_QUERY"
    if ! power="$(curl -fsS "${AUTH[@]}" "$power_url")" ||
       ! jq -e 'type == "object"' <<<"$power" >/dev/null ||
       ! updated="$("$policy" "$power")"; then
        echo "Could not read or validate RTC power levels for $ROOM" >&2
        POWER_FAILED=$((POWER_FAILED + 1))
        return 0
    fi
    if jq -e --argjson updated "$updated" '. == $updated' <<<"$power" >/dev/null; then
        UNCHANGED=$((UNCHANGED + 1))
    elif curl -fsS -X PUT "${AUTH[@]}" -H "Content-Type: application/json" --data "$updated" "$power_url" >/dev/null; then
        echo "$description: $ROOM"
        CHANGED=$((CHANGED + 1))
    else
        echo "Could not write RTC power levels for $ROOM" >&2
        POWER_FAILED=$((POWER_FAILED + 1))
    fi
}

while IFS= read -r ROOM; do
    [[ -n "$ROOM" ]] || continue
    SCANNED=$((SCANNED + 1))
    ROOM_ESC="$(jq -rn --arg v "$ROOM" '$v|@uri')"

    if ! STATE="$(curl -fsS "${AUTH[@]}" "$HS/_matrix/client/v3/rooms/$ROOM_ESC/state?$AS_QUERY")" ||
       ! jq -e 'type == "array" and all(.[]; type == "object")' <<<"$STATE" >/dev/null ||
       ! PORTAL_KIND="$(portal_kind "$STATE" "$BOT_MXID" "$GHOST_REGEXES_JSON")"; then
        scan_failure "room state unreadable"
        continue
    fi
    if (( DIRECT_ONLY )) && [[ "$PORTAL_KIND" != dm ]]; then
        continue
    fi
    if [[ "$PORTAL_KIND" != none && "$PORTAL_KIND" != dm && "$PORTAL_KIND" != group ]]; then
        continue
    fi
    if ! MEMBERS="$(curl -fsS "${AUTH[@]}" "$HS/_matrix/client/v3/rooms/$ROOM_ESC/joined_members?$AS_QUERY")" ||
       ! jq -e '.joined | type == "object" and all(.[]; type == "object")' <<<"$MEMBERS" >/dev/null; then
        scan_failure "joined members unreadable"
        continue
    fi
    BOT_CONTROL=""
    if [[ "$PORTAL_KIND" == none ]]; then
        BOT_CONTROL="$(select_bot_control_room "$MEMBERS" "$BOT_MXID" "$SERVER" "$GHOST_REGEXES_JSON" 2>/dev/null || true)"
    fi
    if [[ "$PORTAL_KIND" == none && -n "$BOT_CONTROL" ]]; then
        POWER="$(curl -fsS "${AUTH[@]}" "$HS/_matrix/client/v3/rooms/$ROOM_ESC/state/m.room.power_levels/?$AS_QUERY" 2>/dev/null || true)"
        if [[ -n "$POWER" ]]; then
            HUMAN="$(jq -r '.human' <<<"$BOT_CONTROL")"
            HUMAN_ESC="$(jq -rn --arg v "$HUMAN" '$v|@uri')"
            DIRECT_EVIDENCE="$(curl -fsS "${DP_AUTH[@]}" "$HS/_matrix/client/v3/user/$HUMAN_ESC/account_data/m.direct?user_id=$HUMAN_ESC" 2>/dev/null || echo '{}')"
            if ! jq -e --arg bot "$BOT_MXID" --arg room "$ROOM" '.[$bot] // [] | index($room)!=null' <<<"$DIRECT_EVIDENCE" >/dev/null &&
               ! jq -e --arg bot "$BOT_MXID" --arg human "$HUMAN" 'any(.[]; .type=="m.room.member" and (.state_key==$bot or .state_key==$human) and (.content.is_direct==true or .unsigned.prev_content.is_direct==true))' <<<"$STATE" >/dev/null; then
                continue
            fi
            if jq -e --arg human "$HUMAN" 'any(.[]; .type=="m.room.create" and (.content.room_version // "1" | tonumber? // 0)>=12 and ((.content.creator // .sender)==$human or ((.content.additional_creators // []) | index($human)!=null)))' <<<"$STATE" >/dev/null; then
                echo "Creator power is immutable in $ROOM; runtime decline remains active" >&2
                BOT_CONTROL_RUNTIME_ONLY=$((BOT_CONTROL_RUNTIME_ONLY+1))
                continue
            fi
            LEVELS="$(bot_control_levels "$POWER" "$HUMAN" "$BOT_MXID")"
            HUMAN_LEVEL="$(jq -r '.human' <<<"$LEVELS")"
            BOT_LEVEL="$(jq -r '.bot' <<<"$LEVELS")"
            if (( BOT_LEVEL > HUMAN_LEVEL )); then
                UPDATED="$(restrict_bot_control_power_levels "$POWER" "$HUMAN" "$BOT_MXID")"
                if ! jq -e --argjson updated "$UPDATED" '. == $updated' <<<"$POWER" >/dev/null 2>&1; then
                    PUT_WITH_CODE="$(curl -sS -w '\n%{http_code}' -X PUT "${AUTH[@]}" -H "Content-Type: application/json" --data "$UPDATED" \
                        "$HS/_matrix/client/v3/rooms/$ROOM_ESC/state/m.room.power_levels/?$AS_QUERY" 2>/dev/null || true)"
                    PUT_CODE="${PUT_WITH_CODE##*$'\n'}"
                    if [[ "$PUT_CODE" == "200" ]]; then
                        echo "RTC disabled for WhatsApp bridge-bot control room: $ROOM"
                        BOT_CONTROL_RESTRICTED=$((BOT_CONTROL_RESTRICTED + 1))
                    else
                        echo "RTC UI restriction could not be written for WhatsApp bridge-bot control room: $ROOM (HTTP $PUT_CODE); runtime decline remains active" >&2
                        BOT_CONTROL_RUNTIME_ONLY=$((BOT_CONTROL_RUNTIME_ONLY + 1))
                    fi
                fi
            else
                echo "RTC UI restriction would require changing room ownership: $ROOM (human_pl=$HUMAN_LEVEL bot_pl=$BOT_LEVEL); runtime decline remains active" >&2
                BOT_CONTROL_RUNTIME_ONLY=$((BOT_CONTROL_RUNTIME_ONLY + 1))
            fi
        fi
        continue
    fi

    [[ "$PORTAL_KIND" == dm || "$PORTAL_KIND" == group ]] || continue
    HINTS_WITH_CODE="$(curl -sS -w '\n%{http_code}' "${AUTH[@]}" "$HS/_matrix/client/v3/rooms/$ROOM_ESC/state/io.element.functional_members/?$AS_QUERY" 2>/dev/null || true)"
    HINT_CODE="${HINTS_WITH_CODE##*$'\n'}"
    HINT_BODY="${HINTS_WITH_CODE%$'\n'*}"
    if [[ "$HINT_CODE" == 404 ]] && jq -e '.errcode == "M_NOT_FOUND"' <<<"$HINT_BODY" >/dev/null 2>&1; then
        HINT_BODY="{}"
    elif [[ "$HINT_CODE" != 200 ]]; then
        if [[ "$PORTAL_KIND" == dm ]]; then
            echo "Functional-member read failed for $ROOM (HTTP $HINT_CODE)" >&2
            FUNCTIONAL_FAILED=$((FUNCTIONAL_FAILED + 1))
        else
            scan_failure "functional-member read failed (HTTP ${HINT_CODE:-unavailable})"
        fi
        continue
    fi
    if ! jq -e 'type == "object"' <<<"$HINT_BODY" >/dev/null; then
        scan_failure "invalid functional-member response"
        continue
    fi

    # New portals get the initial functional-member event from mautrix-go.
    # Repair legacy DMs before using it to classify the room or migrate calls.
    CANDIDATE=""
    if [[ "$PORTAL_KIND" == dm ]]; then
        jq -e --arg bot "$BOT_MXID" '.joined | has($bot)' <<<"$MEMBERS" >/dev/null || continue
        if ! REPAIRED_HINTS="$(merge_functional_members "$HINT_BODY" "$BOT_MXID")"; then
            echo "Invalid functional-member state; skipped: $ROOM" >&2
            FUNCTIONAL_FAILED=$((FUNCTIONAL_FAILED + 1))
            continue
        fi
        if ! jq -e --argjson updated "$REPAIRED_HINTS" '. == $updated' <<<"$HINT_BODY" >/dev/null; then
            if ! curl -fsS -X PUT "${AUTH[@]}" -H "Content-Type: application/json" --data "$REPAIRED_HINTS" \
                "$HS/_matrix/client/v3/rooms/$ROOM_ESC/state/io.element.functional_members/?$AS_QUERY" >/dev/null; then
                echo "Functional-member update failed for $ROOM; retry migration" >&2
                FUNCTIONAL_FAILED=$((FUNCTIONAL_FAILED + 1))
                continue
            fi
            echo "Functional bridge bot: $ROOM"
            FUNCTIONAL_CHANGED=$((FUNCTIONAL_CHANGED + 1))
            HINT_BODY="$REPAIRED_HINTS"
        fi
        # DM classification does not require encryption. Call eligibility does.
        CANDIDATE="$(select_direct_candidate "$MEMBERS" "$HINT_BODY" "$BOT_MXID" "$SERVER" "$GHOST_REGEXES_JSON" 2>/dev/null || true)"
        if [[ -n "$CANDIDATE" ]]; then
            GHOST="$(jq -r '.ghost' <<<"$CANDIDATE")"
            HUMAN="$(jq -r '.human' <<<"$CANDIDATE")"
            STALE="$(stale_pn_targets "$STATE" "$BOT_MXID" "$HUMAN" "$GHOST" "$SERVER" "$GHOST_REGEXES_JSON")" || STALE="[]"
            printf '%s\t%s\t%s\t%s\n' "$HUMAN" "$GHOST" "$ROOM" "$STALE" >> "$MAP_FILE"
        else
            echo "DM mapping skipped (ambiguous membership): $ROOM" >&2
            DIRECT_UNRESOLVED=$((DIRECT_UNRESOLVED + 1))
        fi
    fi
    (( DIRECT_ONLY )) && continue

    # Missing encryption state is normal in legacy rooms; authorization,
    # transport and malformed responses do not prove that encryption is absent.
    ENCRYPTION_WITH_CODE="$(curl -sS -w '\n%{http_code}' "${AUTH[@]}" "$HS/_matrix/client/v3/rooms/$ROOM_ESC/state/m.room.encryption/?$AS_QUERY" 2>/dev/null || true)"
    ENCRYPTION_CODE="${ENCRYPTION_WITH_CODE##*$'\n'}"
    ENCRYPTION_BODY="${ENCRYPTION_WITH_CODE%$'\n'*}"
    if [[ "$ENCRYPTION_CODE" == 404 ]] && jq -e '.errcode == "M_NOT_FOUND"' <<<"$ENCRYPTION_BODY" >/dev/null 2>&1; then
        ALGORITHM=""
    elif [[ "$ENCRYPTION_CODE" == 200 ]] && ALGORITHM="$(jq -er '.algorithm | strings | select(length > 0)' <<<"$ENCRYPTION_BODY")"; then
        :
    else
        scan_failure "encryption state unreadable (HTTP ${ENCRYPTION_CODE:-unavailable})"
        continue
    fi
    if [[ "$ALGORITHM" != "m.megolm.v1.aes-sha2" ]]; then
        apply_portal_power_policy restrict_power_levels "RTC permissions restricted"
        if [[ "$PORTAL_KIND" == dm ]]; then
            UNENCRYPTED_DMS=$((UNENCRYPTED_DMS + 1))
            echo "Legacy WhatsApp DM without supported encryption is not MatrixRTC-eligible: $ROOM" >&2
        fi
        continue
    fi

    GROUP_CANDIDATE="$(select_group_candidate "$MEMBERS" "$HINT_BODY" "$ENCRYPTION_BODY" "$BOT_MXID" "$SERVER" "$GHOST_REGEXES_JSON" 2>/dev/null || true)"
    if [[ "$PORTAL_KIND" == group && -n "$GROUP_CANDIDATE" ]]; then
        GROUP_ELIGIBLE=$((GROUP_ELIGIBLE + 1))
        apply_portal_power_policy merge_power_levels "Group RTC permissions"
        continue
    fi

    [[ "$PORTAL_KIND" == dm && -n "$CANDIDATE" ]] || continue
    ELIGIBLE=$((ELIGIBLE + 1))
    apply_portal_power_policy merge_power_levels "RTC permissions"
done <<<"$JOINED_LIST"

DIRECT_USERS=0
DIRECT_MAPPINGS=0
DIRECT_CHANGED=0
DIRECT_FAILED=0
DIRECT_STALE_REMOVED=0
if [[ -s "$MAP_FILE" ]]; then
    while IFS= read -r HUMAN; do
        [[ -n "$HUMAN" ]] || continue
        HUMAN_ESC="$(jq -rn --arg v "$HUMAN" '$v|@uri')"
        DP_QUERY="user_id=$HUMAN_ESC"

        DP_WHOAMI="$(curl -fsS "${DP_AUTH[@]}" "$HS/_matrix/client/v3/account/whoami?$DP_QUERY")"
        DP_ACTUAL="$(jq -r '.user_id // empty' <<<"$DP_WHOAMI")"
        [[ "$DP_ACTUAL" == "$HUMAN" ]] || { echo "Double-puppet appservice cannot impersonate $HUMAN" >&2; exit 1; }

        # Read current account data; preserve unrelated mappings and
        # never treat a failed or malformed account-data read as an empty map.
        DIRECT_WITH_CODE="$(curl -sS -w '\n%{http_code}' "${DP_AUTH[@]}" "$HS/_matrix/client/v3/user/$HUMAN_ESC/account_data/m.direct?$DP_QUERY")" || { DIRECT_FAILED=$((DIRECT_FAILED + 1)); continue; }
        DIRECT_CODE="${DIRECT_WITH_CODE##*$'\n'}"
        DIRECT_BODY="${DIRECT_WITH_CODE%$'\n'*}"
        if [[ "$DIRECT_CODE" == "404" ]] && jq -e '.errcode == "M_NOT_FOUND"' <<<"$DIRECT_BODY" >/dev/null 2>&1; then
            DIRECT_BODY='{}'
        elif [[ "$DIRECT_CODE" != "200" ]]; then
            echo "Failed to read m.direct for $HUMAN (HTTP $DIRECT_CODE)" >&2
            DIRECT_FAILED=$((DIRECT_FAILED + 1))
            continue
        fi
        if ! jq -e 'type == "object" and all(.[]; type == "array" and all(.[]; type == "string"))' <<<"$DIRECT_BODY" >/dev/null; then
            echo "Invalid m.direct for $HUMAN; not overwritten" >&2
            DIRECT_FAILED=$((DIRECT_FAILED + 1))
            continue
        fi

        UPDATED_DIRECT="$DIRECT_BODY"
        USER_MAPPINGS=0
        while IFS=$'\t' read -r MAP_HUMAN MAP_GHOST MAP_ROOM MAP_STALE; do
            [[ "$MAP_HUMAN" == "$HUMAN" ]] || continue
            UPDATED_DIRECT="$(normalize_direct_mapping "$UPDATED_DIRECT" "$MAP_GHOST" "$MAP_ROOM" "$MAP_STALE")"
            USER_MAPPINGS=$((USER_MAPPINGS + 1))
        done < "$MAP_FILE"

        if ! jq -e --argjson updated "$UPDATED_DIRECT" '. == $updated' <<<"$DIRECT_BODY" >/dev/null; then
            LATEST="$(curl -sS -w '\n%{http_code}' "${DP_AUTH[@]}" "$HS/_matrix/client/v3/user/$HUMAN_ESC/account_data/m.direct?$DP_QUERY")" || { DIRECT_FAILED=$((DIRECT_FAILED + 1)); continue; }
            CODE="${LATEST##*$'\n'}"
            LATEST_BODY="${LATEST%$'\n'*}"
            if [[ "$CODE" == 404 ]] && jq -e '.errcode == "M_NOT_FOUND"' <<<"$LATEST_BODY" >/dev/null 2>&1; then
                LATEST_BODY='{}'
            elif [[ "$CODE" != 200 ]]; then
                DIRECT_FAILED=$((DIRECT_FAILED + 1))
                continue
            fi
            if ! jq -e 'type == "object" and all(.[]; type == "array" and all(.[]; type == "string"))' <<<"$LATEST_BODY" >/dev/null; then
                DIRECT_FAILED=$((DIRECT_FAILED + 1))
                continue
            fi
            UPDATED_DIRECT="$LATEST_BODY"
            while IFS=$'\t' read -r H G R S; do
                [[ "$H" != "$HUMAN" ]] || UPDATED_DIRECT="$(normalize_direct_mapping "$UPDATED_DIRECT" "$G" "$R" "$S")"
            done < "$MAP_FILE"
            if ! jq -e --argjson updated "$UPDATED_DIRECT" '. == $updated' <<<"$LATEST_BODY" >/dev/null; then
                REMOVED="$(jq -n --argjson before "$LATEST_BODY" --argjson after "$UPDATED_DIRECT" '[$before | to_entries[] | .key as $u | .value[] | . as $r | select((($after[$u] // []) | index($r)) == null)] | length')"
                if (( REMOVED > 0 )); then
                    BACKUP="$(mktemp "$(dirname "$DP_TOKEN_FILE")/m.direct-before-pn-lid.XXXXXXXX.json")" || { DIRECT_FAILED=$((DIRECT_FAILED + 1)); continue; }
                    if ! printf '%s\n' "$LATEST_BODY" > "$BACKUP"; then
                        rm -f -- "$BACKUP"
                        DIRECT_FAILED=$((DIRECT_FAILED + 1))
                        continue
                    fi
                    echo "m.direct backup for $HUMAN: $BACKUP"
                fi
                curl -fsS -X PUT "${DP_AUTH[@]}" \
                    -H "Content-Type: application/json" \
                    --data "$UPDATED_DIRECT" \
                    "$HS/_matrix/client/v3/user/$HUMAN_ESC/account_data/m.direct?$DP_QUERY" >/dev/null || { echo "Direct mapping update skipped for $HUMAN" >&2; DIRECT_FAILED=$((DIRECT_FAILED + 1)); continue; }
                DIRECT_STALE_REMOVED=$((DIRECT_STALE_REMOVED + REMOVED))
                echo "m.direct: $HUMAN ($USER_MAPPINGS WhatsApp DM mappings, $REMOVED obsolete associations removed)"
                DIRECT_CHANGED=$((DIRECT_CHANGED + 1))
            fi
        fi
        DIRECT_USERS=$((DIRECT_USERS + 1))
        DIRECT_MAPPINGS=$((DIRECT_MAPPINGS + USER_MAPPINGS))
    done < <(cut -f1 "$MAP_FILE" | sort -u)
fi

echo "WhatsApp RTC migration complete: scanned=$SCANNED functional_changed=$FUNCTIONAL_CHANGED functional_failed=$FUNCTIONAL_FAILED scan_failed=$SCAN_FAILED direct_unresolved=$DIRECT_UNRESOLVED direct_failed=$DIRECT_FAILED eligible=$ELIGIBLE groups=$GROUP_ELIGIBLE bot_control_restricted=$BOT_CONTROL_RESTRICTED bot_control_runtime_only=$BOT_CONTROL_RUNTIME_ONLY unencrypted_legacy_dms=$UNENCRYPTED_DMS power_changed=$CHANGED power_unchanged=$UNCHANGED power_failed=$POWER_FAILED direct_users=$DIRECT_USERS direct_changed=$DIRECT_CHANGED direct_mappings=$DIRECT_MAPPINGS direct_stale_removed=$DIRECT_STALE_REMOVED"

if (( FUNCTIONAL_FAILED || SCAN_FAILED || DIRECT_FAILED || POWER_FAILED )); then
    echo "WhatsApp RTC migration incomplete; retry after resolving the reported failures" >&2
    exit 4
fi
(( DIRECT_ONLY )) && exit 0

case "${MATRIXRTC_FAIL_ON_UNENCRYPTED_DMS:-0}" in
    1|true|TRUE|yes|YES) STRICT_UNENCRYPTED=1 ;;
    *) STRICT_UNENCRYPTED=0 ;;
esac
if [[ "$STRICT_UNENCRYPTED" -eq 1 && "$UNENCRYPTED_DMS" -gt 0 ]]; then
    echo "ERROR: found $UNENCRYPTED_DMS legacy unencrypted WhatsApp 1:1 portal(s). MatrixRTC intentionally requires E2EE and Matrix cannot safely retrofit encryption into existing rooms. New portals are configured to be encrypted automatically; recreate/migrate those legacy portals separately before enabling calls for them." >&2
    exit 3
fi
