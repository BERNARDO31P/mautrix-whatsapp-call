-- v10 (compatible with v3+): Move history sync conversations to LIDs

-- Existing LID conversations are canonical. Stage pairs within the same
-- bridge and login, never across accounts.
CREATE TEMPORARY TABLE whatsapp_history_alias_pairs AS
SELECT pn.bridge_id, pn.user_login_id, pn.chat_jid AS pn_jid, lid.chat_jid AS lid_jid
FROM whatsapp_history_sync_conversation AS pn
JOIN whatsmeow_lid_map AS mapping ON pn.chat_jid = mapping.pn || '@s.whatsapp.net'
JOIN whatsapp_history_sync_conversation AS lid
    ON lid.bridge_id = pn.bridge_id AND lid.user_login_id = pn.user_login_id
    AND lid.chat_jid = mapping.lid || '@lid';

-- Do not choose between contradictory serialized messages sharing one
-- logical key. The transaction stops before deleting anything and reports
-- only the count, not either message.
CREATE TEMPORARY TABLE whatsapp_history_alias_guard (
    conflict_count INTEGER NOT NULL CHECK (conflict_count = 0)
);
INSERT INTO whatsapp_history_alias_guard (conflict_count)
SELECT COUNT(*)
FROM whatsapp_history_alias_pairs AS pair
JOIN whatsapp_history_sync_message AS pn ON pn.bridge_id = pair.bridge_id
    AND pn.user_login_id = pair.user_login_id AND pn.chat_jid = pair.pn_jid
JOIN whatsapp_history_sync_message AS lid ON lid.bridge_id = pair.bridge_id
    AND lid.user_login_id = pair.user_login_id AND lid.chat_jid = pair.lid_jid
    AND lid.sender_jid = pn.sender_jid AND lid.message_id = pn.message_id
WHERE pn.data <> lid.data OR pn.timestamp <> lid.timestamp;
DROP TABLE whatsapp_history_alias_guard;

-- Copy disjoint history before removing the obsolete parent. Duplicates
-- have already been checked for identical timestamp and payload.
INSERT INTO whatsapp_history_sync_message (
    bridge_id, user_login_id, chat_jid, sender_jid, message_id, timestamp, data, inserted_time
)
SELECT pn.bridge_id, pn.user_login_id, pair.lid_jid, pn.sender_jid,
    pn.message_id, pn.timestamp, pn.data, pn.inserted_time
FROM whatsapp_history_alias_pairs AS pair
JOIN whatsapp_history_sync_message AS pn ON pn.bridge_id = pair.bridge_id
    AND pn.user_login_id = pair.user_login_id AND pn.chat_jid = pair.pn_jid
WHERE NOT EXISTS (
    SELECT 1 FROM whatsapp_history_sync_message AS lid
    WHERE lid.bridge_id = pair.bridge_id AND lid.user_login_id = pair.user_login_id
        AND lid.chat_jid = pair.lid_jid AND lid.sender_jid = pn.sender_jid AND lid.message_id = pn.message_id
);

-- Prefer existing LID settings, filling absent values from the phone alias.
-- Monotonic timestamps retain the newest known value.
UPDATE whatsapp_history_sync_conversation AS lid
SET (last_message_timestamp, archived, pinned, mute_end_time, end_of_history_transfer_type,
     ephemeral_expiration, ephemeral_setting_timestamp, marked_as_unread, unread_count, synced_login_ts) = (
    SELECT CASE WHEN lid.last_message_timestamp IS NULL OR pn.last_message_timestamp > lid.last_message_timestamp
            THEN pn.last_message_timestamp ELSE lid.last_message_timestamp END,
        COALESCE(lid.archived, pn.archived), COALESCE(lid.pinned, pn.pinned),
        COALESCE(lid.mute_end_time, pn.mute_end_time),
        COALESCE(lid.end_of_history_transfer_type, pn.end_of_history_transfer_type),
        CASE WHEN lid.ephemeral_setting_timestamp IS NULL OR pn.ephemeral_setting_timestamp > lid.ephemeral_setting_timestamp
            THEN COALESCE(pn.ephemeral_expiration, lid.ephemeral_expiration)
            ELSE COALESCE(lid.ephemeral_expiration, pn.ephemeral_expiration) END,
        CASE WHEN lid.ephemeral_setting_timestamp IS NULL OR pn.ephemeral_setting_timestamp > lid.ephemeral_setting_timestamp
            THEN pn.ephemeral_setting_timestamp ELSE lid.ephemeral_setting_timestamp END,
        COALESCE(lid.marked_as_unread, pn.marked_as_unread), COALESCE(lid.unread_count, pn.unread_count),
        CASE WHEN lid.synced_login_ts IS NULL OR pn.synced_login_ts > lid.synced_login_ts
            THEN pn.synced_login_ts ELSE lid.synced_login_ts END
    FROM whatsapp_history_alias_pairs AS pair
    JOIN whatsapp_history_sync_conversation AS pn ON pn.bridge_id = pair.bridge_id
        AND pn.user_login_id = pair.user_login_id AND pn.chat_jid = pair.pn_jid
    WHERE lid.bridge_id = pair.bridge_id AND lid.user_login_id = pair.user_login_id AND lid.chat_jid = pair.lid_jid
)
WHERE EXISTS (
    SELECT 1 FROM whatsapp_history_alias_pairs AS pair
    WHERE lid.bridge_id = pair.bridge_id AND lid.user_login_id = pair.user_login_id AND lid.chat_jid = pair.lid_jid
);

DELETE FROM whatsapp_history_sync_conversation
WHERE EXISTS (
    SELECT 1 FROM whatsapp_history_alias_pairs AS pair
    WHERE whatsapp_history_sync_conversation.bridge_id = pair.bridge_id
        AND whatsapp_history_sync_conversation.user_login_id = pair.user_login_id
        AND whatsapp_history_sync_conversation.chat_jid = pair.pn_jid
);
DROP TABLE whatsapp_history_alias_pairs;

-- Rename unmatched phone conversations without replacing them. The history
-- foreign key follows the updated parent key. This migration does not delete
-- portals, whose other references are outside the history ownership contract.
UPDATE whatsapp_history_sync_conversation
SET chat_jid=(SELECT lid || '@lid' FROM whatsmeow_lid_map WHERE pn=replace(chat_jid, '@s.whatsapp.net', ''))
WHERE chat_jid LIKE '%@s.whatsapp.net'
  AND EXISTS (SELECT 1 FROM whatsmeow_lid_map WHERE pn=replace(chat_jid, '@s.whatsapp.net', ''));
