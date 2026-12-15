-- v3: Change primary key of media backfill request table

-- Every legacy retry must resolve in its original bridge and portal. Abort
-- the transaction before modifying the legacy table if an event is missing
-- or several retries would collapse to one new key. The guard contains only
-- a count, so constraint errors do not expose media keys or payloads.
CREATE TEMPORARY TABLE whatsapp_media_retry_upgrade_guard (
    invalid_count INTEGER NOT NULL CHECK (invalid_count = 0)
);

WITH resolved AS (
    SELECT old.bridge_id, old.user_login_id, msg.id AS message_id
    FROM whatsapp_media_backfill_request AS old
    LEFT JOIN message AS msg ON msg.bridge_id = old.bridge_id
        AND msg.room_id = old.portal_id AND msg.room_receiver = old.portal_receiver
        AND msg.mxid = old.event_id
)
INSERT INTO whatsapp_media_retry_upgrade_guard (invalid_count)
SELECT (SELECT COUNT(*) FROM resolved WHERE message_id IS NULL)
     + (SELECT COUNT(*) FROM (
         SELECT bridge_id, user_login_id, message_id
         FROM resolved WHERE message_id IS NOT NULL
         GROUP BY bridge_id, user_login_id, message_id HAVING COUNT(*) > 1
       ) AS collisions);

DROP TABLE whatsapp_media_retry_upgrade_guard;

-- only: postgres for next 2 lines
ALTER TABLE whatsapp_media_backfill_request DROP CONSTRAINT whatsapp_media_backfill_request_user_login_fkey;
ALTER TABLE whatsapp_media_backfill_request DROP CONSTRAINT whatsapp_media_backfill_request_portal_fkey;

CREATE TABLE whatsapp_media_backfill_request_new (
    bridge_id       TEXT    NOT NULL,
    user_login_id   TEXT    NOT NULL,
    message_id      TEXT    NOT NULL,
    _part_id        TEXT    NOT NULL DEFAULT '',

    portal_id       TEXT    NOT NULL,
    portal_receiver TEXT    NOT NULL,

    media_key       bytea,
    status          INTEGER NOT NULL,
    error           TEXT    NOT NULL,

    PRIMARY KEY (bridge_id, user_login_id, message_id),
    CONSTRAINT whatsapp_media_backfill_request_user_login_fkey FOREIGN KEY (bridge_id, user_login_id)
        REFERENCES user_login (bridge_id, id) ON UPDATE CASCADE ON DELETE CASCADE,
    CONSTRAINT whatsapp_media_backfill_request_portal_fkey FOREIGN KEY (bridge_id, portal_id, portal_receiver)
        REFERENCES portal (bridge_id, id, receiver) ON UPDATE CASCADE ON DELETE CASCADE,
    CONSTRAINT whatsapp_media_backfill_request_message_fkey FOREIGN KEY (bridge_id, portal_receiver, message_id, _part_id)
        REFERENCES message (bridge_id, room_receiver, id, part_id) ON UPDATE CASCADE ON DELETE CASCADE
);

INSERT INTO whatsapp_media_backfill_request_new (
    bridge_id, user_login_id, message_id, _part_id, portal_id, portal_receiver, media_key, status, error
)
SELECT old.bridge_id, old.user_login_id, msg.id, msg.part_id, old.portal_id, old.portal_receiver,
    old.media_key, old.status, old.error
FROM whatsapp_media_backfill_request AS old
JOIN message AS msg ON msg.bridge_id = old.bridge_id
    AND msg.room_id = old.portal_id AND msg.room_receiver = old.portal_receiver
    AND msg.mxid = old.event_id;

DROP TABLE whatsapp_media_backfill_request;
ALTER TABLE whatsapp_media_backfill_request_new RENAME TO whatsapp_media_backfill_request;

CREATE INDEX whatsapp_media_backfill_request_portal_idx ON whatsapp_media_backfill_request (bridge_id, portal_id, portal_receiver);
CREATE INDEX whatsapp_media_backfill_request_message_idx ON whatsapp_media_backfill_request (bridge_id, portal_receiver, message_id, _part_id);
-- only: postgres
ALTER TABLE whatsapp_media_backfill_request RENAME CONSTRAINT whatsapp_media_backfill_request_new_pkey TO whatsapp_media_backfill_request_pkey;
