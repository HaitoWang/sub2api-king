-- One row per account actually paused by this group's degrade check. No cascading
-- account/membership FK: removing or restoring an account must not erase this history.
CREATE TABLE IF NOT EXISTS group_degrade_interceptions (
    group_id        BIGINT      NOT NULL CHECK (group_id > 0),
    account_id      BIGINT      NOT NULL CHECK (account_id > 0),
    first_paused_at TIMESTAMPTZ NOT NULL,
    last_paused_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (group_id, account_id),
    CHECK (first_paused_at <= last_paused_at)
);

-- v1/v2 retained only the latest verdict. Include soft-deleted accounts, but never
-- infer a pause from schedulable=false or from a degraded-only marker. The old writer
-- carried paused_at forward on later group checks, so require this check's own time.
DO $backfill$
DECLARE
    entry RECORD;
    gid BIGINT;
    at_time TIMESTAMPTZ;
BEGIN
    FOR entry IN
        SELECT a.id, m.marker->>'group_id' AS group_text, m.marker->>'paused_at' AS paused_text
        FROM accounts a
        CROSS JOIN LATERAL (VALUES (a.extra->'fast_degrade_check')) AS m(marker)
        WHERE m.marker @> '{"degraded":true,"auto_paused":true,"status":"degraded"}'::jsonb
          AND m.marker->>'method' IN ('oauth_minimal', 'oauth_minimal_ws')
          AND m.marker->>'paused_at' = m.marker->>'checked_at'
          AND m.marker->>'paused_at' ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?Z$'
          AND m.marker->>'group_id' ~ '^[1-9][0-9]{0,18}$'
    LOOP
        -- extra is user-editable JSON. A malformed date/ID must not block startup.
        BEGIN
            gid := entry.group_text::bigint;
            at_time := entry.paused_text::timestamptz;
        EXCEPTION WHEN invalid_text_representation OR numeric_value_out_of_range
                    OR invalid_datetime_format OR datetime_field_overflow THEN
            CONTINUE;
        END;
        INSERT INTO group_degrade_interceptions (group_id, account_id, first_paused_at, last_paused_at)
        VALUES (gid, entry.id, at_time, at_time)
        ON CONFLICT (group_id, account_id) DO NOTHING;
    END LOOP;
END
$backfill$;
