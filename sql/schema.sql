CREATE TABLE IF NOT EXISTS member_events (
    event_id      UUID PRIMARY KEY,
    member_id     INTEGER NOT NULL,
    email_hash    CHAR(64) NOT NULL,
    email_domain  TEXT NOT NULL,
    name_masked   TEXT NOT NULL,
    city          TEXT,
    country       CHAR(2),
    event_type    TEXT NOT NULL,
    event_time    TIMESTAMPTZ NOT NULL,
    ingested_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_member_events_member_time
    ON member_events (member_id, event_time);