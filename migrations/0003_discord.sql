-- Discord integration persistence.
--
-- `discord_messages` tracks every outbound Discord message so retries and
-- Kafka redeliveries are idempotent (dedupe_key) and prior messages can be
-- edited when a run completes. `discord_reactions` tracks reaction state per
-- (message, emoji, actor), including reactions the bot adds or removes.

CREATE TABLE IF NOT EXISTS discord_messages (
    id             UUID PRIMARY KEY,
    dedupe_key     TEXT NOT NULL UNIQUE,
    kind           TEXT NOT NULL,
    channel_id     TEXT NOT NULL,
    -- Set once Discord accepts the message.
    message_id     TEXT,
    -- Discord interaction that triggered the message, if any.
    interaction_id TEXT,
    -- Optional run correlation.
    run_id         UUID,
    -- Rendered payload/summary kept for retries and edits.
    payload        JSONB,
    status         TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'SENT', 'FAILED', 'SKIPPED')),
    attempts       INTEGER NOT NULL DEFAULT 0,
    last_error     TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at        TIMESTAMPTZ,
    edited_at      TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS discord_messages_status_idx
    ON discord_messages (status, created_at);
CREATE INDEX IF NOT EXISTS discord_messages_run_idx
    ON discord_messages (run_id)
    WHERE run_id IS NOT NULL;

-- Latest reaction state for a (message, emoji, actor) tuple. Upserts update
-- `state` and `updated_at` in place so ADDED -> REMOVED does not create a
-- second row.
CREATE TABLE IF NOT EXISTS discord_reactions (
    id                 UUID PRIMARY KEY,
    discord_message_id TEXT NOT NULL,
    channel_id         TEXT NOT NULL,
    emoji              TEXT NOT NULL,
    actor_id           TEXT NOT NULL,
    state              TEXT NOT NULL
        CHECK (state IN ('ADDED', 'REMOVED')),
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT discord_reactions_identity
        UNIQUE (discord_message_id, emoji, actor_id)
);

CREATE INDEX IF NOT EXISTS discord_reactions_message_idx
    ON discord_reactions (discord_message_id);
