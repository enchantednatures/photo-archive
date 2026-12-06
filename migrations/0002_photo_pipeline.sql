-- Photo pipeline control-plane schema.
--
-- PostgreSQL owns operational state and the human approval lifecycle.
-- The analytical image_metadata table lives in Apache Iceberg and is written
-- by the Iceberg Kafka Connect sink from the `image-analyzed` topic; nothing
-- here duplicates that data.

DO $$
BEGIN
    CREATE TYPE file_status AS ENUM (
        'QUEUED',
        'ANALYZED',
        'FAILED',
        'RECOMMENDED_DELETE',
        'DELETED'
    );
EXCEPTION
    WHEN duplicate_object THEN NULL;
END
$$;

-- One row per (bucket, key, etag) observation. A re-uploaded file gets a new
-- etag and therefore a new file_id; the previous version stays for dedup.
CREATE TABLE IF NOT EXISTS discovered_files (
    file_id       UUID PRIMARY KEY,
    -- Stable across re-uploads of the same key. `ObjectRemoved` notifications
    -- carry no ETag, so deletions are addressed through this column.
    object_id     UUID NOT NULL,
    s3_bucket     TEXT NOT NULL,
    s3_key        TEXT NOT NULL,
    etag          TEXT NOT NULL,
    size_bytes    BIGINT NOT NULL,
    last_modified TIMESTAMPTZ,
    status        file_status NOT NULL DEFAULT 'QUEUED',
    attempts      INTEGER NOT NULL DEFAULT 0,
    error_message TEXT,
    discovered_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    analyzed_at   TIMESTAMPTZ,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT discovered_files_identity UNIQUE (s3_bucket, s3_key, etag)
);

CREATE INDEX IF NOT EXISTS discovered_files_status_idx
    ON discovered_files (status);
CREATE INDEX IF NOT EXISTS discovered_files_location_idx
    ON discovered_files (s3_bucket, s3_key);
CREATE INDEX IF NOT EXISTS discovered_files_object_idx
    ON discovered_files (object_id);

-- One row per dedup pass, so recommendation rows stay attributable to the
-- snapshot that produced them (the Iceberg view is recomputed on every query;
-- this is the immutable record).
CREATE TABLE IF NOT EXISTS dedup_runs (
    dedup_run_id UUID PRIMARY KEY,
    source       TEXT NOT NULL DEFAULT 'api',
    started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at  TIMESTAMPTZ,
    candidates   INTEGER,
    clusters     INTEGER,
    notes        TEXT
);

CREATE TABLE IF NOT EXISTS cleanup_recommendations (
    recommendation_id UUID PRIMARY KEY,
    dedup_run_id      UUID NOT NULL REFERENCES dedup_runs(dedup_run_id) ON DELETE CASCADE,
    cluster_id        UUID NOT NULL,
    keep_file_id      UUID NOT NULL REFERENCES discovered_files(file_id),
    delete_file_id    UUID NOT NULL REFERENCES discovered_files(file_id),
    match_type        TEXT NOT NULL,
    hamming_distance  SMALLINT NOT NULL DEFAULT 0,
    keep_reason       TEXT NOT NULL,
    bytes_reclaimable BIGINT NOT NULL,
    status            TEXT NOT NULL DEFAULT 'PENDING_APPROVAL',
    approved_by       TEXT,
    decided_at        TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT cleanup_recommendations_distinct CHECK (keep_file_id <> delete_file_id),
    -- A file is deleted at most once per run, even when both the exact and the
    -- perceptual tier nominate it.
    CONSTRAINT cleanup_recommendations_pair UNIQUE (dedup_run_id, delete_file_id)
);

CREATE INDEX IF NOT EXISTS cleanup_recommendations_status_idx
    ON cleanup_recommendations (status, created_at DESC);
CREATE INDEX IF NOT EXISTS cleanup_recommendations_run_idx
    ON cleanup_recommendations (dedup_run_id);

-- Human overrides. Deliberately in Postgres, not Iceberg: it is the mutable
-- side of the workflow and must be transactional with approvals.
CREATE TABLE IF NOT EXISTS cleanup_whitelist (
    file_id    UUID PRIMARY KEY REFERENCES discovered_files(file_id) ON DELETE CASCADE,
    reason     TEXT NOT NULL,
    created_by TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
