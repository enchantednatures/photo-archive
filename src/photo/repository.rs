//! PostgreSQL access for the discovery state machine.
//!
//! Status transitions are expressed as literal SQL rather than bound enum
//! parameters: sqlx sends `TEXT`, and Postgres will not implicitly cast a text
//! parameter to the `file_status` enum.

use chrono::{DateTime, Utc};
use sqlx::PgPool;
use uuid::Uuid;

/// The states a discovered file moves through.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileStatus {
    Queued,
    Analyzed,
    Failed,
    RecommendedDelete,
    Deleted,
}

impl FileStatus {
    /// Wire representation, matching the `file_status` Postgres enum.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "QUEUED",
            Self::Analyzed => "ANALYZED",
            Self::Failed => "FAILED",
            Self::RecommendedDelete => "RECOMMENDED_DELETE",
            Self::Deleted => "DELETED",
        }
    }
}

/// A row of `discovered_files` as returned by the discovery upsert.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct DiscoveredFile {
    pub file_id: Uuid,
    pub object_id: Uuid,
    pub s3_bucket: String,
    pub s3_key: String,
    pub etag: String,
    pub size_bytes: i64,
    pub last_modified: Option<DateTime<Utc>>,
    /// `status::text`, so decoding never depends on custom type registration.
    pub status: String,
    pub discovered_at: DateTime<Utc>,
}

/// One object observed in the bucket, ready to be recorded.
#[derive(Debug, Clone)]
pub struct Discovery<'a> {
    pub file_id: Uuid,
    pub object_id: Uuid,
    pub s3_bucket: &'a str,
    pub s3_key: &'a str,
    pub etag: &'a str,
    pub size_bytes: i64,
    pub last_modified: Option<DateTime<Utc>>,
}

/// Records an observation and returns the row **only when it is new**.
///
/// `ON CONFLICT DO NOTHING ... RETURNING` is what makes re-listing a prefix
/// idempotent: already-known object versions return no row, so the caller only
/// publishes work for genuinely new files. A changed ETag is a new row (and a
/// new `file_id`) by design.
pub async fn record_discovered(
    pool: &PgPool,
    item: &Discovery<'_>,
) -> Result<Option<DiscoveredFile>, sqlx::Error> {
    sqlx::query_as::<_, DiscoveredFile>(
        "INSERT INTO discovered_files \
             (file_id, object_id, s3_bucket, s3_key, etag, size_bytes, last_modified) \
         VALUES ($1, $2, $3, $4, $5, $6, $7) \
         ON CONFLICT (s3_bucket, s3_key, etag) DO NOTHING \
         RETURNING file_id, object_id, s3_bucket, s3_key, etag, size_bytes, \
                   last_modified, status::text AS status, discovered_at",
    )
    .bind(item.file_id)
    .bind(item.object_id)
    .bind(item.s3_bucket)
    .bind(item.s3_key)
    .bind(item.etag)
    .bind(item.size_bytes)
    .bind(item.last_modified)
    .fetch_optional(pool)
    .await
}

/// Marks a file as analysed. Terminal states are preserved.
pub async fn mark_analyzed(pool: &PgPool, file_id: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE discovered_files \
         SET status = 'ANALYZED', analyzed_at = now(), updated_at = now(), \
             attempts = attempts + 1, error_message = NULL \
         WHERE file_id = $1 AND status IN ('QUEUED', 'FAILED')",
    )
    .bind(file_id)
    .execute(pool)
    .await
    .map(|_| ())
}

/// Marks a file as failed with a non-retryable reason.
pub async fn mark_failed(
    pool: &PgPool,
    file_id: Uuid,
    error_message: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE discovered_files \
         SET status = 'FAILED', error_message = $2, updated_at = now(), \
             attempts = attempts + 1 \
         WHERE file_id = $1 AND status <> 'DELETED'",
    )
    .bind(file_id)
    .bind(error_message)
    .execute(pool)
    .await
    .map(|_| ())
}

/// Marks every version of an object as deleted.
///
/// Driven by `ObjectRemoved`, which carries no ETag, so the update is keyed on
/// `object_id` rather than `file_id`.
pub async fn mark_deleted(pool: &PgPool, object_id: Uuid) -> Result<u64, sqlx::Error> {
    let result = sqlx::query(
        "UPDATE discovered_files \
         SET status = 'DELETED', updated_at = now() \
         WHERE object_id = $1 AND status <> 'DELETED'",
    )
    .bind(object_id)
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
}

/// Current status of a known object version, as enum text.
pub async fn status_of(pool: &PgPool, file_id: Uuid) -> Result<Option<String>, sqlx::Error> {
    sqlx::query_scalar::<_, String>("SELECT status::text FROM discovered_files WHERE file_id = $1")
        .bind(file_id)
        .fetch_optional(pool)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_matches_postgres_enum_labels() {
        assert_eq!(FileStatus::Queued.as_str(), "QUEUED");
        assert_eq!(FileStatus::Analyzed.as_str(), "ANALYZED");
        assert_eq!(FileStatus::Failed.as_str(), "FAILED");
        assert_eq!(FileStatus::RecommendedDelete.as_str(), "RECOMMENDED_DELETE");
        assert_eq!(FileStatus::Deleted.as_str(), "DELETED");
    }
}
