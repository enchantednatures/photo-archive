//! The analysis worker: one download, one decode, one row.
//!
//! A 30-80 MB RAW is network- and memory-bound, so the file is fetched once and
//! every stage (EXIF, hashing, sharpness) runs over the same buffer. Fanning
//! the stages out into separate topics would multiply egress and force stream
//! joins for no throughput gain.

use std::time::Instant;

use axum::{Json, extract::State};
use chrono::Utc;
use metrics::{counter, histogram};
use serde::Serialize;
use tracing::{Instrument, instrument};
use utoipa::ToSchema;

use crate::{
    error::AppError,
    photo::{
        self, Failure, ImageAnalysisRecord, IngestTask, ObjectFacts, img_core, publish_analysis,
        publish_dead_letter, repository,
    },
    state::AppState,
};

/// What happened to one task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AnalyzeOutcome {
    Analyzed,
    /// Already analysed for this exact object version; nothing to do.
    AlreadyAnalyzed,
    /// Non-retryable decode failure; published to the dead-letter topic.
    DeadLettered,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct AnalyzeResponse {
    pub file_id: uuid::Uuid,
    pub outcome: AnalyzeOutcome,
    /// Present only for `DEAD_LETTERED`.
    pub reason: Option<String>,
}

/// Re-analyses one object version on demand.
#[utoipa::path(
    post,
    path = "/api/v1/analyze",
    tag = "Ingest",
    request_body = IngestTask,
    responses(
        (status = 200, description = "Task handled", body = AnalyzeResponse),
        (status = 500, description = "Storage, database, or Kafka failure")
    )
)]
#[instrument(
    name = "handler.analyze",
    skip(state, task),
    fields(file_id = %task.file_id, s3_key = %task.s3_key, outcome = tracing::field::Empty)
)]
pub async fn analyze(
    State(state): State<AppState>,
    Json(task): Json<IngestTask>,
) -> Result<Json<AnalyzeResponse>, AppError> {
    let outcome = analyze_task(&state, task).await?;
    tracing::Span::current().record("outcome", format!("{:?}", outcome.outcome));
    Ok(Json(outcome))
}

/// Handles a task from the queue or from a bucket notification.
///
/// Idempotent: the `file_id` is derived from `(bucket, key, etag)`, so a
/// redelivered event resolves to the same row and is skipped once analysed.
pub async fn analyze_task(state: &AppState, task: IngestTask) -> Result<AnalyzeResponse, AppError> {
    let pool = state
        .postgres
        .as_deref()
        .ok_or_else(|| AppError::Config("postgres not configured".to_string()))?;

    if let Some(status) = repository::status_of(pool, task.file_id)
        .instrument(tracing::info_span!(
            "db.status_of",
            otel.kind = "client",
            db.system.name = "postgresql",
            db.operation.name = "SELECT",
            db.collection.name = "discovered_files"
        ))
        .await
        .map_err(|e| database_error("status lookup", e))?
        && status == "ANALYZED"
    {
        counter!("image_analyze_skipped_total").increment(1);
        return Ok(AnalyzeResponse {
            file_id: task.file_id,
            outcome: AnalyzeOutcome::AlreadyAnalyzed,
            reason: None,
        });
    }

    let is_raw = ObjectFacts {
        file_id: task.file_id,
        object_id: task.object_id,
        s3_bucket: &task.s3_bucket,
        s3_key: &task.s3_key,
        etag: &task.etag,
        size_bytes: task.size_bytes,
        s3_last_modified: task.s3_last_modified,
    }
    .is_raw();

    let read_span = tracing::info_span!(
        "s3.get_object",
        otel.kind = "client",
        s3.key = %task.s3_key,
        s3.object.size = task.size_bytes
    );
    let bytes = state
        .storage
        .read(&task.s3_key)
        .instrument(read_span)
        .await
        .map_err(|e| AppError::Internal(format!("S3 read failed for {}: {e}", task.s3_key)))?
        .to_bytes();

    let started = Instant::now();
    let key = task.s3_key.clone();
    let analysis = tokio::task::spawn_blocking(move || img_core::analyze(&bytes, &key, is_raw))
        .await
        .map_err(|e| AppError::Internal(format!("analysis task panicked: {e}")))?;
    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;

    let analysis = match analysis {
        Ok(analysis) => analysis,
        Err(err) => {
            let reason = err.to_string();
            let failure = Failure {
                file_id: task.file_id,
                object_id: task.object_id,
                s3_bucket: &task.s3_bucket,
                s3_key: &task.s3_key,
                etag: &task.etag,
                reason: &reason,
            };

            tracing::warn!(
                file_id = %task.file_id,
                s3_key = %task.s3_key,
                reason = %reason,
                "Dead-lettering undecodable image"
            );

            if let Some(publisher) = state.kafka_publisher.as_ref() {
                publish_dead_letter(publisher, &failure)
                    .await
                    .map_err(|e| AppError::Internal(format!("dead-letter publish failed: {e}")))?;
            }

            repository::mark_failed(pool, task.file_id, &reason)
                .await
                .map_err(|e| database_error("mark failed", e))?;

            counter!("image_failed_total", "reason" => classify_reason(&reason)).increment(1);
            return Ok(AnalyzeResponse {
                file_id: task.file_id,
                outcome: AnalyzeOutcome::DeadLettered,
                reason: Some(reason),
            });
        }
    };

    let preview_used = analysis.properties.preview_used;
    let sharpness = analysis.properties.sharpness_score;
    let width = analysis.properties.width;
    let height = analysis.properties.height;
    let analyzed_at = Utc::now();

    let facts = ObjectFacts {
        file_id: task.file_id,
        object_id: task.object_id,
        s3_bucket: &task.s3_bucket,
        s3_key: &task.s3_key,
        etag: &task.etag,
        size_bytes: task.size_bytes,
        s3_last_modified: task.s3_last_modified,
    };
    let record = ImageAnalysisRecord::analyzed(&facts, analysis, analyzed_at);

    let publisher = state
        .kafka_publisher
        .as_ref()
        .ok_or_else(|| AppError::Config("kafka publisher not configured".to_string()))?;
    publish_analysis(publisher, &record)
        .await
        .map_err(|e| AppError::Internal(format!("analysis publish failed: {e}")))?;

    // Only after Kafka acknowledged: the state machine must never claim
    // ANALYZED for a row that never reached the stream.
    repository::mark_analyzed(pool, task.file_id)
        .await
        .map_err(|e| database_error("mark analyzed", e))?;

    histogram!("image_analyze_ms").record(elapsed_ms);
    histogram!("image_sharpness").record(f64::from(sharpness));
    counter!("image_analyzed_total", "preview" => if preview_used { "true" } else { "false" })
        .increment(1);

    tracing::info!(
        file_id = %task.file_id,
        width = width,
        height = height,
        sharpness = sharpness,
        preview_used = preview_used,
        elapsed_ms = elapsed_ms,
        "Image analysed"
    );

    Ok(AnalyzeResponse {
        file_id: task.file_id,
        outcome: AnalyzeOutcome::Analyzed,
        reason: None,
    })
}

/// Builds the task for a freshly observed object.
pub fn task_for(
    bucket: &str,
    key: &str,
    etag: &str,
    size_bytes: i64,
    s3_last_modified: Option<chrono::DateTime<Utc>>,
) -> IngestTask {
    // Normalise before hashing: RGW quotes ETags in listings but not always in
    // notifications, and the id must not depend on which path observed it.
    let etag = photo::normalize_etag(etag);
    IngestTask {
        file_id: photo::file_id(bucket, key, etag),
        object_id: photo::object_id(bucket, key),
        s3_bucket: bucket.to_string(),
        s3_key: key.to_string(),
        etag: etag.to_string(),
        size_bytes,
        s3_last_modified,
        discovered_at: Utc::now(),
    }
}

/// Low-cardinality error bucket for metrics.
fn classify_reason(reason: &str) -> &'static str {
    let lower = reason.to_ascii_lowercase();
    if lower.contains("decode") {
        "decode"
    } else if lower.contains("degenerate") {
        "degenerate"
    } else if lower.contains("raw") {
        "raw"
    } else {
        "other"
    }
}

fn database_error(operation: &str, err: sqlx::Error) -> AppError {
    tracing::error!(error = %err, operation = %operation, "PostgreSQL operation failed");
    AppError::Database(format!("{}: {}", operation, err))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::photo::file_id;

    #[test]
    fn task_for_uses_deterministic_identity() {
        let a = task_for("bucket", "2024/a.arw", "\"abc\"", 10, None);
        let b = task_for("bucket", "2024/a.arw", "abc", 10, None);
        assert_eq!(
            a.file_id, b.file_id,
            "etag quoting must not change identity"
        );
        assert_eq!(a.object_id, b.object_id);
        assert_ne!(a.file_id, a.object_id);
        assert_eq!(
            a.file_id,
            file_id("bucket", "2024/a.arw", "abc"),
            "identity must match the ingest path"
        );
    }

    #[test]
    fn task_for_keeps_raw_flag_derivable() {
        let task = task_for("bucket", "2024/a.NEF", "abc", 10, None);
        let facts = ObjectFacts {
            file_id: task.file_id,
            object_id: task.object_id,
            s3_bucket: &task.s3_bucket,
            s3_key: &task.s3_key,
            etag: &task.etag,
            size_bytes: task.size_bytes,
            s3_last_modified: None,
        };
        assert!(facts.is_raw());
        assert_eq!(facts.extension(), "nef");
    }

    #[test]
    fn reason_buckets_are_low_cardinality() {
        assert_eq!(classify_reason("decode failed: bad jpeg"), "decode");
        assert_eq!(
            classify_reason("degenerate image: zero dimensions"),
            "degenerate"
        );
        assert_eq!(classify_reason("RAW has no full image"), "raw");
        assert_eq!(classify_reason("something else"), "other");
    }
}
