//! Backfill ingest: list a prefix over OpenDAL, record every new object
//! version, and publish one work item per new file.
//!
//! Continued ingestion is driven by Ceph RGW bucket notifications rather than
//! this endpoint; both paths converge on the same `image-ingest` contract.

use axum::{Json, extract::State};
use chrono::{DateTime, Utc};
use futures::TryStreamExt;
use metrics::counter;
use serde::{Deserialize, Serialize};
use std::future::IntoFuture;
use tracing::{Instrument, instrument};
use utoipa::ToSchema;

use crate::{
    error::AppError,
    handlers::kafka::CloudEvent,
    photo::{Discovery, file_id, model::IngestTask, normalize_etag, repository},
    state::AppState,
};

/// Upper bound for a single listing request. The endpoint is rate limited, and
/// a multi-million-object prefix should be paged at the call site.
const MAX_LISTED_OBJECTS: usize = 50_000;

#[derive(Debug, Deserialize, ToSchema)]
pub struct IngestRequest {
    /// Key prefix to scan. Empty lists the whole bucket.
    #[serde(default)]
    pub prefix: String,
    /// Safety valve for large prefixes.
    #[serde(default = "default_max_objects")]
    pub max_objects: usize,
}

fn default_max_objects() -> usize {
    10_000
}

#[derive(Debug, Serialize, ToSchema)]
pub struct IngestResponse {
    pub prefix: String,
    /// Object versions returned by the listing.
    pub listed: usize,
    /// Object versions that were new and are now `QUEUED`.
    pub queued: usize,
    /// Object versions already known (idempotent re-listing).
    pub already_known: usize,
    /// Work items successfully published to `image-ingest`.
    pub published: usize,
    /// Work items that failed to publish; they stay `QUEUED` for the reconcile
    /// sweep.
    pub failed_to_publish: usize,
}

fn database_error(operation: &str, err: sqlx::Error) -> AppError {
    tracing::error!(error = %err, operation = %operation, "PostgreSQL operation failed");
    AppError::Database(format!("{}: {}", operation, err))
}

/// Record every new object version under `prefix` and queue it for analysis.
#[utoipa::path(
    post,
    path = "/api/v1/ingest",
    tag = "Ingest",
    request_body = IngestRequest,
    responses(
        (status = 200, description = "Listing recorded", body = IngestResponse),
        (status = 500, description = "Storage, database, or Kafka failure")
    )
)]
#[instrument(
    name = "handler.ingest",
    skip(state, payload),
    fields(prefix = %payload.prefix, listed = tracing::field::Empty,
           queued = tracing::field::Empty, published = tracing::field::Empty)
)]
pub async fn ingest(
    State(state): State<AppState>,
    Json(payload): Json<IngestRequest>,
) -> Result<Json<IngestResponse>, AppError> {
    let pool = state
        .postgres
        .as_deref()
        .ok_or_else(|| AppError::Config("postgres not configured".to_string()))?;

    let bucket_name = state.s3_bucket.clone();
    if bucket_name.is_empty() {
        return Err(AppError::Config(
            "s3.bucket is empty; cannot derive object identity".to_string(),
        ));
    }

    let limit = payload.max_objects.min(MAX_LISTED_OBJECTS);

    let list_span = tracing::info_span!(
        "s3.list_objects",
        otel.kind = "client",
        s3.prefix = %payload.prefix,
        s3.max_objects = limit
    );
    let mut lister = state
        .storage
        .lister_with(&payload.prefix)
        .recursive(true)
        // `lister_with` returns an `IntoFuture` builder, not a `Future`, so it
        // has to be converted before it can be instrumented.
        .into_future()
        .instrument(list_span)
        .await
        .map_err(|e| AppError::Internal(format!("S3 listing failed: {e}")))?;

    let mut listed = 0usize;
    let mut queued = 0usize;
    let mut already_known = 0usize;
    let mut published = 0usize;
    let mut failed_to_publish = 0usize;

    while let Some(entry) = lister
        .try_next()
        .await
        .map_err(|e| AppError::Internal(format!("S3 listing failed: {e}")))?
    {
        if listed >= limit {
            break;
        }
        let metadata = entry.metadata();
        if !metadata.is_file() {
            continue;
        }
        listed += 1;

        let raw_etag = metadata.etag().unwrap_or_default().to_string();
        if raw_etag.is_empty() {
            // Without an ETag the object version is unidentifiable; skip it
            // rather than mint an id that will change on the next listing.
            tracing::debug!(s3_key = %entry.path(), "Skipping object without ETag");
            continue;
        }
        let etag = normalize_etag(&raw_etag).to_string();
        let key = entry.path().to_string();
        let last_modified = metadata
            .last_modified()
            .and_then(|ts| DateTime::parse_from_rfc3339(&ts.to_string()).ok())
            .map(|dt| dt.with_timezone(&Utc));

        let id = file_id(&bucket_name, &key, &etag);

        let discovery = Discovery {
            file_id: id,
            object_id: crate::photo::object_id(&bucket_name, &key),
            s3_bucket: &bucket_name,
            s3_key: &key,
            etag: &etag,
            size_bytes: metadata.content_length() as i64,
            last_modified,
        };

        let db_span = tracing::info_span!(
            "db.record_discovered",
            otel.kind = "client",
            db.system.name = "postgresql",
            db.operation.name = "INSERT",
            db.collection.name = "discovered_files",
            s3.key = %key
        );
        let recorded = repository::record_discovered(pool, &discovery)
            .instrument(db_span)
            .await
            .map_err(|e| database_error("record discovered file", e))?;

        let Some(row) = recorded else {
            already_known += 1;
            continue;
        };
        queued += 1;

        let Some(publisher) = state.kafka_publisher.as_ref() else {
            failed_to_publish += 1;
            continue;
        };

        let task = IngestTask {
            file_id: row.file_id,
            object_id: row.object_id,
            s3_bucket: row.s3_bucket,
            s3_key: row.s3_key,
            etag: row.etag,
            size_bytes: row.size_bytes,
            s3_last_modified: row.last_modified,
            discovered_at: row.discovered_at,
        };
        let data = serde_json::to_value(&task)
            .map_err(|e| AppError::Internal(format!("serialising ingest task: {e}")))?;
        let mut event = CloudEvent::new(
            publisher.config.event_name.clone(),
            "/api/v1/ingest".to_string(),
            Some(data),
        );
        event.traceparent = crate::observability::current_traceparent();

        // Consumed topic, not the publish topic: this is work, not a result.
        match publisher.publish_to(&publisher.config.topic, &event).await {
            Ok(_) => published += 1,
            Err(e) => {
                failed_to_publish += 1;
                let (error_type, error_context) = e.context();
                tracing::error!(
                    error = %e,
                    error_type = %error_type,
                    error_context = %error_context,
                    event_id = %event.id(),
                    file_id = %task.file_id,
                    topic = %publisher.config.topic,
                    "Failed to publish ingest task"
                );
            }
        }
    }

    counter!("ingest_objects_listed_total").increment(listed as u64);
    counter!("ingest_objects_queued_total").increment(queued as u64);
    counter!("ingest_publish_failed_total").increment(failed_to_publish as u64);

    let span = tracing::Span::current();
    span.record("listed", listed);
    span.record("queued", queued);
    span.record("published", published);

    Ok(Json(IngestResponse {
        prefix: payload.prefix,
        listed,
        queued,
        already_known,
        published,
        failed_to_publish,
    }))
}
