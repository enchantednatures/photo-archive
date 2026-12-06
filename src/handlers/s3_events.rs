//! Ceph RGW bucket notifications → analysis tasks and deletion markers.
//!
//! This is the continuous-ingestion path: the chart binds `ObjectCreated:Put`
//! on the archive bucket and RGW produces the native S3 event JSON. The same
//! handler serves `ObjectRemoved` if the chart's notification events are
//! widened.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tracing::instrument;
use utoipa::ToSchema;

use crate::{
    error::AppError,
    handlers::analyze::{self, AnalyzeOutcome},
    photo::{self, ImageAnalysisRecord, ObjectFacts, publish_analysis, repository},
    state::AppState,
};

/// Top-level S3 notification document.
#[derive(Debug, Clone, Deserialize)]
pub struct S3Event {
    #[serde(rename = "Records", default)]
    pub records: Vec<S3Record>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct S3Record {
    #[serde(rename = "eventName", default)]
    pub event_name: String,
    #[serde(rename = "eventTime", default)]
    pub event_time: Option<String>,
    #[serde(default)]
    pub s3: S3Entity,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct S3Entity {
    #[serde(default)]
    pub bucket: S3Bucket,
    #[serde(default)]
    pub object: S3Object,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct S3Bucket {
    #[serde(default)]
    pub name: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct S3Object {
    #[serde(default)]
    pub key: String,
    #[serde(default)]
    pub size: Option<i64>,
    #[serde(rename = "eTag", default)]
    pub etag: Option<String>,
}

/// Per-record disposition, for the ack body and for logs.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct RecordOutcome {
    pub event_name: String,
    pub s3_key: String,
    pub outcome: String,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct S3BatchResponse {
    pub received: bool,
    pub records: usize,
    pub outcomes: Vec<RecordOutcome>,
}

/// Applies a batch of S3 records.
///
/// Created objects are analysed inline; removed objects are tombstoned. Any
/// other event type is acknowledged and ignored, so widening the chart's
/// notification list never turns into a 500 retry loop.
#[instrument(
    name = "s3.handle_records",
    skip(state, event),
    fields(records = event.records.len())
)]
pub async fn handle_event(state: &AppState, event: S3Event) -> Result<S3BatchResponse, AppError> {
    let mut outcomes = Vec::with_capacity(event.records.len());

    for record in &event.records {
        let key = decode_key(&record.s3.object.key);
        let bucket = &record.s3.bucket.name;

        if record.event_name.starts_with("s3:ObjectRemoved") {
            tombstone(state, bucket, &key, record.event_time.as_deref()).await?;
            outcomes.push(RecordOutcome {
                event_name: record.event_name.clone(),
                s3_key: key,
                outcome: "TOMBSTONED".to_string(),
            });
            continue;
        }

        if !record.event_name.starts_with("s3:ObjectCreated") {
            outcomes.push(RecordOutcome {
                event_name: record.event_name.clone(),
                s3_key: key,
                outcome: "IGNORED".to_string(),
            });
            continue;
        }

        // Without an ETag the version is unidentifiable; the reconcile sweep
        // will pick the object up from the listing instead.
        let Some(etag) = record.s3.object.etag.as_deref() else {
            tracing::warn!(s3_key = %key, "ObjectCreated without ETag; deferring to reconcile");
            outcomes.push(RecordOutcome {
                event_name: record.event_name.clone(),
                s3_key: key,
                outcome: "SKIPPED".to_string(),
            });
            continue;
        };

        let task = analyze::task_for(
            bucket,
            &key,
            etag,
            record.s3.object.size.unwrap_or_default(),
            record.s3.object.last_modified(),
        );

        let response = analyze::analyze_task(state, task).await?;
        outcomes.push(RecordOutcome {
            event_name: record.event_name.clone(),
            s3_key: key,
            outcome: outcome_label(response.outcome).to_string(),
        });
    }

    Ok(S3BatchResponse {
        received: true,
        records: outcomes.len(),
        outcomes,
    })
}

/// Publishes a deletion marker for every version of an object.
///
/// The record has no analysis columns because the bytes are already gone. Its
/// `file_id` is the object id: a removal identifies an object, not a version.
async fn tombstone(
    state: &AppState,
    bucket: &str,
    key: &str,
    event_time: Option<&str>,
) -> Result<(), AppError> {
    let object_id = photo::object_id(bucket, key);
    let deleted_at = event_time
        .and_then(|ts| DateTime::parse_from_rfc3339(ts).ok())
        .map(|dt| dt.with_timezone(&Utc))
        .unwrap_or_else(Utc::now);

    let facts = ObjectFacts {
        file_id: object_id,
        object_id,
        s3_bucket: bucket,
        s3_key: key,
        etag: "",
        size_bytes: 0,
        s3_last_modified: None,
    };
    let record = ImageAnalysisRecord::tombstone(&facts, deleted_at);

    if let Some(publisher) = state.kafka_publisher.as_ref() {
        publish_analysis(publisher, &record)
            .await
            .map_err(|e| AppError::Internal(format!("tombstone publish failed: {e}")))?;
    }

    if let Some(pool) = state.postgres.as_deref() {
        let affected = repository::mark_deleted(pool, object_id)
            .await
            .map_err(|e| AppError::Database(format!("mark deleted: {e}")))?;
        tracing::info!(
            object_id = %object_id,
            s3_key = %key,
            versions = affected,
            "Object removed; tombstoned"
        );
    }

    Ok(())
}

fn outcome_label(outcome: AnalyzeOutcome) -> &'static str {
    match outcome {
        AnalyzeOutcome::Analyzed => "ANALYZED",
        AnalyzeOutcome::AlreadyAnalyzed => "ALREADY_ANALYZED",
        AnalyzeOutcome::DeadLettered => "DEAD_LETTERED",
    }
}

impl S3Object {
    /// `lastModified` is not part of the S3 notification body; only the record
    /// `eventTime` is, so this is always `None` for notifications.
    fn last_modified(&self) -> Option<DateTime<Utc>> {
        None
    }
}

/// S3 event keys are URL-encoded (`+` for spaces, `%XX` for the rest).
pub fn decode_key(key: &str) -> String {
    let bytes = key.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).ok();
                match hex.and_then(|h| u8::from_str_radix(h, 16).ok()) {
                    Some(byte) => {
                        out.push(byte);
                        i += 3;
                    }
                    None => {
                        out.push(bytes[i]);
                        i += 1;
                    }
                }
            }
            byte => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_percent_and_plus_encoding() {
        assert_eq!(
            decode_key("2024/08/DSC%2004921.ARW"),
            "2024/08/DSC 04921.ARW"
        );
        assert_eq!(decode_key("2024/08/DSC+04921.ARW"), "2024/08/DSC 04921.ARW");
        assert_eq!(decode_key("plain/key.jpg"), "plain/key.jpg");
    }

    #[test]
    fn truncates_malformed_percent_sequences() {
        assert_eq!(decode_key("bad%2"), "bad%2");
        assert_eq!(decode_key("bad%ZZname"), "bad%ZZname");
    }

    #[test]
    fn parses_a_rook_notification() {
        let raw = r#"{
          "Records": [{
            "eventName": "s3:ObjectCreated:Put",
            "eventTime": "2026-12-05T14:20:00.000Z",
            "s3": {
              "bucket": { "name": "photo-archive-app-data" },
              "object": { "key": "2024/08/DSC04921.ARW", "size": 48234912, "eTag": "\"8f9d2a1b\"" }
            }
          }]
        }"#;

        let event: S3Event = serde_json::from_str(raw).expect("parses");
        assert_eq!(event.records.len(), 1);
        let record = &event.records[0];
        assert_eq!(decode_key(&record.s3.object.key), "2024/08/DSC04921.ARW");
        assert_eq!(record.s3.object.etag.as_deref(), Some("\"8f9d2a1b\""));
        assert_eq!(record.s3.object.size, Some(48_234_912));
    }

    #[test]
    fn parses_a_removal_without_etag() {
        let raw = r#"{
          "Records": [{
            "eventName": "s3:ObjectRemoved:Delete",
            "s3": { "bucket": { "name": "b" }, "object": { "key": "a/b.arw" } }
          }]
        }"#;
        let event: S3Event = serde_json::from_str(raw).expect("parses");
        assert!(event.records[0].s3.object.etag.is_none());
        assert!(event.records[0].event_name.starts_with("s3:ObjectRemoved"));
    }

    #[test]
    fn empty_and_unknown_documents_parse() {
        let event: S3Event = serde_json::from_str("{}").expect("parses");
        assert!(event.records.is_empty());

        let event: S3Event =
            serde_json::from_str(r#"{"Records":[{"eventName":"s3:ObjectRestore:Post"}]}"#)
                .expect("parses");
        assert_eq!(event.records[0].s3.bucket.name, "");
    }
}
