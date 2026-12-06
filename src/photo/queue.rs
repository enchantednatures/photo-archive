//! Queue side-effects: the dead-letter path and the analysis result publish.
//!
//! Both live here rather than in a handler so the topic choice is made in one
//! place and can be unit tested without a broker.

use chrono::Utc;
use serde_json::json;

use service_core::error::KafkaError;
use service_core::kafka::{CloudEvent, KafkaPublisher};

use super::wire::ImageAnalysisRecord;

/// Reason recorded on a dead letter.
#[derive(Debug, Clone)]
pub struct Failure<'a> {
    pub file_id: uuid::Uuid,
    pub object_id: uuid::Uuid,
    pub s3_bucket: &'a str,
    pub s3_key: &'a str,
    pub etag: &'a str,
    /// Non-retryable explanation (truncated container, unsupported format, …).
    pub reason: &'a str,
}

/// Publishes an analysis result to the configured publish topic.
///
/// Callers treat a successful return as "the row reached Kafka"; the Iceberg
/// Connect sink turns it into Parquet within its commit interval, not
/// immediately.
pub async fn publish_analysis(
    publisher: &KafkaPublisher,
    record: &ImageAnalysisRecord,
) -> Result<(i32, i64), KafkaError> {
    let data = serde_json::to_value(record).map_err(|e| {
        KafkaError::SerializationFailed(format!("serialising ImageAnalysisRecord: {e}"))
    })?;
    let mut event = CloudEvent::new(
        publisher.config.event_name.clone(),
        "/events/analyze".to_string(),
        Some(data),
    );
    event.traceparent = service_core::observability::current_traceparent();
    publisher.publish(&event).await
}

/// Publishes a dead letter for a file that cannot be analysed.
///
/// Routed to `kafka.dlq_topic`, never to the publish or ingest topic: a poison
/// file must not be re-consumed as work, and must not be mistaken for a
/// successful analysis row.
pub async fn publish_dead_letter(
    publisher: &KafkaPublisher,
    failure: &Failure<'_>,
) -> Result<(i32, i64), KafkaError> {
    let data = json!({
        "file_id": failure.file_id,
        "object_id": failure.object_id,
        "s3_bucket": failure.s3_bucket,
        "s3_key": failure.s3_key,
        "etag": failure.etag,
        "reason": failure.reason,
        "failed_at": Utc::now().to_rfc3339(),
    });
    let mut event = CloudEvent::new(
        format!("{}.failed", publisher.config.event_name),
        "/events/analyze".to_string(),
        Some(data),
    );
    event.traceparent = service_core::observability::current_traceparent();

    let topic = publisher.config.effective_dlq_topic();
    publisher.publish_to(&topic, &event).await
}

#[cfg(test)]
mod tests {
    use crate::config::KafkaConfig;

    fn config(topic: &str, publish: Option<&str>, dlq: Option<&str>) -> KafkaConfig {
        KafkaConfig {
            broker_url: "localhost:9092".to_string(),
            topic: topic.to_string(),
            publish_topic: publish.map(str::to_string),
            dlq_topic: dlq.map(str::to_string),
            event_name: "com.example.photo.image.analyzed".to_string(),
            compression: "zstd".to_string(),
            linger_ms: 5,
            retries: 3,
            timeout_ms: 10000,
        }
    }

    #[test]
    fn dlq_defaults_to_sibling_topic() {
        let cfg = config("image-ingest", Some("image-analyzed"), None);
        assert_eq!(cfg.effective_dlq_topic(), "image-ingest-dlq");
    }

    #[test]
    fn publish_topic_defaults_to_consume_topic_and_is_rejected() {
        let cfg = config("image-ingest", None, None);
        assert_eq!(cfg.effective_publish_topic(), "image-ingest");
        assert!(!cfg.has_distinct_publish_topic());
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn separate_topics_validate() {
        let cfg = config(
            "image-ingest",
            Some("image-analyzed"),
            Some("image-ingest-dlq"),
        );
        assert!(cfg.has_distinct_publish_topic());
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn dlq_must_not_alias_ingest_or_publish() {
        let cfg = config("image-ingest", Some("image-analyzed"), Some("image-ingest"));
        assert!(cfg.validate().is_err());
    }
}
