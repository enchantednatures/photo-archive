use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum_cloudevents::CloudEvent;
use serde::{Deserialize, Serialize};
use tracing::{info, instrument};

use crate::discord::DiscordOutbound;
use crate::handlers::{analyze, discord, s3_events};
use crate::photo::IngestTask;
use crate::state::AppState;

/// Event type emitted by Knative PingSource. It is fixed by Knative and is not
/// configurable, so scheduled dispatch keys off this constant alone.
const SCHEDULED_EVENT_TYPE: &str = "dev.knative.sources.ping";

#[derive(Debug, Deserialize)]
pub struct Ping {
    pub message: String,
}

#[derive(Debug, Serialize)]
pub struct Pong {
    pub reply: String,
    pub event_id: String,
}

#[derive(Debug, Serialize)]
pub struct ScheduledAck {
    pub received: bool,
    pub event_id: String,
}

#[derive(Debug, Serialize)]
pub struct BucketNotificationAck {
    pub received: bool,
    pub event_id: String,
    pub records: usize,
    pub outcomes: Vec<s3_events::RecordOutcome>,
}

/// Single entry point for every KafkaSource delivery.
///
/// Both the ingest topic and the bucket-notification topic sink to the service
/// root, so dispatch is by payload shape rather than by CloudEvent type: the
/// KafkaSource sets `type` from the record header only in structured content
/// mode.
#[instrument(
    name = "event.handle",
    skip(state, event),
    fields(
        event_id = %event.id(),
        event_type = %event.r#type(),
        source = %event.source()
    )
)]
pub async fn handle_event(
    State(state): State<AppState>,
    event: CloudEvent<serde_json::Value>,
) -> Response {
    if event.r#type() == SCHEDULED_EVENT_TYPE {
        return handle_scheduled_event(event).await;
    }

    // Ceph RGW publishes S3 notifications as a document with a top-level
    // "Records" array.
    if let Ok(notification) = serde_json::from_value::<s3_events::S3Event>(event.data.clone())
        && !notification.records.is_empty()
    {
        return handle_bucket_notification(&state, event, notification).await;
    }

    // Work item published by outbound Discord notifications/callbacks.
    if let Ok(work) = serde_json::from_value::<DiscordOutbound>(event.data.clone()) {
        return handle_discord_outbound(&state, event, work).await;
    }

    // Work item from the ingest topic.
    if let Ok(task) = serde_json::from_value::<IngestTask>(event.data.clone()) {
        return handle_analysis_task(&state, event, task).await;
    }

    let event_id = event.id().to_string();
    match serde_json::from_value::<Ping>(event.data) {
        Ok(ping) => Json(Pong {
            reply: format!("pong: {}", ping.message),
            event_id,
        })
        .into_response(),
        Err(_) => (StatusCode::BAD_REQUEST, "Unrecognised event payload").into_response(),
    }
}

#[instrument(
    name = "event.discord",
    skip(state, event),
    fields(event_id = %event.id(), action = %work.action())
)]
async fn handle_discord_outbound(
    state: &AppState,
    event: CloudEvent<serde_json::Value>,
    work: DiscordOutbound,
) -> Response {
    let event_id = event.id().to_string();
    match discord::handle_outbound(state, &event_id, work).await {
        Ok(ack) => Json(ack).into_response(),
        Err(err) => {
            tracing::error!(event_id = %event_id, error = %err, "Discord outbound delivery failed");
            // 5xx lets the Knative delivery spec retry with backoff; the
            // sender recorded the failure in discord_messages for inspection.
            (StatusCode::INTERNAL_SERVER_ERROR, "discord delivery failed").into_response()
        }
    }
}

#[instrument(
    name = "event.analyze",
    skip(state, event),
    fields(event_id = %event.id(), file_id = %task.file_id, s3_key = %task.s3_key)
)]
async fn handle_analysis_task(
    state: &AppState,
    event: CloudEvent<serde_json::Value>,
    task: IngestTask,
) -> Response {
    match analyze::analyze_task(state, task).await {
        Ok(response) => Json(response).into_response(),
        Err(err) => {
            tracing::error!(error = %err, "Analysis task failed");
            // Transient failures return 500 so Knative retries; the retry
            // budget is deliberately small (see the Trigger's `retry`).
            (StatusCode::INTERNAL_SERVER_ERROR, "analysis failed").into_response()
        }
    }
}

#[instrument(
    name = "event.scheduled",
    skip(event),
    fields(
        event_id = %event.id(),
        event_type = %event.r#type(),
        source = %event.source()
    )
)]
async fn handle_scheduled_event(event: CloudEvent<serde_json::Value>) -> Response {
    // The cron payload is committed configuration (not a secret). It is also
    // the contract the scheduled-work E2E uses to locate this run's sentinel.
    metrics::counter!("scheduled_events_received_total").increment(1);
    info!(
        event_id = %event.id(),
        event_type = %event.r#type(),
        source = %event.source(),
        payload = ?event.data,
        "Received scheduled CloudEvent"
    );

    Json(ScheduledAck {
        received: true,
        event_id: event.id().to_string(),
    })
    .into_response()
}

#[instrument(
    name = "event.bucket_notification",
    skip(state, event, notification),
    fields(
        event_id = %event.id(),
        event_type = %event.r#type(),
        source = %event.source(),
        records = notification.records.len()
    )
)]
async fn handle_bucket_notification(
    state: &AppState,
    event: CloudEvent<serde_json::Value>,
    notification: s3_events::S3Event,
) -> Response {
    metrics::counter!("bucket_notifications_received_total").increment(1);
    let records = notification.records.len();
    info!(
        event_id = %event.id(),
        event_type = %event.r#type(),
        source = %event.source(),
        records = records,
        "Received Ceph RGW bucket notification"
    );

    match s3_events::handle_event(state, notification).await {
        Ok(batch) => Json(BucketNotificationAck {
            received: true,
            event_id: event.id().to_string(),
            records: batch.records,
            outcomes: batch.outcomes,
        })
        .into_response(),
        Err(err) => {
            tracing::error!(error = %err, "Bucket notification handling failed");
            (StatusCode::INTERNAL_SERVER_ERROR, "notification failed").into_response()
        }
    }
}
