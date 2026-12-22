//! Consumer handler for outbound Discord work items.
//!
//! Items arrive at the service root `/` from the `discord-outbound`
//! KafkaSource as CloudEvents whose data is a [`DiscordOutbound`] payload.
//! Delivery is idempotent: a redelivered message edits the existing Discord
//! message instead of posting a duplicate.

use metrics::counter;
use serde::{Deserialize, Serialize};
use tracing::instrument;
use utoipa::ToSchema;

use crate::{
    discord::{DeliveryOutcome, DiscordError, DiscordOutbound, DiscordRuntime},
    error::AppError,
    state::AppState,
};

/// Result of handling one outbound Discord work item.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
pub struct DiscordOutboundAck {
    pub received: bool,
    pub event_id: String,
    pub action: String,
    pub outcome: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
}

/// Handles one outbound Discord work item.
#[instrument(
    name = "event.discord_outbound",
    skip(state, work, event_id),
    fields(event_id = %event_id, action = %work.action(), outcome = tracing::field::Empty)
)]
pub async fn handle_outbound(
    state: &AppState,
    event_id: &str,
    work: DiscordOutbound,
) -> Result<DiscordOutboundAck, AppError> {
    let action = work.action().to_string();

    let Some(runtime) = state.extension::<DiscordRuntime>() else {
        counter!("discord_outbound_skipped_total", "reason" => "disabled").increment(1);
        tracing::warn!(
            event_id = %event_id,
            action = %action,
            "Discord outbound work received while Discord is disabled; acknowledging without delivery"
        );
        tracing::Span::current().record("outcome", "disabled");
        return Ok(DiscordOutboundAck {
            received: true,
            event_id: event_id.to_string(),
            action,
            outcome: "disabled".to_string(),
            message_id: None,
        });
    };

    let pool = state
        .postgres
        .as_deref()
        .ok_or_else(|| AppError::Config("postgres not configured".to_string()))?;

    let (outcome, message_id) = match work {
        DiscordOutbound::Message { message } => {
            let outcome = runtime
                .sender
                .deliver_message(pool, &message)
                .await
                .map_err(map_discord_error)?;
            let (label, message_id) = match outcome {
                DeliveryOutcome::Sent { message_id } => ("sent", Some(message_id)),
                DeliveryOutcome::Edited { message_id } => ("edited", Some(message_id)),
                DeliveryOutcome::Skipped { message_id } => ("skipped", message_id),
            };
            (label.to_string(), message_id)
        }
        DiscordOutbound::Reaction { reaction } => {
            runtime
                .sender
                .apply_reaction(pool, &reaction)
                .await
                .map_err(map_discord_error)?;
            ("reaction_applied".to_string(), None)
        }
    };

    tracing::Span::current().record("outcome", outcome.as_str());
    counter!("discord_outbound_handled_total", "action" => action.clone(), "outcome" => outcome.clone())
        .increment(1);

    Ok(DiscordOutboundAck {
        received: true,
        event_id: event_id.to_string(),
        action,
        outcome,
        message_id,
    })
}

fn map_discord_error(err: DiscordError) -> AppError {
    match err {
        DiscordError::NotConfigured | DiscordError::Config(_) => AppError::Config(err.to_string()),
        DiscordError::InvalidId(_) | DiscordError::Serialization(_) => {
            AppError::Validation(err.to_string())
        }
        DiscordError::Database(e) => AppError::Database(e.to_string()),
        DiscordError::Http(_) => AppError::Internal(err.to_string()),
    }
}
