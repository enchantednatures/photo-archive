//! Publishing outbound Discord work to Kafka.
//!
//! The `discord-outbound` topic decouples HTTP handlers and callbacks from
//! Discord delivery; a Knative KafkaSource delivers each item back to the
//! service root for dispatch to [`DiscordSender`](crate::discord::DiscordSender).

use metrics::counter;

use service_core::error::KafkaError;
use service_core::kafka::{CloudEvent, KafkaPublisher};

use crate::config::DiscordConfig;
use crate::discord::model::DiscordOutbound;

/// Source path recorded on outbound Discord CloudEvents.
pub const OUTBOUND_EVENT_SOURCE: &str = "/events/discord/outbound";

/// Builds the CloudEvent published for an outbound Discord work item.
pub fn outbound_event(
    config: &DiscordConfig,
    work: &DiscordOutbound,
) -> Result<CloudEvent, KafkaError> {
    let data = serde_json::to_value(work).map_err(|e| {
        KafkaError::SerializationFailed(format!("serialising DiscordOutbound: {e}"))
    })?;
    let mut event = CloudEvent::new(
        config.event_name.clone(),
        OUTBOUND_EVENT_SOURCE.to_string(),
        Some(data),
    );
    event.traceparent = service_core::observability::current_traceparent();
    Ok(event)
}

/// Publishes an outbound Discord work item to the configured
/// `discord.outbound_topic` (never to the pipeline ingest/publish topics).
pub async fn publish_outbound(
    publisher: &KafkaPublisher,
    config: &DiscordConfig,
    work: &DiscordOutbound,
) -> Result<(i32, i64), KafkaError> {
    let event = outbound_event(config, work)?;
    let result = publisher.publish_to(&config.outbound_topic, &event).await;
    match &result {
        Ok(_) => {
            counter!("discord_outbound_enqueued_total", "action" => work.action()).increment(1);
        }
        Err(_) => {
            counter!("discord_outbound_publish_failed_total", "action" => work.action())
                .increment(1);
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discord::model::{OutboundMessage, ReactionRequest};
    use crate::discord::repository::ReactionState;
    use chrono::Utc;
    use uuid::Uuid;

    fn config() -> DiscordConfig {
        DiscordConfig {
            enabled: true,
            outbound_topic: "discord-outbound".into(),
            event_name: "com.enchantednatures.photo.discord.outbound".into(),
            ..DiscordConfig::default()
        }
    }

    #[test]
    fn message_event_carries_tagged_payload() {
        let outbound = OutboundMessage::new("run:1", "run_completed", "123456789012345678")
            .content("done")
            .run_id(Uuid::from_u128(9));
        let work = DiscordOutbound::message(outbound.clone());

        let event = outbound_event(&config(), &work).expect("event builds");
        assert_eq!(event.type_, "com.enchantednatures.photo.discord.outbound");
        assert_eq!(event.source, OUTBOUND_EVENT_SOURCE);
        assert_eq!(event.specversion, "1.0");
        assert_eq!(event.data.as_ref().unwrap()["action"], "message");
        assert_eq!(
            event.data.as_ref().unwrap()["message"]["dedupe_key"],
            "run:1"
        );
        assert_eq!(event.data.as_ref().unwrap()["message"]["content"], "done");
        // The data payload round-trips back into the work item.
        let round_trip: DiscordOutbound =
            serde_json::from_value(event.data.unwrap()).expect("deserializes");
        assert_eq!(round_trip, work);
    }

    #[test]
    fn reaction_event_carries_tagged_payload() {
        let work = DiscordOutbound::reaction(ReactionRequest {
            channel_id: "123456789012345678".into(),
            message_id: "999000111222333".into(),
            emoji: "✅".into(),
            actor_id: "bot".into(),
            state: ReactionState::Added,
        });

        let event = outbound_event(&config(), &work).expect("event builds");
        let data = event.data.expect("has data");
        assert_eq!(data["action"], "reaction");
        assert_eq!(data["reaction"]["emoji"], "✅");
        assert_eq!(data["reaction"]["state"], "ADDED");
        let round_trip: DiscordOutbound = serde_json::from_value(data).expect("deserializes");
        assert_eq!(round_trip, work);
    }

    #[test]
    fn timestamp_is_rfc3339() {
        let work = DiscordOutbound::message(OutboundMessage::new("k", "kind", "1"));
        let event = outbound_event(&config(), &work).expect("event builds");
        assert!(chrono::DateTime::parse_from_rfc3339(&event.time).is_ok());
        assert!(Utc::now().timestamp() > 0);
    }
}
