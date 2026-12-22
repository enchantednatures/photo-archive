//! Outbound Discord message and reaction contracts.
//!
//! These types are serialized into the `discord-outbound` queue payload and
//! rendered into Serenity builders by the sender.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::repository::ReactionState;

/// A message (or edit of an existing message) to deliver to a channel.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct OutboundMessage {
    /// Idempotency key unique per logical notification. A duplicate delivery
    /// resolves to the existing row and edits the already-sent message instead
    /// of posting a second one.
    pub dedupe_key: String,
    /// Low-cardinality notification kind (used for metrics and storage).
    pub kind: String,
    /// Target Discord channel ID.
    pub channel_id: String,
    #[serde(default)]
    pub content: Option<String>,
    #[serde(default)]
    pub embeds: Vec<OutboundEmbed>,
    /// Discord interaction that caused this message, when applicable.
    #[serde(default)]
    pub interaction_id: Option<String>,
    /// Correlated pipeline run, when applicable.
    #[serde(default)]
    pub run_id: Option<Uuid>,
}

impl OutboundMessage {
    pub fn new(
        dedupe_key: impl Into<String>,
        kind: impl Into<String>,
        channel_id: impl Into<String>,
    ) -> Self {
        Self {
            dedupe_key: dedupe_key.into(),
            kind: kind.into(),
            channel_id: channel_id.into(),
            content: None,
            embeds: Vec::new(),
            interaction_id: None,
            run_id: None,
        }
    }

    pub fn content(mut self, content: impl Into<String>) -> Self {
        self.content = Some(content.into());
        self
    }

    pub fn embed(mut self, embed: OutboundEmbed) -> Self {
        self.embeds.push(embed);
        self
    }

    pub fn interaction_id(mut self, id: impl Into<String>) -> Self {
        self.interaction_id = Some(id.into());
        self
    }

    pub fn run_id(mut self, id: Uuid) -> Self {
        self.run_id = Some(id);
        self
    }
}

/// A simplified Discord embed payload that maps onto Serenity's `CreateEmbed`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct OutboundEmbed {
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    /// Decimal RGB colour (e.g. `0x3498db`).
    #[serde(default)]
    pub color: Option<u32>,
    #[serde(default)]
    pub fields: Vec<OutboundEmbedField>,
    #[serde(default)]
    pub footer: Option<String>,
}

impl OutboundEmbed {
    pub fn new() -> Self {
        Self {
            title: None,
            description: None,
            color: None,
            fields: Vec::new(),
            footer: None,
        }
    }

    pub fn title(mut self, title: impl Into<String>) -> Self {
        self.title = Some(title.into());
        self
    }

    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    pub fn color(mut self, color: u32) -> Self {
        self.color = Some(color);
        self
    }

    pub fn field(
        mut self,
        name: impl Into<String>,
        value: impl Into<String>,
        inline: bool,
    ) -> Self {
        self.fields.push(OutboundEmbedField {
            name: name.into(),
            value: value.into(),
            inline,
        });
        self
    }

    pub fn footer(mut self, footer: impl Into<String>) -> Self {
        self.footer = Some(footer.into());
        self
    }
}

impl Default for OutboundEmbed {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct OutboundEmbedField {
    pub name: String,
    pub value: String,
    #[serde(default)]
    pub inline: bool,
}

/// A reaction to add or remove on an existing message.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ReactionRequest {
    pub channel_id: String,
    pub message_id: String,
    pub emoji: String,
    pub actor_id: String,
    pub state: ReactionState,
}

/// Work item delivered over the `discord-outbound` Kafka topic.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum DiscordOutbound {
    Message { message: OutboundMessage },
    Reaction { reaction: ReactionRequest },
}

impl DiscordOutbound {
    pub fn message(message: OutboundMessage) -> Self {
        Self::Message { message }
    }

    pub fn reaction(reaction: ReactionRequest) -> Self {
        Self::Reaction { reaction }
    }

    /// Stable action label used for metrics and logs.
    pub fn action(&self) -> &'static str {
        match self {
            Self::Message { .. } => "message",
            Self::Reaction { .. } => "reaction",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outbound_message_round_trips() {
        let outbound = OutboundMessage::new("run:42", "run_completed", "123")
            .content("done")
            .embed(
                OutboundEmbed::new()
                    .title("Run complete")
                    .description("42 candidates")
                    .color(0x3498db)
                    .field("Reclaimable", "1.2 GB", true)
                    .footer("photo-archive"),
            )
            .run_id(Uuid::from_u128(7));

        let json = serde_json::to_value(&outbound).expect("serializes");
        assert_eq!(json["dedupe_key"], "run:42");
        assert_eq!(json["embeds"][0]["fields"][0]["name"], "Reclaimable");

        let round_trip: OutboundMessage = serde_json::from_value(json).expect("deserializes");
        assert_eq!(round_trip, outbound);
    }

    #[test]
    fn optional_fields_may_be_omitted() {
        let minimal: OutboundMessage = serde_json::from_value(serde_json::json!({
            "dedupe_key": "k",
            "kind": "alert",
            "channel_id": "1"
        }))
        .expect("minimal payload accepted");
        assert_eq!(minimal.content, None);
        assert!(minimal.embeds.is_empty());
    }
}
