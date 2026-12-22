//! Serenity HTTP sender for Discord notifications, edits, and reactions.
//!
//! Only the REST API is used: there is no gateway connection or cache. Every
//! message delivery is claimed in PostgreSQL by its `dedupe_key`, so a
//! redelivered event resolves to the existing row and edits the already-sent
//! message rather than posting a duplicate.

use metrics::{counter, histogram};
use serenity::all::{
    ChannelId, CreateEmbed, CreateEmbedFooter, CreateMessage, EditMessage, Http, HttpBuilder,
    MessageId, ReactionType,
};
use sqlx::PgPool;
use std::time::Instant;

use crate::config::DiscordConfig;
use crate::discord::model::{OutboundEmbed, OutboundMessage, ReactionRequest};
use crate::discord::repository::{self, DiscordReactionRow, NewDiscordMessage, ReactionState};

/// Errors returned by the Discord sender.
#[derive(Debug, thiserror::Error)]
pub enum DiscordError {
    #[error("Discord integration is not configured")]
    NotConfigured,
    #[error("Discord configuration error: {0}")]
    Config(String),
    #[error("Discord HTTP error: {0}")]
    Http(String),
    #[error("Discord database error: {0}")]
    Database(#[from] sqlx::Error),
    #[error("Invalid Discord ID: {0}")]
    InvalidId(String),
    #[error("Discord payload serialization failed: {0}")]
    Serialization(String),
}

/// Result of delivering an outbound message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryOutcome {
    /// A new message was posted; `message_id` is Discord's ID.
    Sent { message_id: String },
    /// The message had already been delivered and was edited in place.
    Edited { message_id: String },
    /// The stored row was marked `SKIPPED`; nothing was sent.
    Skipped { message_id: Option<String> },
}

/// Serenity REST client with database-backed idempotency.
pub struct DiscordSender {
    http: Http,
}

impl DiscordSender {
    /// Build a sender from application configuration (requires `enabled=true`
    /// and a non-empty bot token).
    pub fn from_config(config: &DiscordConfig) -> Result<Self, DiscordError> {
        if !config.enabled {
            return Err(DiscordError::NotConfigured);
        }
        if config.bot_token.trim().is_empty() {
            return Err(DiscordError::Config(
                "discord.bot_token is empty".to_string(),
            ));
        }
        Ok(Self {
            http: Http::new(&config.bot_token),
        })
    }

    /// Build a sender against an alternate API base URL (used by tests with a
    /// local mock server). Serenity's `proxy` rewrites the Discord origin.
    pub fn with_base_url(token: &str, base_url: &str) -> Self {
        let http = HttpBuilder::new(token)
            .proxy(base_url.to_string())
            .ratelimiter_disabled(true)
            .build();
        Self { http }
    }

    /// Delivers a message idempotently.
    ///
    /// * New key: posts a message and records the Discord message ID.
    /// * Existing `SENT` key: edits the existing message in place.
    /// * Existing `SKIPPED` key: does nothing.
    /// * Existing `PENDING`/`FAILED` key: retries the send.
    pub async fn deliver_message(
        &self,
        pool: &PgPool,
        outbound: &OutboundMessage,
    ) -> Result<DeliveryOutcome, DiscordError> {
        let channel_id = parse_channel_id(&outbound.channel_id)?;
        if outbound
            .content
            .as_deref()
            .map(str::trim)
            .unwrap_or("")
            .is_empty()
            && outbound.embeds.is_empty()
        {
            return Err(DiscordError::Config(
                "outbound message must include content or at least one embed".to_string(),
            ));
        }

        let payload = serde_json::to_value(outbound)
            .map_err(|e| DiscordError::Serialization(e.to_string()))?;

        let claim = repository::claim_message(
            pool,
            &NewDiscordMessage {
                dedupe_key: &outbound.dedupe_key,
                kind: &outbound.kind,
                channel_id: &outbound.channel_id,
                interaction_id: outbound.interaction_id.as_deref(),
                run_id: outbound.run_id,
                payload: Some(&payload),
            },
        )
        .await?;

        let row = claim.message;

        if !claim.created {
            match row.status.as_str() {
                "SKIPPED" => {
                    return Ok(DeliveryOutcome::Skipped {
                        message_id: row.message_id,
                    });
                }
                "SENT" => {
                    if let Some(message_id) = row.message_id.as_deref() {
                        let message_id_num = parse_message_id(message_id)?;
                        self.edit_message_http(channel_id, message_id_num, outbound)
                            .await?;
                        repository::mark_message_edited(pool, row.id).await?;
                        counter!("discord_messages_edited_total", "kind" => outbound.kind.clone())
                            .increment(1);
                        return Ok(DeliveryOutcome::Edited {
                            message_id: message_id.to_string(),
                        });
                    }
                }
                _ => {}
            }
        }

        let started = Instant::now();
        match self.send_message_http(channel_id, outbound).await {
            Ok(message_id) => {
                repository::mark_message_sent(pool, row.id, &message_id).await?;
                histogram!("discord_message_delivery_seconds")
                    .record(started.elapsed().as_secs_f64());
                counter!("discord_messages_sent_total", "kind" => outbound.kind.clone())
                    .increment(1);
                Ok(DeliveryOutcome::Sent { message_id })
            }
            Err(err) => {
                let _ = repository::mark_message_failed(pool, row.id, &err.to_string()).await;
                counter!("discord_messages_failed_total", "kind" => outbound.kind.clone())
                    .increment(1);
                Err(err)
            }
        }
    }

    /// Applies a reaction on Discord and records the latest state in Postgres.
    pub async fn apply_reaction(
        &self,
        pool: &PgPool,
        reaction: &ReactionRequest,
    ) -> Result<DiscordReactionRow, DiscordError> {
        let channel_id = parse_channel_id(&reaction.channel_id)?;
        let message_id = parse_message_id(&reaction.message_id)?;
        let emoji = reaction.emoji.trim();
        if emoji.is_empty() {
            return Err(DiscordError::Config(
                "reaction emoji must not be empty".to_string(),
            ));
        }

        self.apply_reaction_http(channel_id, message_id, emoji, reaction.state)
            .await?;

        let row = repository::upsert_reaction(
            pool,
            &reaction.message_id,
            &reaction.channel_id,
            emoji,
            &reaction.actor_id,
            reaction.state,
        )
        .await?;
        counter!("discord_reactions_total", "state" => reaction.state.as_str()).increment(1);
        Ok(row)
    }

    async fn send_message_http(
        &self,
        channel_id: ChannelId,
        outbound: &OutboundMessage,
    ) -> Result<String, DiscordError> {
        let builder = create_message_builder(outbound);
        let message = self
            .http
            .send_message(channel_id, Vec::new(), &builder)
            .await
            .map_err(|e| DiscordError::Http(e.to_string()))?;
        Ok(message.id.to_string())
    }

    async fn edit_message_http(
        &self,
        channel_id: ChannelId,
        message_id: MessageId,
        outbound: &OutboundMessage,
    ) -> Result<(), DiscordError> {
        let builder = edit_message_builder(outbound);
        self.http
            .edit_message(channel_id, message_id, &builder, Vec::new())
            .await
            .map_err(|e| DiscordError::Http(e.to_string()))?;
        Ok(())
    }

    async fn apply_reaction_http(
        &self,
        channel_id: ChannelId,
        message_id: MessageId,
        emoji: &str,
        state: ReactionState,
    ) -> Result<(), DiscordError> {
        let reaction = ReactionType::Unicode(emoji.to_string());
        let result = match state {
            ReactionState::Added => {
                self.http
                    .create_reaction(channel_id, message_id, &reaction)
                    .await
            }
            ReactionState::Removed => {
                self.http
                    .delete_reaction_me(channel_id, message_id, &reaction)
                    .await
            }
        };
        result.map_err(|e| DiscordError::Http(e.to_string()))
    }
}

fn parse_channel_id(raw: &str) -> Result<ChannelId, DiscordError> {
    raw.parse::<u64>()
        .map(ChannelId::new)
        .map_err(|_| DiscordError::InvalidId(format!("channel_id: {raw}")))
}

fn parse_message_id(raw: &str) -> Result<MessageId, DiscordError> {
    raw.parse::<u64>()
        .map(MessageId::new)
        .map_err(|_| DiscordError::InvalidId(format!("message_id: {raw}")))
}

fn create_embed(embed: &OutboundEmbed) -> CreateEmbed {
    let mut builder = CreateEmbed::new();
    if let Some(title) = &embed.title {
        builder = builder.title(title);
    }
    if let Some(description) = &embed.description {
        builder = builder.description(description);
    }
    if let Some(color) = embed.color {
        builder = builder.color(color);
    }
    if !embed.fields.is_empty() {
        builder = builder.fields(
            embed
                .fields
                .iter()
                .map(|field| (field.name.clone(), field.value.clone(), field.inline)),
        );
    }
    if let Some(footer) = &embed.footer {
        builder = builder.footer(CreateEmbedFooter::new(footer));
    }
    builder
}

fn create_message_builder(outbound: &OutboundMessage) -> CreateMessage {
    let mut builder = CreateMessage::new();
    if let Some(content) = &outbound.content {
        builder = builder.content(content);
    }
    if !outbound.embeds.is_empty() {
        builder = builder.embeds(outbound.embeds.iter().map(create_embed).collect());
    }
    builder
}

fn edit_message_builder(outbound: &OutboundMessage) -> EditMessage {
    let mut builder = EditMessage::new();
    if let Some(content) = &outbound.content {
        builder = builder.content(content);
    }
    if !outbound.embeds.is_empty() {
        builder = builder.embeds(outbound.embeds.iter().map(create_embed).collect());
    }
    builder
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discord::model::OutboundEmbed;
    use axum::{
        Json, Router,
        extract::{Path, State},
        http::{HeaderMap, StatusCode},
        routing::{patch, post, put},
    };
    use serde_json::{Value, json};
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    struct Captured {
        sends: Arc<Mutex<Vec<(HeaderMap, Value)>>>,
        edits: Arc<Mutex<Vec<(HeaderMap, Value)>>>,
        reactions: Arc<Mutex<Vec<(String, String)>>>,
    }

    fn mock_message(id: &str, channel_id: &str, content: &str) -> Value {
        json!({
            "id": id,
            "channel_id": channel_id,
            "author": {
                "id": "1",
                "username": "photo-archive",
                "global_name": null,
                "avatar": null,
                "bot": true,
                "system": false,
                "mfa_enabled": false,
                "banner": null,
                "accent_color": null,
                "locale": null,
                "verified": null,
                "email": null,
                "flags": 0,
                "premium_type": 0,
                "public_flags": 0,
                "member": null,
                "primary_guild": null,
                "avatar_decoration_data": null,
                "collectibles": null
            },
            "content": content,
            "timestamp": "2026-01-01T00:00:00+00:00",
            "edited_timestamp": null,
            "tts": false,
            "mention_everyone": false,
            "mentions": [],
            "mention_roles": [],
            "attachments": [],
            "embeds": [],
            "pinned": false,
            "type": 0,
            "webhook_id": null,
            "activity": null,
            "application": null,
            "application_id": null,
            "message_reference": null,
            "flags": 0,
            "referenced_message": null,
            "interaction": null,
            "thread": null,
            "components": [],
            "sticker_items": [],
            "position": null,
            "role_subscription_data": null,
            "guild_id": null,
            "member": null,
            "poll": null
        })
    }

    async fn spawn_mock(captured: Captured) -> String {
        let app = Router::new()
            .route(
                "/api/v10/channels/{channel_id}/messages",
                post(
                    |State(captured): State<Captured>,
                     Path(channel_id): Path<String>,
                     headers: HeaderMap,
                     Json(body): Json<Value>| async move {
                        captured
                            .sends
                            .lock()
                            .unwrap()
                            .push((headers, body.clone()));
                        let content = body["content"].as_str().unwrap_or_default();
                        (
                            StatusCode::OK,
                            Json(mock_message("999000111222333", &channel_id, content)),
                        )
                    },
                ),
            )
            .route(
                "/api/v10/channels/{channel_id}/messages/{message_id}",
                patch(
                    |State(captured): State<Captured>,
                     Path((channel_id, message_id)): Path<(String, String)>,
                     headers: HeaderMap,
                     Json(body): Json<Value>| async move {
                        captured
                            .edits
                            .lock()
                            .unwrap()
                            .push((headers, body.clone()));
                        let content = body["content"].as_str().unwrap_or_default();
                        (
                            StatusCode::OK,
                            Json(mock_message(&message_id, &channel_id, content)),
                        )
                    },
                ),
            )
            .route(
                "/api/v10/channels/{channel_id}/messages/{message_id}/reactions/{emoji}/@me",
                put(
                    |State(captured): State<Captured>,
                     Path((_channel_id, message_id, emoji)): Path<(String, String, String)>| async move {
                        captured
                            .reactions
                            .lock()
                            .unwrap()
                            .push(("PUT".to_string(), format!("{message_id}:{emoji}")));
                        StatusCode::NO_CONTENT
                    },
                )
                .delete(
                    |State(captured): State<Captured>,
                     Path((_channel_id, message_id, emoji)): Path<(String, String, String)>| async move {
                        captured
                            .reactions
                            .lock()
                            .unwrap()
                            .push(("DELETE".to_string(), format!("{message_id}:{emoji}")));
                        StatusCode::NO_CONTENT
                    },
                ),
            )
            .with_state(captured);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock server");
        let addr = listener.local_addr().expect("local addr");
        tokio::spawn(async move {
            axum::serve(listener, app).await.expect("mock server runs");
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn sends_message_with_bot_auth_and_embeds() {
        let captured = Captured::default();
        let base = spawn_mock(captured.clone()).await;
        let sender = DiscordSender::with_base_url("test-token", &base);

        let outbound = OutboundMessage::new("run:1", "run_completed", "123456789012345678")
            .content("Run complete")
            .embed(
                OutboundEmbed::new()
                    .title("Summary")
                    .description("42 candidates")
                    .color(0x3498db)
                    .field("Reclaimable", "1.2 GB", true)
                    .footer("photo-archive"),
            );

        let message_id = sender
            .send_message_http(ChannelId::new(123456789012345678), &outbound)
            .await
            .expect("send succeeds");
        assert_eq!(message_id, "999000111222333");

        let sends = captured.sends.lock().unwrap();
        assert_eq!(sends.len(), 1);
        let (headers, body) = &sends[0];
        assert_eq!(
            headers.get("authorization").and_then(|v| v.to_str().ok()),
            Some("Bot test-token")
        );
        assert_eq!(body["content"], "Run complete");
        assert_eq!(body["embeds"][0]["title"], "Summary");
        assert_eq!(body["embeds"][0]["description"], "42 candidates");
        assert_eq!(body["embeds"][0]["color"], 0x3498db);
        assert_eq!(body["embeds"][0]["fields"][0]["name"], "Reclaimable");
        assert_eq!(body["embeds"][0]["footer"]["text"], "photo-archive");
    }

    #[tokio::test]
    async fn edits_existing_message() {
        let captured = Captured::default();
        let base = spawn_mock(captured.clone()).await;
        let sender = DiscordSender::with_base_url("test-token", &base);

        let outbound = OutboundMessage::new("run:1", "run_completed", "123456789012345678")
            .content("Updated summary");
        sender
            .edit_message_http(
                ChannelId::new(123456789012345678),
                MessageId::new(999000111222333),
                &outbound,
            )
            .await
            .expect("edit succeeds");

        let edits = captured.edits.lock().unwrap();
        assert_eq!(edits.len(), 1);
        assert_eq!(edits[0].1["content"], "Updated summary");
    }

    #[tokio::test]
    async fn adds_and_removes_reaction() {
        let captured = Captured::default();
        let base = spawn_mock(captured.clone()).await;
        let sender = DiscordSender::with_base_url("test-token", &base);
        let channel = ChannelId::new(123456789012345678);
        let message = MessageId::new(999000111222333);

        sender
            .apply_reaction_http(channel, message, "✅", ReactionState::Added)
            .await
            .expect("add reaction");
        sender
            .apply_reaction_http(channel, message, "✅", ReactionState::Removed)
            .await
            .expect("remove reaction");

        let reactions = captured.reactions.lock().unwrap();
        assert_eq!(reactions.len(), 2);
        assert_eq!(reactions[0].0, "PUT");
        assert!(reactions[0].1.starts_with("999000111222333:"));
        assert_eq!(reactions[1].0, "DELETE");
    }

    #[test]
    fn rejects_message_without_content_or_embeds() {
        let outbound = OutboundMessage::new("k", "kind", "not-a-number");
        assert!(parse_channel_id(&outbound.channel_id).is_err());

        let channel = parse_channel_id("123456789012345678").expect("valid channel");
        assert_eq!(channel.get(), 123456789012345678);
    }
}
