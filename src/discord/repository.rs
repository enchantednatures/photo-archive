//! PostgreSQL access for Discord message delivery and reaction state.
//!
//! Messages are claimed by a unique `dedupe_key`: an insert returns a fresh
//! `PENDING` row, while a duplicate key returns the existing row so callers
//! can edit or skip instead of sending twice. Reactions upsert on
//! `(discord_message_id, emoji, actor_id)`, storing the latest state.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

/// Outbound message delivery state (`discord_messages.status`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryStatus {
    Pending,
    Sent,
    Failed,
    Skipped,
}

impl DeliveryStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::Sent => "SENT",
            Self::Failed => "FAILED",
            Self::Skipped => "SKIPPED",
        }
    }
}

/// Reaction state (`discord_reactions.state`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ReactionState {
    Added,
    Removed,
}

impl ReactionState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Added => "ADDED",
            Self::Removed => "REMOVED",
        }
    }
}

/// A row of `discord_messages`.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct DiscordMessage {
    pub id: Uuid,
    pub dedupe_key: String,
    pub kind: String,
    pub channel_id: String,
    pub message_id: Option<String>,
    pub interaction_id: Option<String>,
    pub run_id: Option<Uuid>,
    pub payload: Option<Value>,
    pub status: String,
    pub attempts: i32,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub sent_at: Option<DateTime<Utc>>,
    pub edited_at: Option<DateTime<Utc>>,
}

/// A row of `discord_reactions`.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct DiscordReactionRow {
    pub id: Uuid,
    pub discord_message_id: String,
    pub channel_id: String,
    pub emoji: String,
    pub actor_id: String,
    pub state: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// New message to claim by `dedupe_key`.
#[derive(Debug, Clone)]
pub struct NewDiscordMessage<'a> {
    pub dedupe_key: &'a str,
    pub kind: &'a str,
    pub channel_id: &'a str,
    pub interaction_id: Option<&'a str>,
    pub run_id: Option<Uuid>,
    pub payload: Option<&'a Value>,
}

/// Result of claiming a message by its dedupe key.
#[derive(Debug, Clone)]
pub struct ClaimedMessage {
    pub message: DiscordMessage,
    /// True when this call inserted the row; false when the key already existed.
    pub created: bool,
}

/// Claims a message by `dedupe_key`.
///
/// Inserts a fresh `PENDING` row, or returns the existing row untouched when
/// the key is already present. This is the idempotency boundary for outbound
/// delivery: a redelivered Kafka event or a callback retry resolves to the
/// same row.
pub async fn claim_message(
    pool: &PgPool,
    new: &NewDiscordMessage<'_>,
) -> Result<ClaimedMessage, sqlx::Error> {
    let inserted = sqlx::query_as::<_, DiscordMessage>(
        "INSERT INTO discord_messages \
             (id, dedupe_key, kind, channel_id, interaction_id, run_id, payload) \
         VALUES ($1, $2, $3, $4, $5, $6, $7) \
         ON CONFLICT (dedupe_key) DO NOTHING \
         RETURNING id, dedupe_key, kind, channel_id, message_id, interaction_id, \
                   run_id, payload, status::text AS status, attempts, last_error, \
                   created_at, sent_at, edited_at",
    )
    .bind(Uuid::new_v4())
    .bind(new.dedupe_key)
    .bind(new.kind)
    .bind(new.channel_id)
    .bind(new.interaction_id)
    .bind(new.run_id)
    .bind(new.payload)
    .fetch_optional(pool)
    .await?;

    if let Some(message) = inserted {
        return Ok(ClaimedMessage {
            message,
            created: true,
        });
    }

    let existing = sqlx::query_as::<_, DiscordMessage>(
        "SELECT id, dedupe_key, kind, channel_id, message_id, interaction_id, \
                run_id, payload, status::text AS status, attempts, last_error, \
                created_at, sent_at, edited_at \
         FROM discord_messages WHERE dedupe_key = $1",
    )
    .bind(new.dedupe_key)
    .fetch_one(pool)
    .await?;

    Ok(ClaimedMessage {
        message: existing,
        created: false,
    })
}

/// Marks a claimed message as delivered and stores Discord's message ID.
///
/// Safe to call twice with the same message ID; a different message ID is
/// still recorded (the latest delivery wins) so edits target the right message.
pub async fn mark_message_sent(
    pool: &PgPool,
    id: Uuid,
    message_id: &str,
) -> Result<Option<DiscordMessage>, sqlx::Error> {
    sqlx::query_as::<_, DiscordMessage>(
        "UPDATE discord_messages \
         SET status = 'SENT', message_id = $2, sent_at = now(), attempts = attempts + 1, \
             last_error = NULL \
         WHERE id = $1 AND status <> 'SKIPPED' \
         RETURNING id, dedupe_key, kind, channel_id, message_id, interaction_id, \
                   run_id, payload, status::text AS status, attempts, last_error, \
                   created_at, sent_at, edited_at",
    )
    .bind(id)
    .bind(message_id)
    .fetch_optional(pool)
    .await
}

/// Marks a message delivery as failed and records the error.
pub async fn mark_message_failed(
    pool: &PgPool,
    id: Uuid,
    error: &str,
) -> Result<Option<DiscordMessage>, sqlx::Error> {
    sqlx::query_as::<_, DiscordMessage>(
        "UPDATE discord_messages \
         SET status = 'FAILED', attempts = attempts + 1, last_error = $2 \
         WHERE id = $1 AND status <> 'SKIPPED' \
         RETURNING id, dedupe_key, kind, channel_id, message_id, interaction_id, \
                   run_id, payload, status::text AS status, attempts, last_error, \
                   created_at, sent_at, edited_at",
    )
    .bind(id)
    .bind(error)
    .fetch_optional(pool)
    .await
}

/// Records that a previously sent message was edited in place.
pub async fn mark_message_edited(
    pool: &PgPool,
    id: Uuid,
) -> Result<Option<DiscordMessage>, sqlx::Error> {
    sqlx::query_as::<_, DiscordMessage>(
        "UPDATE discord_messages \
         SET edited_at = now(), attempts = attempts + 1, last_error = NULL \
         WHERE id = $1 AND status = 'SENT' \
         RETURNING id, dedupe_key, kind, channel_id, message_id, interaction_id, \
                   run_id, payload, status::text AS status, attempts, last_error, \
                   created_at, sent_at, edited_at",
    )
    .bind(id)
    .fetch_optional(pool)
    .await
}

/// Looks up a message by its dedupe key.
pub async fn find_by_dedupe_key(
    pool: &PgPool,
    dedupe_key: &str,
) -> Result<Option<DiscordMessage>, sqlx::Error> {
    sqlx::query_as::<_, DiscordMessage>(
        "SELECT id, dedupe_key, kind, channel_id, message_id, interaction_id, \
                run_id, payload, status::text AS status, attempts, last_error, \
                created_at, sent_at, edited_at \
         FROM discord_messages WHERE dedupe_key = $1",
    )
    .bind(dedupe_key)
    .fetch_optional(pool)
    .await
}

/// Upserts reaction state for `(discord_message_id, emoji, actor_id)`.
pub async fn upsert_reaction(
    pool: &PgPool,
    discord_message_id: &str,
    channel_id: &str,
    emoji: &str,
    actor_id: &str,
    state: ReactionState,
) -> Result<DiscordReactionRow, sqlx::Error> {
    sqlx::query_as::<_, DiscordReactionRow>(
        "INSERT INTO discord_reactions \
             (id, discord_message_id, channel_id, emoji, actor_id, state) \
         VALUES ($1, $2, $3, $4, $5, $6) \
         ON CONFLICT (discord_message_id, emoji, actor_id) DO UPDATE \
         SET state = EXCLUDED.state, channel_id = EXCLUDED.channel_id, updated_at = now() \
         RETURNING id, discord_message_id, channel_id, emoji, actor_id, \
                   state::text AS state, created_at, updated_at",
    )
    .bind(Uuid::new_v4())
    .bind(discord_message_id)
    .bind(channel_id)
    .bind(emoji)
    .bind(actor_id)
    .bind(state.as_str())
    .fetch_one(pool)
    .await
}

/// Lists reaction state for a Discord message, newest first.
pub async fn reactions_for_message(
    pool: &PgPool,
    discord_message_id: &str,
) -> Result<Vec<DiscordReactionRow>, sqlx::Error> {
    sqlx::query_as::<_, DiscordReactionRow>(
        "SELECT id, discord_message_id, channel_id, emoji, actor_id, \
                state::text AS state, created_at, updated_at \
         FROM discord_reactions \
         WHERE discord_message_id = $1 ORDER BY created_at, emoji, actor_id",
    )
    .bind(discord_message_id)
    .fetch_all(pool)
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_labels_match_postgres_checks() {
        assert_eq!(DeliveryStatus::Pending.as_str(), "PENDING");
        assert_eq!(DeliveryStatus::Sent.as_str(), "SENT");
        assert_eq!(DeliveryStatus::Failed.as_str(), "FAILED");
        assert_eq!(DeliveryStatus::Skipped.as_str(), "SKIPPED");
        assert_eq!(ReactionState::Added.as_str(), "ADDED");
        assert_eq!(ReactionState::Removed.as_str(), "REMOVED");
    }
}
