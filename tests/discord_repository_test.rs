//! PostgreSQL integration tests for the Discord persistence layer.
//!
//! Requires a live PostgreSQL database and `DATABASE_URL`:
//!
//! ```bash
//! DATABASE_URL=postgres://postgres@localhost:55432/photo_archive \
//!   cargo test --test discord_repository_test -- --ignored --test-threads=1
//! ```
//!
//! The migration `0003_discord.sql` is applied by the test using the embedded
//! migrator, matching startup behavior.

use photo_archive::discord::repository::{self, DeliveryStatus, NewDiscordMessage, ReactionState};
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

async fn connect() -> PgPool {
    let url = std::env::var("DATABASE_URL")
        .expect("DATABASE_URL must be set for Discord persistence tests");
    let pool = PgPool::connect(&url)
        .await
        .expect("failed to connect to PostgreSQL");
    sqlx::migrate!()
        .run(&pool)
        .await
        .expect("failed to run migrations");
    pool
}

#[tokio::test]
#[ignore = "requires live PostgreSQL via DATABASE_URL"]
async fn claim_message_is_idempotent_by_dedupe_key() {
    let pool = connect().await;
    let key = format!("itest-{}", Uuid::new_v4());
    let payload = json!({"content": "hello"});
    let new = NewDiscordMessage {
        dedupe_key: &key,
        kind: "run_completed",
        channel_id: "1234567890",
        interaction_id: Some("interaction-1"),
        run_id: Some(Uuid::new_v4()),
        payload: Some(&payload),
    };

    let first = repository::claim_message(&pool, &new)
        .await
        .expect("claim first");
    assert!(first.created, "first claim should insert the row");
    assert_eq!(first.message.status, DeliveryStatus::Pending.as_str());
    assert_eq!(first.message.kind, "run_completed");
    assert_eq!(first.message.payload.as_ref(), Some(&payload));
    assert!(first.message.message_id.is_none());

    let second = repository::claim_message(&pool, &new)
        .await
        .expect("claim second");
    assert!(!second.created, "duplicate key must not insert");
    assert_eq!(second.message.id, first.message.id);

    let found = repository::find_by_dedupe_key(&pool, &key)
        .await
        .expect("lookup")
        .expect("row exists");
    assert_eq!(found.id, first.message.id);
}

#[tokio::test]
#[ignore = "requires live PostgreSQL via DATABASE_URL"]
async fn message_delivery_lifecycle_is_recorded() {
    let pool = connect().await;
    let key = format!("itest-{}", Uuid::new_v4());
    let claimed = repository::claim_message(
        &pool,
        &NewDiscordMessage {
            dedupe_key: &key,
            kind: "run_completed",
            channel_id: "1234567890",
            interaction_id: None,
            run_id: None,
            payload: None,
        },
    )
    .await
    .expect("claim");
    let id = claimed.message.id;

    let sent = repository::mark_message_sent(&pool, id, "987654321")
        .await
        .expect("mark sent")
        .expect("row updated");
    assert_eq!(sent.status, DeliveryStatus::Sent.as_str());
    assert_eq!(sent.message_id.as_deref(), Some("987654321"));
    assert!(sent.sent_at.is_some());
    assert_eq!(sent.attempts, 1);

    let edited = repository::mark_message_edited(&pool, id)
        .await
        .expect("mark edited")
        .expect("row updated");
    assert!(edited.edited_at.is_some());

    // A failed delivery records the error and increments attempts.
    let failed_key = format!("itest-{}", Uuid::new_v4());
    let failed_row = repository::claim_message(
        &pool,
        &NewDiscordMessage {
            dedupe_key: &failed_key,
            kind: "run_failed",
            channel_id: "1234567890",
            interaction_id: None,
            run_id: None,
            payload: None,
        },
    )
    .await
    .expect("claim failed row");
    let failed = repository::mark_message_failed(&pool, failed_row.message.id, "discord 500")
        .await
        .expect("mark failed")
        .expect("row updated");
    assert_eq!(failed.status, DeliveryStatus::Failed.as_str());
    assert_eq!(failed.last_error.as_deref(), Some("discord 500"));
    assert_eq!(failed.attempts, 1);

    assert!(
        repository::mark_message_sent(&pool, Uuid::new_v4(), "1")
            .await
            .expect("unknown id is not an error")
            .is_none()
    );
}

#[tokio::test]
#[ignore = "requires live PostgreSQL via DATABASE_URL"]
async fn reactions_upsert_latest_state_per_message_emoji_actor() {
    let pool = connect().await;
    let message_id = format!("msg-{}", Uuid::new_v4());
    let channel_id = "1234567890";

    let added = repository::upsert_reaction(
        &pool,
        &message_id,
        channel_id,
        "✅",
        "bot",
        ReactionState::Added,
    )
    .await
    .expect("upsert added");
    assert_eq!(added.state, ReactionState::Added.as_str());

    let removed = repository::upsert_reaction(
        &pool,
        &message_id,
        channel_id,
        "✅",
        "bot",
        ReactionState::Removed,
    )
    .await
    .expect("upsert removed");
    assert_eq!(removed.id, added.id, "upsert updates the existing row");
    assert_eq!(removed.state, ReactionState::Removed.as_str());

    // A different actor is a distinct row.
    repository::upsert_reaction(
        &pool,
        &message_id,
        channel_id,
        "✅",
        "user-1",
        ReactionState::Added,
    )
    .await
    .expect("second actor");

    let rows = repository::reactions_for_message(&pool, &message_id)
        .await
        .expect("list reactions");
    assert_eq!(rows.len(), 2);
}
