//! End-to-end Discord delivery tests against a mock Discord REST server and
//! a live PostgreSQL database.
//!
//! Run with:
//!
//! ```bash
//! DATABASE_URL=postgres://postgres:postgres@localhost:5432/photo_archive \
//!   cargo test --test discord_e2e_test -- --ignored --test-threads=1
//! ```

mod common;

use std::sync::{Arc, Mutex};

use axum::{
    Json, Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    routing::{patch, post, put},
};
use photo_archive::config::DiscordConfig;
use photo_archive::discord::repository::{self, ReactionState};
use photo_archive::discord::{
    DiscordOutbound, DiscordRuntime, DiscordSender, OutboundEmbed, OutboundMessage, ReactionRequest,
};
use serde_json::{Value, json};
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Clone, Default)]
struct MockDiscord {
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

async fn spawn_mock_discord(mock: MockDiscord) -> String {
    let app = Router::new()
        .route(
            "/api/v10/channels/{channel_id}/messages",
            post(
                |State(mock): State<MockDiscord>,
                 Path(channel_id): Path<String>,
                 headers: HeaderMap,
                 Json(body): Json<Value>| async move {
                    mock.sends.lock().unwrap().push((headers, body.clone()));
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
                |State(mock): State<MockDiscord>,
                 Path((channel_id, message_id)): Path<(String, String)>,
                 headers: HeaderMap,
                 Json(body): Json<Value>| async move {
                    mock.edits.lock().unwrap().push((headers, body.clone()));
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
                |State(mock): State<MockDiscord>,
                 Path((_channel_id, message_id, emoji)): Path<(String, String, String)>| async move {
                    mock.reactions
                        .lock()
                        .unwrap()
                        .push(("PUT".to_string(), format!("{message_id}:{emoji}")));
                    StatusCode::NO_CONTENT
                },
            )
            .delete(
                |State(mock): State<MockDiscord>,
                 Path((_channel_id, message_id, emoji)): Path<(String, String, String)>| async move {
                    mock.reactions
                        .lock()
                        .unwrap()
                        .push(("DELETE".to_string(), format!("{message_id}:{emoji}")));
                    StatusCode::NO_CONTENT
                },
            ),
        )
        .with_state(mock);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock server");
    let addr = listener.local_addr().expect("local addr");
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("mock server runs");
    });
    format!("http://{addr}")
}

async fn connect() -> PgPool {
    let url =
        std::env::var("DATABASE_URL").expect("DATABASE_URL must be set for Discord e2e tests");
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
async fn deliver_message_is_idempotent_and_edits_on_redelivery() {
    let pool = connect().await;
    let mock = MockDiscord::default();
    let base_url = spawn_mock_discord(mock.clone()).await;
    let sender = DiscordSender::with_base_url("test-token", &base_url);

    let channel_id = "123456789012345678";
    let dedupe_key = format!("e2e-run:{}", Uuid::new_v4());
    let outbound = OutboundMessage::new(&dedupe_key, "run_completed", channel_id)
        .content("Run complete")
        .embed(
            OutboundEmbed::new()
                .title("Dedupe summary")
                .description("42 candidates")
                .color(0x3498db)
                .field("Reclaimable", "1.2 GB", true)
                .footer("photo-archive"),
        );

    let first = sender
        .deliver_message(&pool, &outbound)
        .await
        .expect("first delivery");
    assert_eq!(
        first,
        photo_archive::discord::DeliveryOutcome::Sent {
            message_id: "999000111222333".to_string()
        }
    );

    let row = repository::find_by_dedupe_key(&pool, &dedupe_key)
        .await
        .expect("lookup")
        .expect("message row exists");
    assert_eq!(row.status, "SENT");
    assert_eq!(row.message_id.as_deref(), Some("999000111222333"));
    assert!(row.sent_at.is_some());
    assert_eq!(mock.sends.lock().unwrap().len(), 1);
    assert_eq!(
        mock.sends.lock().unwrap()[0].0["authorization"],
        "Bot test-token"
    );

    // Re-delivering the same logical notification edits the existing message.
    let updated = outbound.clone().content("Run complete (updated)");
    let second = sender
        .deliver_message(&pool, &updated)
        .await
        .expect("second delivery");
    assert_eq!(
        second,
        photo_archive::discord::DeliveryOutcome::Edited {
            message_id: "999000111222333".to_string()
        }
    );
    assert_eq!(mock.sends.lock().unwrap().len(), 1, "no duplicate send");
    assert_eq!(mock.edits.lock().unwrap().len(), 1);
    assert_eq!(
        mock.edits.lock().unwrap()[0].1["content"],
        "Run complete (updated)"
    );

    let row = repository::find_by_dedupe_key(&pool, &dedupe_key)
        .await
        .expect("lookup")
        .expect("message row exists");
    assert!(row.edited_at.is_some());
}

#[tokio::test]
#[ignore = "requires live PostgreSQL via DATABASE_URL"]
async fn reaction_round_trip_updates_state() {
    let pool = connect().await;
    let mock = MockDiscord::default();
    let base_url = spawn_mock_discord(mock.clone()).await;
    let sender = DiscordSender::with_base_url("test-token", &base_url);
    let message_id = format!("999000{:012}", Uuid::new_v4().as_u128() % 1_000_000_000_000);

    let request = ReactionRequest {
        channel_id: "123456789012345678".to_string(),
        message_id: message_id.clone(),
        emoji: "✅".to_string(),
        actor_id: "bot".to_string(),
        state: ReactionState::Added,
    };
    let added = sender
        .apply_reaction(&pool, &request)
        .await
        .expect("add reaction");
    assert_eq!(added.state, "ADDED");

    let removed = sender
        .apply_reaction(
            &pool,
            &ReactionRequest {
                state: ReactionState::Removed,
                ..request
            },
        )
        .await
        .expect("remove reaction");
    assert_eq!(removed.id, added.id);
    assert_eq!(removed.state, "REMOVED");

    let rows = repository::reactions_for_message(&pool, &message_id)
        .await
        .expect("list reactions");
    assert_eq!(rows.len(), 1);

    let calls = mock.reactions.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].0, "PUT");
    assert_eq!(calls[1].0, "DELETE");
}

#[tokio::test]
#[ignore = "requires PostgreSQL via DATABASE_URL and Redis"]
async fn root_event_dispatch_delivers_edits_and_reacts() {
    let pool = connect().await;
    let mock = MockDiscord::default();
    let base_url = spawn_mock_discord(mock.clone()).await;

    let config = DiscordConfig {
        enabled: true,
        bot_token: "test-token".to_string(),
        application_id: "app".to_string(),
        public_key: "key".to_string(),
        guild_id: "guild".to_string(),
        notification_channel_id: "123456789012345678".to_string(),
        allowed_user_ids: vec!["42".to_string()],
        ..DiscordConfig::default()
    };
    assert!(config.validate().is_ok(), "test config must be valid");

    let runtime = DiscordRuntime::new(
        config,
        DiscordSender::with_base_url("test-token", &base_url),
    );
    let mut state = common::create_test_state().await;
    state.postgres = Some(Arc::new(pool.clone()));
    state.install_extension(runtime);
    let server = common::create_test_server(state);

    let channel_id = "123456789012345678";
    let dedupe_key = format!("e2e-http:{}", Uuid::new_v4());
    let work = DiscordOutbound::message(
        OutboundMessage::new(&dedupe_key, "run_completed", channel_id)
            .content("Run complete over KafkaSource"),
    );
    let cloud_event = |id: &str, work: &DiscordOutbound| {
        json!({
            "specversion": "1.0",
            "id": id,
            "type": "com.enchantednatures.photo.discord.outbound",
            "source": "/events/discord/outbound",
            "data": serde_json::to_value(work).expect("serialize work")
        })
    };

    let response = server
        .post("/")
        .content_type("application/json")
        .json(&cloud_event("evt-1", &work))
        .await;
    assert_eq!(response.status_code(), 200);
    let ack: Value = response.json();
    assert_eq!(ack["received"], true);
    assert_eq!(ack["action"], "message");
    assert_eq!(ack["outcome"], "sent");
    assert_eq!(ack["message_id"], "999000111222333");
    assert_eq!(mock.sends.lock().unwrap().len(), 1);

    // Redelivery of the same CloudEvent edits rather than duplicates.
    let mut updated = work.clone();
    if let DiscordOutbound::Message { message } = &mut updated {
        message.content = Some("Run complete (redelivered)".to_string());
    }
    let response = server
        .post("/")
        .content_type("application/json")
        .json(&cloud_event("evt-1", &updated))
        .await;
    assert_eq!(response.status_code(), 200);
    let ack: Value = response.json();
    assert_eq!(ack["outcome"], "edited");
    assert_eq!(ack["message_id"], "999000111222333");
    assert_eq!(mock.sends.lock().unwrap().len(), 1);
    assert_eq!(mock.edits.lock().unwrap().len(), 1);

    // Reaction work arrives through the same shape-based dispatch.
    let reaction = DiscordOutbound::reaction(ReactionRequest {
        channel_id: channel_id.to_string(),
        message_id: "999000111222333".to_string(),
        emoji: "✅".to_string(),
        actor_id: "bot".to_string(),
        state: ReactionState::Added,
    });
    let response = server
        .post("/")
        .content_type("application/json")
        .json(&cloud_event("evt-2", &reaction))
        .await;
    assert_eq!(response.status_code(), 200);
    let ack: Value = response.json();
    assert_eq!(ack["action"], "reaction");
    assert_eq!(ack["outcome"], "reaction_applied");
    assert_eq!(mock.reactions.lock().unwrap().len(), 1);
}

#[tokio::test]
#[ignore = "requires Redis"]
async fn root_event_dispatch_acknowledges_when_discord_disabled() {
    let state = common::create_test_state().await;
    let server = common::create_test_server(state);
    let work = DiscordOutbound::message(
        OutboundMessage::new("disabled-key", "run_completed", "123456789012345678")
            .content("ignored when disabled"),
    );

    let response = server
        .post("/")
        .content_type("application/json")
        .json(&json!({
            "specversion": "1.0",
            "id": "evt-disabled",
            "type": "com.enchantednatures.photo.discord.outbound",
            "source": "/events/discord/outbound",
            "data": serde_json::to_value(&work).expect("serialize work")
        }))
        .await;
    assert_eq!(response.status_code(), 200);
    let ack: Value = response.json();
    assert_eq!(ack["outcome"], "disabled");
    assert!(ack.get("message_id").is_none());
}
