//! Discord integration domain.
//!
//! * [`model`] — outbound message/reaction contracts.
//! * [`queue`] — CloudEvent publishing to `discord-outbound`.
//! * [`repository`] — PostgreSQL state for outbound messages and reactions.
//! * [`runtime`] — app-level runtime installed on `AppState`.
//! * [`sender`] — Serenity HTTP client for messages, edits, and reactions.

pub mod model;
pub mod queue;
pub mod repository;
pub mod runtime;
pub mod sender;

pub use model::{
    DiscordOutbound, OutboundEmbed, OutboundEmbedField, OutboundMessage, ReactionRequest,
};
pub use queue::{OUTBOUND_EVENT_SOURCE, outbound_event, publish_outbound};
pub use runtime::DiscordRuntime;
pub use sender::{DeliveryOutcome, DiscordError, DiscordSender};
