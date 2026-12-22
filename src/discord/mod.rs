//! Discord integration domain.
//!
//! * [`model`] — outbound message/reaction contracts.
//! * [`repository`] — PostgreSQL state for outbound messages and reactions.
//! * [`sender`] — Serenity HTTP client for messages, edits, and reactions.

pub mod model;
pub mod repository;
pub mod sender;

pub use model::{OutboundEmbed, OutboundEmbedField, OutboundMessage, ReactionRequest};
pub use sender::{DeliveryOutcome, DiscordError, DiscordSender};
