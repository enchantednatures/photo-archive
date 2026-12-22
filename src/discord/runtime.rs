//! App-level Discord runtime, installed on `AppState` as a typed extension.
//!
//! `service-core` owns `AppState` and cannot depend on the application's
//! Discord types, so the service constructs the runtime at startup and installs
//! it with `AppState::install_extension`.

use std::sync::Arc;

use crate::config::DiscordConfig;
use crate::discord::{DiscordError, DiscordSender};

/// Discord configuration plus the Serenity REST sender.
#[derive(Clone)]
pub struct DiscordRuntime {
    pub config: Arc<DiscordConfig>,
    pub sender: Arc<DiscordSender>,
}

impl DiscordRuntime {
    /// Builds the runtime when `discord.enabled` is true; returns `None` when
    /// the integration is disabled so local/dev runs without credentials.
    pub fn from_config(config: &DiscordConfig) -> Result<Option<Self>, DiscordError> {
        if !config.enabled {
            return Ok(None);
        }
        let sender = DiscordSender::from_config(config)?;
        Ok(Some(Self::new(config.clone(), sender)))
    }

    /// Builds a runtime from an explicit sender (used by tests with a mocked
    /// Discord API base URL).
    pub fn new(config: DiscordConfig, sender: DiscordSender) -> Self {
        Self {
            config: Arc::new(config),
            sender: Arc::new(sender),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disabled_config_builds_no_runtime() {
        let config = DiscordConfig::default();
        assert!(
            DiscordRuntime::from_config(&config)
                .expect("disabled is not an error")
                .is_none()
        );
    }

    #[test]
    fn enabled_config_requires_bot_token() {
        let config = DiscordConfig {
            enabled: true,
            ..DiscordConfig::default()
        };
        assert!(DiscordRuntime::from_config(&config).is_err());
    }

    #[test]
    fn enabled_config_builds_runtime() {
        let config = DiscordConfig {
            enabled: true,
            bot_token: "test-token".into(),
            ..DiscordConfig::default()
        };
        assert!(DiscordRuntime::from_config(&config).unwrap().is_some());
    }
}
