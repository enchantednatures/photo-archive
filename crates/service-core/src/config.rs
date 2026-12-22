use figment::{
    Figment,
    providers::{Env, Format, Serialized, Toml},
};
use serde::{Deserialize, Serialize};

#[cfg(feature = "s3")]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct S3Config {
    /// S3-compatible endpoint (required for RustFS/S3-compatible storage)
    pub endpoint: String,
    /// Bucket name
    pub bucket: String,
    /// AWS region (use "us-east-1" for RustFS)
    pub region: String,
    // Credentials via AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY env vars
}

#[cfg(feature = "kafka")]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct KafkaConfig {
    /// Kafka broker URL (e.g., "kafka.kafka.svc.cluster.local:9092")
    /// REQUIRED - must be provided via config file or APP__KAFKA__BROKER_URL
    pub broker_url: String,
    /// Kafka topic name for events
    /// REQUIRED - must be provided via config file or APP__KAFKA__TOPIC
    pub topic: String,
    /// Topic that analysis results are published to. Defaults to `topic` when
    /// unset, which would make the worker re-consume its own output.
    #[serde(default)]
    pub publish_topic: Option<String>,
    /// Dead-letter topic for files that cannot be analysed (corrupt, truncated,
    /// unsupported). Defaults to `topic`'s `-dlq` sibling when unset.
    #[serde(default)]
    pub dlq_topic: Option<String>,
    /// CloudEvents event name/type (e.g., "com.example.service.event.published")
    /// REQUIRED - must be provided via config file or APP__KAFKA__EVENT_NAME
    pub event_name: String,
    /// Compression codec: "snappy", "gzip", "lz4", "zstd", or "none"
    #[serde(default = "default_compression")]
    pub compression: String,
    /// Linger time in milliseconds (batches messages up to this duration)
    #[serde(default = "default_linger_ms")]
    pub linger_ms: u32,
    /// Number of retries for failed sends
    #[serde(default = "default_retries")]
    pub retries: u32,
    /// Request timeout in milliseconds
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u32,
}

#[cfg(feature = "kafka")]
fn default_compression() -> String {
    "snappy".into()
}

#[cfg(feature = "kafka")]
fn default_linger_ms() -> u32 {
    5
}

#[cfg(feature = "kafka")]
fn default_retries() -> u32 {
    3
}

#[cfg(feature = "kafka")]
fn default_timeout_ms() -> u32 {
    10000
}

#[cfg(feature = "postgres")]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PostgresConfig {
    /// libpq-style DSN. Injected at runtime via APP__POSTGRES__URL (defaults: empty string - set in k8s from CNPG secret)
    pub url: String,
    /// Optional host override applied to the parsed DSN: points the pool at
    /// a PgBouncer Pooler service (`APP__POSTGRES__HOST`) instead of the
    /// `<cluster>-rw` service baked into the CNPG-generated `uri` secret.
    #[serde(default)]
    pub host: Option<String>,
    /// Optional database-name override applied to the parsed DSN
    /// (`APP__POSTGRES__DATABASE`). Lets a service target its own database on
    /// the shared cluster while keeping the credentials/DSN from the
    /// `<cluster>-app` secret.
    #[serde(default)]
    pub database: Option<String>,
    /// ssl mode: "disable" | "require" | "verify-ca" | "verify-full"
    #[serde(default = "default_postgres_ssl_mode")]
    pub ssl_mode: String,
    /// Optional path to CA cert (CNPG server CA mounted secret). Empty when ssl_mode = disable/require
    #[serde(default)]
    pub ssl_root_cert_path: Option<String>,
    /// Run embedded sqlx migrations at startup
    #[serde(default = "default_true")]
    pub run_migrations: bool,
    #[serde(default = "default_postgres_max_connections")]
    pub max_connections: u32,
}

#[cfg(feature = "postgres")]
fn default_postgres_ssl_mode() -> String {
    "verify-full".into()
}

#[cfg(feature = "postgres")]
fn default_true() -> bool {
    true
}

#[cfg(feature = "postgres")]
fn default_postgres_max_connections() -> u32 {
    5
}

/// Discord integration configuration.
///
/// Disabled by default. In Kubernetes the secrets are injected through
/// `APP__DISCORD__*` environment variables from the `photo-archive-secrets`
/// Secret; the outbound delivery queue uses Kafka topic `outbound_topic`.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct DiscordConfig {
    /// Master switch. When false, Discord paths stay inert and no secrets are required.
    #[serde(default)]
    pub enabled: bool,
    /// Bot token for Discord REST requests and interaction follow-ups.
    #[serde(default)]
    pub bot_token: String,
    /// Discord application ID.
    #[serde(default)]
    pub application_id: String,
    /// Discord application public key (ed25519) used to verify interactions.
    #[serde(default)]
    pub public_key: String,
    /// Guild where slash commands are registered.
    #[serde(default)]
    pub guild_id: String,
    /// Channel where run summaries and notifications are posted.
    #[serde(default)]
    pub notification_channel_id: String,
    /// Optional channel webhook URL for notification-only deployments.
    #[serde(default)]
    pub webhook_url: Option<String>,
    /// Kafka topic carrying outbound Discord delivery work.
    #[serde(default = "default_discord_outbound_topic")]
    pub outbound_topic: String,
    /// CloudEvent type for outbound Discord work items.
    #[serde(default = "default_discord_event_name")]
    pub event_name: String,
    /// Discord role IDs allowed to run commands and approve actions.
    /// Accepts either a TOML/JSON list or a comma-separated string from the
    /// environment (`APP__DISCORD__ALLOWED_ROLE_IDS=123,456`).
    #[serde(default, deserialize_with = "deserialize_id_list")]
    pub allowed_role_ids: Vec<String>,
    /// Discord user IDs allowed to run commands and approve actions.
    /// Accepts either a TOML/JSON list or a comma-separated string.
    #[serde(default, deserialize_with = "deserialize_id_list")]
    pub allowed_user_ids: Vec<String>,
    /// Window in seconds over which notifications may be batched into a digest.
    #[serde(default = "default_discord_digest_window_secs")]
    pub digest_window_secs: u32,
    /// Maximum number of items folded into one digest message.
    #[serde(default = "default_discord_digest_max_items")]
    pub digest_max_items: u32,
}

fn default_discord_outbound_topic() -> String {
    "discord-outbound".into()
}

fn default_discord_event_name() -> String {
    "com.enchantednatures.photo.discord.outbound".into()
}

fn default_discord_digest_window_secs() -> u32 {
    60
}

fn default_discord_digest_max_items() -> u32 {
    20
}

/// Split a comma-separated environment value into trimmed, non-empty IDs.
pub fn parse_id_list(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(str::to_string)
        .collect()
}

fn deserialize_id_list<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Error as _;

    let value = serde_json::Value::deserialize(deserializer)?;
    match value {
        serde_json::Value::Null => Ok(Vec::new()),
        serde_json::Value::String(raw) => Ok(parse_id_list(&raw)),
        serde_json::Value::Number(number) => Ok(vec![number.to_string()]),
        serde_json::Value::Array(items) => items
            .into_iter()
            .map(|item| match item {
                serde_json::Value::String(text) => Ok(text.trim().to_string()),
                serde_json::Value::Number(number) => Ok(number.to_string()),
                other => Err(D::Error::custom(format!(
                    "discord allowlist entries must be IDs, got {other}"
                ))),
            })
            .filter(|item: &Result<String, D::Error>| match item {
                Ok(text) => !text.is_empty(),
                Err(_) => true,
            })
            .collect(),
        other => Err(D::Error::custom(format!(
            "discord allowlist must be a list or comma-separated string, got {other}"
        ))),
    }
}

impl Default for DiscordConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            bot_token: String::new(),
            application_id: String::new(),
            public_key: String::new(),
            guild_id: String::new(),
            notification_channel_id: String::new(),
            webhook_url: None,
            outbound_topic: default_discord_outbound_topic(),
            event_name: default_discord_event_name(),
            allowed_role_ids: Vec::new(),
            allowed_user_ids: Vec::new(),
            digest_window_secs: default_discord_digest_window_secs(),
            digest_max_items: default_discord_digest_max_items(),
        }
    }
}

impl DiscordConfig {
    /// Validate Discord configuration. Secret-bearing fields are only required
    /// when the integration is enabled, so local/dev stays runnable without it.
    #[allow(clippy::result_large_err)]
    pub fn validate(&self) -> Result<(), figment::Error> {
        if self.outbound_topic.is_empty() {
            return Err(figment::Error::from(
                "discord.outbound_topic must be set (via config file or APP__DISCORD__OUTBOUND_TOPIC)",
            ));
        }
        if self.outbound_topic.contains('.') {
            return Err(figment::Error::from(
                "discord.outbound_topic must not contain dots (Kubernetes object names derive from it)",
            ));
        }
        if self.event_name.is_empty() {
            return Err(figment::Error::from(
                "discord.event_name must be set (via config file or APP__DISCORD__EVENT_NAME)",
            ));
        }
        if !self
            .event_name
            .chars()
            .all(|c| c.is_alphanumeric() || c == '.')
        {
            return Err(figment::Error::from(
                "discord.event_name must contain only alphanumeric characters and dots",
            ));
        }
        if self.digest_max_items == 0 {
            return Err(figment::Error::from(
                "discord.digest_max_items must be greater than zero",
            ));
        }
        if self.digest_window_secs == 0 {
            return Err(figment::Error::from(
                "discord.digest_window_secs must be greater than zero",
            ));
        }
        if !self.enabled {
            return Ok(());
        }

        let required = [
            ("bot_token", &self.bot_token),
            ("application_id", &self.application_id),
            ("public_key", &self.public_key),
            ("guild_id", &self.guild_id),
            ("notification_channel_id", &self.notification_channel_id),
        ];
        for (field, value) in required {
            if value.trim().is_empty() {
                return Err(figment::Error::from(format!(
                    "discord.{field} must be set when discord.enabled is true (APP__DISCORD__{})",
                    field.to_ascii_uppercase()
                )));
            }
        }

        if self.allowed_user_ids.is_empty() && self.allowed_role_ids.is_empty() {
            return Err(figment::Error::from(
                "discord.allowed_user_ids or discord.allowed_role_ids must contain at least one ID when discord.enabled is true",
            ));
        }

        if let Some(webhook) = self.webhook_url.as_deref()
            && !webhook.trim().is_empty()
            && !webhook.starts_with("https://")
        {
            return Err(figment::Error::from(
                "discord.webhook_url must be an https URL when set",
            ));
        }

        Ok(())
    }

    /// Whether a Discord user is allowed to run commands or approve actions.
    pub fn is_authorized(&self, user_id: &str, role_ids: &[String]) -> bool {
        if !self.enabled {
            return false;
        }
        self.allowed_user_ids.iter().any(|id| id == user_id)
            || role_ids
                .iter()
                .any(|role| self.allowed_role_ids.iter().any(|allowed| allowed == role))
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Config {
    pub server: ServerConfig,
    pub redis: RedisConfig,
    pub telemetry: TelemetryConfig,
    #[serde(default)]
    pub discord: DiscordConfig,
    #[cfg(feature = "s3")]
    pub s3: S3Config,
    #[cfg(feature = "kafka")]
    pub kafka: Option<KafkaConfig>,
    #[cfg(feature = "postgres")]
    pub postgres: PostgresConfig,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ServerConfig {
    pub host: String,
    pub port: u16,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RedisConfig {
    /// Redis connection URL
    /// Format: redis://[:password@]host[:port][/db]
    /// MUST be provided via config file or APP__REDIS__URL environment variable
    pub url: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TelemetryConfig {
    /// OTLP endpoint for traces (optional)
    /// If not set, traces will only be logged
    pub otlp_endpoint: Option<String>,
    pub service_name: String,
    pub log_level: String,
    /// Trace sampler: `parentbased_always_on` (default), `parentbased_always_off`,
    /// `always_on`, `always_off`, or `ratio:<0.0-1.0>`.
    #[serde(default = "default_sampler")]
    pub sampler: String,
}

fn default_sampler() -> String {
    "parentbased_always_on".into()
}

impl Default for Config {
    fn default() -> Self {
        Self {
            server: ServerConfig {
                host: "0.0.0.0".into(),
                port: 8080,
            },
            redis: RedisConfig {
                url: "redis://localhost:6379".into(),
            },
            telemetry: TelemetryConfig {
                otlp_endpoint: None,
                service_name: "service".into(),
                log_level: "info".into(),
                sampler: default_sampler(),
            },
            discord: DiscordConfig::default(),
            #[cfg(feature = "s3")]
            s3: S3Config {
                endpoint: "http://localhost:9000".into(),
                bucket: "data".into(),
                region: "us-east-1".into(),
            },
            #[cfg(feature = "kafka")]
            kafka: None,
            #[cfg(feature = "postgres")]
            postgres: PostgresConfig {
                url: String::new(),
                host: None,
                database: None,
                ssl_mode: default_postgres_ssl_mode(),
                ssl_root_cert_path: None,
                run_migrations: true,
                max_connections: default_postgres_max_connections(),
            },
        }
    }
}

impl Config {
    /// Load configuration with the following priority (highest to lowest):
    /// 1. Environment variables (APP__* prefix)
    /// 2. Environment-specific config file (config/{env}.toml)
    /// 3. Default values
    ///
    /// # Example Environment Variables
    /// - APP__SERVER__PORT=9000
    /// - APP__REDIS__URL=redis://:password@host:6379/0
    /// - APP__TELEMETRY__OTLP_ENDPOINT=http://otel-collector:4317
    /// - APP__KAFKA__BROKER_URL=kafka.kafka.svc.cluster.local:9092
    /// - APP__KAFKA__TOPIC=events
    /// - APP__KAFKA__EVENT_NAME=com.example.service.event.published
    /// - APP__POSTGRES__URL=postgres://user:password@host:5432/dbname
    /// - APP__POSTGRES__DATABASE=my_service
    #[allow(clippy::result_large_err)]
    pub fn load() -> Result<Self, figment::Error> {
        let env = std::env::var("APP_ENV").unwrap_or_else(|_| "development".into());

        let config: Config = Figment::new()
            // 1. Start with defaults
            .merge(Serialized::defaults(Config::default()))
            // 2. Merge the layered TOML files. No `.nested()`: with it, figment
            //    treats each top-level `[section]` table as an alternate
            //    PROFILE and drops the values entirely; without it the file's
            //    top-level tables map onto Config's fields directly.
            .merge(Toml::file("config/default.toml"))
            .merge(Toml::file(format!("config/{}.toml", env)))
            // 3. Override with environment variables (highest priority)
            // APP__SERVER__PORT=9000 -> server.port = 9000
            .merge(Env::prefixed("APP__").split("__"))
            .extract()?;

        // Early validation: ensure critical values are present
        config.validate()?;

        Ok(config)
    }

    /// Validate configuration
    /// Fails fast if required values are missing or invalid
    #[allow(clippy::result_large_err)]
    fn validate(&self) -> Result<(), figment::Error> {
        if self.redis.url.is_empty() {
            return Err(figment::Error::from(
                "redis.url must be set (via config file or APP__REDIS__URL)",
            ));
        }

        if self.server.port == 0 {
            return Err(figment::Error::from("server.port must be non-zero"));
        }

        self.discord.validate()?;

        // Discord's outbound work queue must never alias a topic this service
        // consumes or publishes pipeline events to.
        #[cfg(feature = "kafka")]
        if let Some(kafka) = &self.kafka {
            let discord_topic = self.discord.outbound_topic.as_str();
            if discord_topic == kafka.topic
                || discord_topic == kafka.effective_publish_topic()
                || discord_topic == kafka.effective_dlq_topic()
            {
                return Err(figment::Error::from(
                    "discord.outbound_topic must differ from kafka.topic, kafka.publish_topic, and kafka.dlq_topic",
                ));
            }
        }

        #[cfg(feature = "s3")]
        {
            if self.s3.endpoint.is_empty() {
                return Err(figment::Error::from(
                    "s3.endpoint must be set (via config file or APP__S3__ENDPOINT)",
                ));
            }

            if self.s3.bucket.is_empty() {
                return Err(figment::Error::from(
                    "s3.bucket must be set (via config file or APP__S3__BUCKET)",
                ));
            }
        }

        #[cfg(feature = "kafka")]
        if let Some(kafka) = &self.kafka {
            kafka.validate()?;
        }

        #[cfg(feature = "postgres")]
        self.postgres.validate()?;

        Ok(())
    }
}

#[cfg(feature = "kafka")]
impl KafkaConfig {
    /// Validate Kafka configuration
    /// Ensures required fields are non-empty and optional fields are within valid ranges
    #[allow(clippy::result_large_err)]
    pub fn validate(&self) -> Result<(), figment::Error> {
        if self.broker_url.is_empty() {
            return Err(figment::Error::from(
                "kafka.broker_url must be set (via config file or APP__KAFKA__BROKER_URL)",
            ));
        }

        if self.topic.is_empty() {
            return Err(figment::Error::from(
                "kafka.topic must be set (via config file or APP__KAFKA__TOPIC)",
            ));
        }

        // A service that publishes to the topic it consumes feeds its own
        // output back into its input. This is always a bug, never a choice.
        if !self.has_distinct_publish_topic() {
            return Err(figment::Error::from(
                "kafka.publish_topic must differ from kafka.topic \
                 (set APP__KAFKA__PUBLISH_TOPIC to a separate topic)",
            ));
        }

        if let Some(dlq) = self.dlq_topic.as_deref()
            && (dlq == self.topic || dlq == self.effective_publish_topic())
        {
            return Err(figment::Error::from(
                "kafka.dlq_topic must differ from kafka.topic and kafka.publish_topic",
            ));
        }

        if self.event_name.is_empty() {
            return Err(figment::Error::from(
                "kafka.event_name must be set (via config file or APP__KAFKA__EVENT_NAME)",
            ));
        }

        // Validate compression codec
        match self.compression.as_str() {
            "snappy" | "gzip" | "lz4" | "zstd" | "none" => {}
            _ => {
                return Err(figment::Error::from(
                    "kafka.compression must be one of: snappy, gzip, lz4, zstd, none",
                ));
            }
        }

        // Validate linger_ms range (0-60000 ms = 0-60 seconds)
        if self.linger_ms > 60000 {
            return Err(figment::Error::from("kafka.linger_ms must be <= 60000"));
        }

        // Validate timeout_ms range (1000-300000 ms = 1-300 seconds)
        if !(1000..=300000).contains(&self.timeout_ms) {
            return Err(figment::Error::from(
                "kafka.timeout_ms must be between 1000 and 300000",
            ));
        }

        // Validate event_name format (should match CloudEvents type field conventions)
        // Format: reverse-domain notation, alphanumeric and dots only
        if !self
            .event_name
            .chars()
            .all(|c| c.is_alphanumeric() || c == '.')
        {
            return Err(figment::Error::from(
                "kafka.event_name must contain only alphanumeric characters and dots (e.g., 'com.example.service.event')",
            ));
        }

        Ok(())
    }
}

#[cfg(feature = "kafka")]
impl KafkaConfig {
    /// Topic that analysis/normal results are published to.
    ///
    /// Falls back to `topic` only when unset; a fallback equal to the consumed
    /// topic is rejected by [`KafkaConfig::validate`] because it makes the
    /// service its own producer and consumer.
    pub fn effective_publish_topic(&self) -> &str {
        self.publish_topic.as_deref().unwrap_or(&self.topic)
    }

    /// Topic that undecodable inputs are routed to.
    pub fn effective_dlq_topic(&self) -> String {
        self.dlq_topic
            .clone()
            .unwrap_or_else(|| format!("{}-dlq", self.topic))
    }

    /// True when the publish topic is distinct from the consumed topic.
    pub fn has_distinct_publish_topic(&self) -> bool {
        self.effective_publish_topic() != self.topic
    }
}

#[cfg(feature = "postgres")]
impl PostgresConfig {
    /// Validate PostgreSQL configuration
    /// Ensures the DSN parses (when non-empty) and ssl_mode is a known value
    #[allow(clippy::result_large_err)]
    pub fn validate(&self) -> Result<(), figment::Error> {
        if !self.url.is_empty() {
            self.url
                .parse::<sqlx::postgres::PgConnectOptions>()
                .map_err(|e| {
                    figment::Error::from(format!("postgres.url is not a valid libpq DSN: {e}"))
                })?;
        }

        match self.ssl_mode.as_str() {
            "disable" | "require" | "verify-ca" | "verify-full" => {}
            _ => {
                return Err(figment::Error::from(
                    "postgres.ssl_mode must be one of: disable, require, verify-ca, verify-full",
                ));
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = Config::default();
        assert_eq!(config.server.port, 8080);
        assert_eq!(config.server.host, "0.0.0.0");
    }

    #[test]
    fn test_validation_fails_on_empty_redis_url() {
        let mut config = Config::default();
        config.redis.url = String::new();
        assert!(config.validate().is_err());
    }

    #[cfg(feature = "postgres")]
    #[test]
    #[allow(clippy::result_large_err)]
    fn test_toml_layering_loads_postgres_defaults() {
        // Asserts the loader actually merges the env-specific file (the
        // figment .nested() regression dropped all TOML sections because
        // they were treated as figment profiles). No `Env` provider here, so
        // ambient/parallel-test env leakage can't affect the assertions.
        figment::Jail::expect_with(|jail| {
            jail.create_dir("config")?;
            jail.create_file(
                "config/default.toml",
                r#"
[postgres]
ssl_mode = "verify-full"
ssl_root_cert_path = "/etc/secrets/pg-ca/ca.crt"
run_migrations = true
max_connections = 5
"#,
            )?;
            jail.create_file(
                "config/development.toml",
                r#"
[postgres]
ssl_mode = "require"
"#,
            )?;

            let cfg: Config = Figment::new()
                .merge(Serialized::defaults(Config::default()))
                .merge(Toml::file("config/default.toml"))
                .merge(Toml::file("config/development.toml"))
                .extract()
                .expect("layered config should load cleanly");

            assert_eq!(cfg.postgres.ssl_mode, "require");
            assert_eq!(
                cfg.postgres.ssl_root_cert_path.as_deref(),
                Some("/etc/secrets/pg-ca/ca.crt")
            );
            assert!(cfg.postgres.run_migrations);
            assert_eq!(cfg.postgres.max_connections, 5);
            Ok(())
        });
    }

    #[cfg(feature = "postgres")]
    #[test]
    #[allow(clippy::result_large_err)]
    fn test_postgres_config_env_mapping() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "APP__POSTGRES__URL",
                "postgres://user:secret@localhost:5432/testdb",
            );
            jail.set_env("APP__POSTGRES__DATABASE", "service_db");
            jail.set_env("APP__POSTGRES__SSL_MODE", "require");
            jail.set_env("APP__POSTGRES__SSL_ROOT_CERT_PATH", "/tmp/ca.crt");
            jail.set_env("APP__POSTGRES__RUN_MIGRATIONS", "false");
            jail.set_env("APP__POSTGRES__MAX_CONNECTIONS", "10");

            let config: Config = Figment::new()
                .merge(Serialized::defaults(Config::default()))
                .merge(Env::prefixed("APP__").split("__"))
                .extract()?;

            assert_eq!(
                config.postgres.url,
                "postgres://user:secret@localhost:5432/testdb"
            );
            assert_eq!(config.postgres.database.as_deref(), Some("service_db"));
            assert_eq!(config.postgres.ssl_mode, "require");
            assert_eq!(
                config.postgres.ssl_root_cert_path.as_deref(),
                Some("/tmp/ca.crt")
            );
            assert!(!config.postgres.run_migrations);
            assert_eq!(config.postgres.max_connections, 10);

            Ok(())
        });
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn test_postgres_validation_allows_empty_url() {
        let config = Config::default();
        assert!(config.postgres.url.is_empty());
        assert!(config.validate().is_ok());
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn test_postgres_validation_fails_on_invalid_url() {
        let mut config = Config::default();
        config.postgres.url = "not a valid dsn".into();
        assert!(config.validate().is_err());
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn test_postgres_validation_fails_on_invalid_ssl_mode() {
        let mut config = Config::default();
        config.postgres.ssl_mode = "bogus".into();
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_discord_disabled_by_default() {
        let config = Config::default();
        assert!(!config.discord.enabled);
        assert_eq!(config.discord.outbound_topic, "discord-outbound");
        assert_eq!(config.discord.digest_max_items, 20);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_discord_enabled_requires_secrets_and_allowlist() {
        let mut config = Config::default();
        config.discord.enabled = true;
        assert!(
            config.validate().is_err(),
            "enabling discord without credentials must fail"
        );

        config.discord.bot_token = "token".into();
        config.discord.application_id = "app".into();
        config.discord.public_key = "key".into();
        config.discord.guild_id = "guild".into();
        config.discord.notification_channel_id = "channel".into();
        assert!(config.validate().is_err(), "allowlist must be required");

        config.discord.allowed_user_ids = vec!["42".into()];
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_discord_topic_validation() {
        let mut config = Config::default();
        config.discord.outbound_topic = "discord.outbound".into();
        assert!(config.validate().is_err());

        config.discord.outbound_topic = String::new();
        assert!(config.validate().is_err());

        config.discord.outbound_topic = "discord-outbound".into();
        config.discord.digest_max_items = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_discord_webhook_must_be_https_when_set() {
        let mut config = Config::default();
        config.discord.enabled = true;
        config.discord.bot_token = "token".into();
        config.discord.application_id = "app".into();
        config.discord.public_key = "key".into();
        config.discord.guild_id = "guild".into();
        config.discord.notification_channel_id = "channel".into();
        config.discord.allowed_role_ids = vec!["7".into()];
        config.discord.webhook_url = Some("http://discord.com/api/webhooks/x".into());
        assert!(config.validate().is_err());

        config.discord.webhook_url = Some("https://discord.com/api/webhooks/x".into());
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_parse_id_list_handles_commas_and_whitespace() {
        assert_eq!(parse_id_list("123, 456,,"), vec!["123", "456"]);
        assert!(parse_id_list("  ").is_empty());
    }

    #[test]
    fn test_discord_authorization() {
        let mut config = DiscordConfig::default();
        assert!(!config.is_authorized("1", &["2".into()]));

        config.enabled = true;
        config.allowed_user_ids = vec!["1".into()];
        config.allowed_role_ids = vec!["2".into()];
        assert!(config.is_authorized("1", &[]));
        assert!(config.is_authorized("9", &["2".into()]));
        assert!(!config.is_authorized("9", &["3".into()]));
    }

    #[test]
    #[allow(clippy::result_large_err)]
    fn test_discord_event_name_defaults_and_validates() {
        let config = Config::default();
        assert_eq!(
            config.discord.event_name,
            "com.enchantednatures.photo.discord.outbound"
        );
        assert!(config.discord.validate().is_ok());

        let bad = DiscordConfig {
            event_name: "has space".into(),
            ..DiscordConfig::default()
        };
        assert!(bad.validate().is_err());

        let bad = DiscordConfig {
            event_name: String::new(),
            ..DiscordConfig::default()
        };
        assert!(bad.validate().is_err());
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn test_discord_outbound_topic_must_not_alias_kafka_topics() {
        let mut config = Config {
            kafka: Some(KafkaConfig {
                broker_url: "kafka:9092".into(),
                topic: "image-ingest".into(),
                publish_topic: Some("image-analyzed".into()),
                dlq_topic: Some("image-ingest-dlq".into()),
                event_name: "com.example.event".into(),
                compression: "snappy".into(),
                linger_ms: 5,
                retries: 3,
                timeout_ms: 5000,
            }),
            ..Config::default()
        };
        config.discord.outbound_topic = "discord-outbound".into();
        assert!(config.validate().is_ok());

        for alias in ["image-ingest", "image-analyzed", "image-ingest-dlq"] {
            config.discord.outbound_topic = alias.into();
            assert!(
                config.validate().is_err(),
                "discord.outbound_topic={alias} must be rejected"
            );
        }
    }

    #[test]
    #[allow(clippy::result_large_err)]
    fn test_discord_env_mapping() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("APP__DISCORD__ENABLED", "true");
            jail.set_env("APP__DISCORD__BOT_TOKEN", "token");
            jail.set_env("APP__DISCORD__APPLICATION_ID", "app");
            jail.set_env("APP__DISCORD__PUBLIC_KEY", "key");
            jail.set_env("APP__DISCORD__GUILD_ID", "guild");
            jail.set_env("APP__DISCORD__NOTIFICATION_CHANNEL_ID", "channel");
            jail.set_env("APP__DISCORD__ALLOWED_USER_IDS", "123, 456");
            jail.set_env("APP__DISCORD__ALLOWED_ROLE_IDS", "789");

            let config: Config = Figment::new()
                .merge(Serialized::defaults(Config::default()))
                .merge(Env::prefixed("APP__").split("__"))
                .extract()?;

            assert!(config.discord.enabled);
            assert_eq!(config.discord.bot_token, "token");
            assert_eq!(config.discord.allowed_user_ids, vec!["123", "456"]);
            assert_eq!(config.discord.allowed_role_ids, vec!["789"]);
            assert!(config.discord.is_authorized("456", &[]));
            assert!(config.discord.validate().is_ok());
            Ok(())
        });
    }
}
