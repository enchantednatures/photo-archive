use metrics_exporter_prometheus::PrometheusHandle;
#[cfg(feature = "s3")]
use opendal::Operator;
use redis::aio::MultiplexedConnection;
use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

#[cfg(feature = "kafka")]
use crate::kafka::KafkaPublisher;

/// Type-erased application extensions stored on [`AppState`].
///
/// Shared crates cannot depend on service-specific types (for example the
/// Discord runtime in the application crate). The service installs such a
/// singleton once at startup and handlers retrieve it by type.
#[derive(Clone, Default)]
pub struct AppExtensions {
    inner: Arc<RwLock<HashMap<TypeId, Arc<dyn Any + Send + Sync>>>>,
}

impl AppExtensions {
    /// Store (or replace) a value by its concrete type.
    pub fn insert<T: Any + Send + Sync>(&self, value: T) {
        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.insert(TypeId::of::<T>(), Arc::new(value));
    }

    /// Retrieve the installed value for `T`, if any.
    pub fn get<T: Any + Send + Sync>(&self) -> Option<Arc<T>> {
        let guard = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard
            .get(&TypeId::of::<T>())
            .and_then(|value| Arc::clone(value).downcast::<T>().ok())
    }

    /// Whether a value of type `T` is installed.
    pub fn contains<T: Any + Send + Sync>(&self) -> bool {
        self.inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains_key(&TypeId::of::<T>())
    }
}

/// Application state shared across all handlers
/// Uses dependency injection pattern - accepts pre-configured dependencies
#[derive(Clone)]
pub struct AppState {
    /// Redis multiplexed connection - supports Clone and handles concurrency internally
    /// No need for Arc<RwLock<>> - MultiplexedConnection is already designed for this
    pub redis: MultiplexedConnection,
    #[cfg(feature = "s3")]
    /// S3-compatible storage operator (RustFS/S3 via OpenDAL)
    pub storage: Operator,
    #[cfg(feature = "s3")]
    /// Bucket the storage operator is bound to. OpenDAL's `Operator` does not
    /// expose its root, so handlers that need to name the bucket (event
    /// payloads, deterministic ids) read it here instead of the environment.
    pub s3_bucket: String,
    #[cfg(feature = "kafka")]
    /// Kafka publisher for event publishing
    pub kafka_publisher: Option<Arc<KafkaPublisher>>,
    #[cfg(feature = "postgres")]
    /// PostgreSQL connection pool (sqlx PgPool)
    pub postgres: Option<Arc<sqlx::PgPool>>,
    /// Prometheus metrics handle for /metrics endpoint
    pub metrics_handle: PrometheusHandle,
    /// Service-specific type-erased runtime extensions.
    pub extensions: AppExtensions,
}

/// Feature-stable builder for [`AppState`].
///
/// Unlike [`AppState::new`], whose parameter list follows this crate's feature
/// flags, the builder keeps the same call shape in every feature combination.
/// Generated test helpers use it so a workspace-wide `--all-features` build
/// compiles an app whose own feature set omits some service-core features.
pub struct AppStateBuilder {
    redis: MultiplexedConnection,
    #[cfg(feature = "s3")]
    storage: Option<Operator>,
    #[cfg(feature = "s3")]
    s3_bucket: Option<String>,
    #[cfg(feature = "kafka")]
    kafka_publisher: Option<Arc<KafkaPublisher>>,
    #[cfg(feature = "postgres")]
    postgres: Option<sqlx::PgPool>,
    metrics_handle: PrometheusHandle,
}

impl AppStateBuilder {
    /// Attach a storage operator (the `s3` feature).
    #[cfg(feature = "s3")]
    pub fn storage(mut self, storage: Operator) -> Self {
        self.storage = Some(storage);
        self
    }

    /// Attach the bucket name the storage operator is bound to.
    #[cfg(feature = "s3")]
    pub fn s3_bucket(mut self, bucket: impl Into<String>) -> Self {
        self.s3_bucket = Some(bucket.into());
        self
    }

    /// Attach an optional Kafka publisher (the `kafka` feature).
    #[cfg(feature = "kafka")]
    pub fn kafka_publisher(mut self, publisher: Option<Arc<KafkaPublisher>>) -> Self {
        self.kafka_publisher = publisher;
        self
    }

    /// Attach an optional PostgreSQL pool (the `postgres` feature).
    #[cfg(feature = "postgres")]
    pub fn postgres(mut self, pool: Option<sqlx::PgPool>) -> Self {
        self.postgres = pool;
        self
    }

    /// Finish the state. When `s3` is enabled but no operator was supplied,
    /// an in-memory operator keeps feature-unified builds usable.
    pub fn build(self) -> anyhow::Result<AppState> {
        #[cfg(feature = "s3")]
        let storage = match self.storage {
            Some(storage) => storage,
            None => Operator::new(opendal::services::Memory::default())?,
        };

        Ok(AppState {
            redis: self.redis,
            #[cfg(feature = "s3")]
            storage,
            #[cfg(feature = "s3")]
            s3_bucket: self.s3_bucket.unwrap_or_default(),
            #[cfg(feature = "kafka")]
            kafka_publisher: self.kafka_publisher,
            #[cfg(feature = "postgres")]
            postgres: self.postgres.map(Arc::new),
            metrics_handle: self.metrics_handle,
            extensions: AppExtensions::default(),
        })
    }
}

impl AppState {
    /// Start a feature-stable [`AppStateBuilder`].
    pub fn builder(
        redis: MultiplexedConnection,
        metrics_handle: PrometheusHandle,
    ) -> AppStateBuilder {
        AppStateBuilder {
            redis,
            #[cfg(feature = "s3")]
            storage: None,
            #[cfg(feature = "s3")]
            s3_bucket: None,
            #[cfg(feature = "kafka")]
            kafka_publisher: None,
            #[cfg(feature = "postgres")]
            postgres: None,
            metrics_handle,
        }
    }

    /// Create new AppState with dependency injection.
    ///
    /// The parameter list grows only with the crate features that are enabled:
    /// `s3` adds the storage operator, `kafka` the optional publisher, and
    /// `postgres` the optional pool.
    ///
    /// # Example
    /// ```ignore
    /// use redis::Client;
    /// use service_core::state::AppState;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn std::error::Error>> {
    ///     let client = Client::open("redis://localhost:6379")?;
    ///     let conn = client.get_multiplexed_async_connection().await?;
    ///     let metrics_handle = service_core::observability::init_metrics("my-service")?;
    ///     let state = AppState::new(conn, metrics_handle);
    ///     Ok(())
    /// }
    /// ```
    pub fn new(
        redis: MultiplexedConnection,
        #[cfg(feature = "s3")] storage: Operator,
        #[cfg(feature = "s3")] s3_bucket: String,
        #[cfg(feature = "kafka")] kafka_publisher: Option<Arc<KafkaPublisher>>,
        #[cfg(feature = "postgres")] pool: Option<sqlx::PgPool>,
        metrics_handle: PrometheusHandle,
    ) -> Self {
        Self {
            redis,
            #[cfg(feature = "s3")]
            storage,
            #[cfg(feature = "s3")]
            s3_bucket,
            #[cfg(feature = "kafka")]
            kafka_publisher,
            #[cfg(feature = "postgres")]
            postgres: pool.map(Arc::new),
            metrics_handle,
            extensions: AppExtensions::default(),
        }
    }

    /// Install a service-specific runtime singleton (accessible on all clones).
    pub fn install_extension<T: Any + Send + Sync>(&self, value: T) {
        self.extensions.insert(value);
    }

    /// Fetch a previously installed runtime singleton by type.
    pub fn extension<T: Any + Send + Sync>(&self) -> Option<Arc<T>> {
        self.extensions.get::<T>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq)]
    struct Marker(&'static str);

    #[test]
    fn extensions_are_typed_and_shared_across_clones() {
        let extensions = AppExtensions::default();
        assert!(!extensions.contains::<Marker>());
        assert!(extensions.get::<Marker>().is_none());

        extensions.insert(Marker("value"));
        let clone = extensions.clone();
        assert!(clone.contains::<Marker>());
        assert_eq!(clone.get::<Marker>().as_deref(), Some(&Marker("value")));

        extensions.insert(Marker("replaced"));
        assert_eq!(clone.get::<Marker>().as_deref(), Some(&Marker("replaced")));
    }
}
