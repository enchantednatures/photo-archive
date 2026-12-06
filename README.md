# photo-archive

A production-ready Rust microservice for Knative Serverless and FluxCD GitOps, with S3-compatible object storage, Apache Kafka event integration.

## Features
- 🚀 **Knative Serverless**: Auto-scaling HTTP service with CloudEvents support
- 📦 **S3-Compatible Storage**: Object storage through the Ceph RGW bucket provisioner (RustFS locally)
- 📨 **Kafka Event Source**: Knative KafkaSource for consuming Kafka events
- 🔁 **Topic-Per-Source Pattern**: One KafkaSource per topic for independent scaling
- ⚰️ **Dead Letter Queue**: Automatic DLQ handling for failed events
- 🐉 **Managed Kafka**: Chart-rendered Redpanda cluster, Knative Kafka Broker, and Trigger
- 🪣 **Bucket Notifications**: Ceph RGW object events published to Kafka and routed to the app
- 📤 **Kafka Event Publishing**: Non-blocking event publishing from HTTP handlers
- 🔄 **CloudEvents Standard**: Full CloudEvents 1.0 support via the `axum-cloudevents` crate from your private Kellnr registry
- 📊 **Publisher Metrics**: Prometheus metrics for event publishing
- 🐘 **PostgreSQL**: CloudNativePG cluster with TLS, PgBouncer pooling, and Barman backups
- ⏰ **Scheduled Work**: Knative PingSource sends a fixed CloudEvent on a cron schedule
- 🔍 **Observability**: OpenTelemetry instrumentation with Jaeger and Prometheus
- 📈 **Grafana Dashboard**: A feature-aware dashboard provisioned through a labeled ConfigMap
- 🔄 **GitOps Ready**: FluxCD manifests for automated deployments
- 🩺 **Post-Deploy Smoke Tests**: CI verifies the live revision and endpoints after merge
- 🧪 **Tested**: Unit, contract, and integration tests wired into CI
- 📝 **Type-Safe**: Rust 2024 edition with strict compiler checks
- ⚡ **Fast**: Built on the Tokio async runtime

## Requirements

| Tool | Version | Needed for |
|------|---------|------------|
| Rust | 1.94+ (toolchain pinned in `rust-toolchain.toml`) | build, test |
| Docker | 24+ | image builds, local Kind cluster |
| kind | 0.20+ | `make local-up` |
| kubectl | 1.28+ | local cluster, deployments |
| helm | 3.14+ | chart rendering |
| kustomize | 5.4+ | overlay rendering |
| Flux CLI | 2.3+ | `make bootstrap` / `make deploy` (real clusters) |
| Kellnr access | — | `axum-cloudevents` dependency (see `docs/CRATES.md`) |

> `axum-cloudevents` is fetched from the private Kellnr registry. Authenticate
> once with `cargo login --registry kellnr` or set
> `CARGO_REGISTRIES_KELLNR_TOKEN`. CI uses the `KELLNR_TOKEN` repository secret;
> set it before the first pipeline run with `make ci-secrets` (it reads the
> local Cargo token and calls `gh secret set`). `make deploy` also runs the
> helper best-effort before pushing.

Knative Serving 1.12+ is required for the default Knative workload. Deployment
mode does not need Knative.

## Local Development (Kind)

The local environment is a Kind cluster with a local container registry,
Knative Serving, Redis, RustFS, CloudNativePG, Kafka and the
observability stack (Jaeger, Prometheus, OTel Collector, Grafana).

```bash
# Create the cluster and deploy everything (takes a few minutes the first time)
make local-up

# In another terminal, expose the services on localhost
make dev-forward
```

| Service | URL |
|---------|-----|
| Application | http://localhost:8080 |
| Jaeger UI | http://localhost:16686 |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 (`admin` / `admin`) |
| RustFS API | http://localhost:9000 |
| RustFS console | http://localhost:9001 (`rustfsadmin` / `rustfsadmin`, local dev only) |

Day-to-day commands:

```bash
make dev-restart   # rebuild the image and redeploy the application
make dev-logs      # stream application logs
make dev-status    # show pods/services across the dev cluster
make dev-test      # run the integration tests against the local cluster
make local-down    # delete the Kind cluster and local registry
```

`make dev-up` and `make dev-down` remain as deprecated aliases for
`make local-up` and `make local-down`.

Running the service outside the cluster (Redis assumed on localhost):

```bash
export APP__REDIS__URL=redis://localhost:6379
cargo run
```

## Deploying to a Cluster

Deployment is GitOps-only: Flux is the single deployer, and CI never applies
manifests. The overlays are `deploy/overlays/{dev,staging,prod}`.

```bash
# First run only: apply the Flux GitRepository + Kustomizations for an env
make bootstrap dev

# Commit, push, and (re)apply the Flux Kustomization for an env
make deploy staging
```

`make deploy` is a no-op after the first bootstrap in terms of cluster state: it
commits the working tree, pushes, and annotates the Flux Kustomization to
reconcile. `FLUX_KUBECONFIG` (or `KUBECONFIG`) selects the target cluster.

For private repositories, create the Flux SSH deploy-key Secret once:

```bash
make git-auth
```



### PostgreSQL

The CloudNativePG operator is installed cluster-wide by Flux
(`deploy/infrastructure/cnpg-operator`), and the `Cluster` lives in
`deploy/components/postgres`. Application credentials come from the
auto-generated `<cluster>-app` Secret; the CA is mounted at
`/etc/secrets/pg-ca/ca.crt`.

```bash
make dev-postgres-status      # cluster health and ready instances
make dev-postgres-psql        # psql into the primary (db/user: app)
make dev-postgres-port-forward
```

Backups use the S3 bucket provisioned by the `ObjectBucketClaim` in the release
namespace; see `docs/POSTGRES.md` and `docs/POSTGRES_BACKUP_RESTORE.md`.



## Object Storage

Deployed environments do not take S3 credentials from Git: the HelmRelease
declares an `ObjectBucketClaim`, the cluster bucket provisioner (Ceph RGW)
creates the bucket, and the app reads credentials from the
`photo-archive-app-data` Secret plus the endpoint and
bucket name from the same-named ConfigMap. Local Kind has no provisioner, so
`deploy/dev/app-overlay` points the app at the in-cluster RustFS instance, whose
init Job creates the same Secret/ConfigMap.

See `docs/STORAGE.md` for the full contract and the external-S3 escape hatch.



## Kafka Event Source

This project was generated with `kafka_managed_cluster=true` and
`kafka_managed_provider=redpanda`, so the app chart deploys
Kafka itself: a **redpanda cluster**
(`photo-archive-kafka`), a **Knative Kafka Broker**
(`photo-archive-kafka-broker`), a **Trigger** routing
`image-ingest` to the app, and the **KafkaSource**.


The Redpanda bootstrap Service is
`photo-archive-kafka:9093`, and the app's
`APP__KAFKA__BROKER_URL` uses the same short name.

The chart derives the bootstrap address from the cluster name and namespace, so
no overlay sets `bootstrapServers`; with the Broker enabled the KafkaSource
sinks to the Broker instead of the app.

Prerequisites on a real cluster:


- The [Redpanda operator](https://docs.redpanda.com/current/deploy/deployment-option/self-hosted/kubernetes/kubernetes-deploy/)
  (Redpanda CRDs) is installed.
- If Kyverno blocks privileged containers, apply the generated
  `deploy/kyverno/policyexception.yaml` in Kyverno's exception namespace
  (`kyverno-system` in the reference cluster), not in the app namespace.

- The Knative Kafka Broker/controller is installed.


### Bucket notifications

The `<project>-app-data` bucket publishes `put` events to the managed Kafka
cluster. The chart creates a `CephBucketTopic`, a `CephBucketNotification`, and
the Kafka topic `<project>-app-data-put`. The HelmRelease adds an `s3-events`
KafkaSource that sinks to the Broker, plus an `s3-events` Trigger filtered on
the KafkaSource's CloudEvent `source`
(`/apis/v1/namespaces/<namespace>/kafkasources/<project>-s3-events-kafka-source#<project>-app-data-put`)
that routes the notification to the app.

Prerequisites:

- Rook's `CephBucketTopic` / `CephBucketNotification` CRDs.
- A `CephObjectStore` named `store` in
  `rook-ceph`.
- The managed Kafka cluster (plaintext/no-auth listeners), which this project
  generates.

The chart marks bucket notifications Experimental. Authenticated or TLS Kafka
notifications are not supported yet.

Kind does not run Rook/RGW or the Redpanda operator, so `make local-up` does not
exercise this path; `deploy/dev/app-overlay` removes the bucket claims.


Kind has no Redpanda operator, so `deploy/dev/app-overlay` reverts managed mode
to the local Kafka StatefulSet (`kafka.kafka.svc.cluster.local:9092`) for
`make local-up`.


See `docs/KAFKA_EVENTING.md`.



## Photo Pipeline

This project is the control plane for a photo archive: discovery via OpenDAL,
deterministic object identity, a PostgreSQL state machine, and an Iceberg
boundary contract for analysis results. See `docs/PHOTO_PIPELINE.md` for the
topology, topic invariants, and the work that remains (analysis worker, Iceberg
sink, Spark maintenance, cleanup executor).



## Kafka Event Publishing

HTTP handlers publish CloudEvents to Kafka without blocking the response. See
`docs/KAFKA_PUBLISHING.md` for the publishing patterns, metrics, and tuning.



## Scheduled Work

A Knative PingSource delivers a fixed `dev.knative.sources.ping` CloudEvent to
the service on the configured cron schedule. Deliveries are not retried and
missed ticks are not replayed, so handlers must be idempotent. See
`docs/SCHEDULED_WORK.md`.








## Project Structure

```
photo-archive/
├── src/
│   ├── main.rs             # Entry point and graceful shutdown
│   ├── lib.rs              # Module exports
│   ├── config.rs           # figment config (APP__* env overrides)
│   ├── state.rs            # Shared AppState
│   ├── error.rs            # AppError → HTTP mapping
│   ├── observability.rs    # OpenTelemetry (B3 propagation for Knative)
│   ├── routes.rs           # Router, rate limiting, middleware
│   ├── middleware/         # Request ID and security headers
│   └── handlers/
│       ├── api.rs          # Versioned API handlers
│       ├── events.rs       # CloudEvents sink
│       ├── health.rs       # /health/* and /metrics
│       ├── storage.rs      # S3 operations
│       ├── items.rs        # sqlx demo CRUD
│       ├── kafka.rs        # Event publishing
│       └── mod.rs
│
├── .cargo/
│   └── config.toml         # Kellnr registry index (no token)
│
├── crates/
│   └── service-core/       # Shared config, state, observability, health
│
├── services/                 # Added services (make add-service)
│   └── README.md
│
├── config/
│   ├── default.toml
│   └── development.toml
│
├── deploy/
│   ├── base/               # Flux HelmRelease + Kustomize base
│   ├── chart/              # Local Helm chart wrapping the ksvc chart
│   ├── overlays/           # dev / staging / prod patches
│   ├── components/         # Optional Kustomize components
│   ├── flux/               # Flux Kustomizations, per-env feature wiring
│   ├── infrastructure/     # Cluster-wide operators (Flux-managed)
│   └── dev/                # Imperative local-dev manifests (Kind only)
│
├── scripts/dev/            # Local Kind lifecycle scripts
├── terraform/              # Optional self-managed bucket module
├── tests/                  # Unit and integration test targets
├── Cargo.toml
├── Makefile
└── Dockerfile
```

## Configuration

Configuration is layered with `figment`: `config/default.toml`, then
`config/<APP_ENV>.toml`, then environment variables. Every environment variable
uses the `APP__` prefix with `__` as the separator, e.g.
`APP__REDIS__URL`.

### Core

| Variable | Default | Description |
|----------|---------|-------------|
| `APP__SERVER__HOST` | `0.0.0.0` | Bind address |
| `APP__SERVER__PORT` | `8080` | Listen port (Knative requires 8080) |
| `APP__REDIS__URL` | `redis://localhost:6379` | Redis connection URL |
| `APP__TELEMETRY__OTLP_ENDPOINT` | `http://localhost:4317` | OTLP collector endpoint |
| `APP__TELEMETRY__SERVICE_NAME` | `photo-archive` | Trace service name |
| `APP__TELEMETRY__LOG_LEVEL` | `info` | Log filter |
| `RUST_LOG` | `info` | Rust log filter override |


### PostgreSQL

| Variable | Description |
|----------|-------------|
| `APP__POSTGRES__URL` | Connection string; injected from the `<cluster>-app` Secret |
| `APP__POSTGRES__HOST` | Host override, used to route through the PgBouncer pooler |
| `APP__POSTGRES__MAX_CONNECTIONS` | Pool size per pod (default `5`) |



### S3 / RustFS

| Variable | Description |
|----------|-------------|
| `APP__S3__ENDPOINT` | Endpoint, e.g. `http://$(BUCKET_HOST):$(BUCKET_PORT)` in-cluster |
| `APP__S3__BUCKET` | Bucket name |
| `APP__S3__REGION` | Region (default `us-east-1`) |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` | Credentials from the provisioner Secret |



### Kafka Publishing

| Variable | Default |
|----------|---------|
| `APP__KAFKA__BROKER_URL` | `kafka.kafka.svc.cluster.local:9092` |
| `APP__KAFKA__TOPIC` | `events` |
| `APP__KAFKA__EVENT_NAME` | `com.example.service.event.published` |
| `APP__KAFKA__COMPRESSION` | `snappy` (`none`, `gzip`, `snappy`, `lz4`, `zstd`) |
| `APP__KAFKA__LINGER_MS` | `5` |
| `APP__KAFKA__TIMEOUT_MS` | `10000` |


## API Endpoints

| Endpoint | Description |
|----------|-------------|
| `GET /health/live` | Liveness probe (never touches dependencies) |
| `GET /health/ready` | Readiness probe (Redis, PostgreSQL) |
| `GET /metrics` | Prometheus metrics |
| `GET /` (POST for CloudEvents) | CloudEvents sink |
| `GET /api/v1/hello` | Example handler |
| `GET /swagger-ui` | OpenAPI UI |
| `GET /api-docs/openapi.json` | OpenAPI document |


Additional endpoints:



- `POST /api/v1/items` — Upsert an item
- `GET /api/v1/items/{key}` — Read an item


- `POST /api/v1/publish-event` — Publish a CloudEvent to Kafka



`/api/v1/*` is rate limited to 100 requests/second with a burst of 50 per client
IP; probes, metrics, and the CloudEvents sink are exempt. See `docs/API.md`.

## Development

```bash
cargo fmt --all                 # format
cargo clippy --all-targets --all-features -- -D warnings
cargo test                      # unit + integration tests
cargo test --all-features
cargo bench                     # criterion benchmarks
```

CI runs the same commands for the all-features project, plus a release-profile
build. The `axum-cloudevents` dependency resolves from Kellnr, so CI needs the
`KELLNR_TOKEN` repository secret and local development needs
`cargo login --registry kellnr` (or `CARGO_REGISTRIES_KELLNR_TOKEN`). Run
`make ci-secrets` once to copy the local token into the repository secret; see
`docs/CRATES.md`.

### Building the Image

```bash
cargo build --release
export CARGO_REGISTRIES_KELLNR_TOKEN=...   # or cargo login --registry kellnr
docker build \
  --secret id=cargo_token,env=CARGO_REGISTRIES_KELLNR_TOKEN \
  -t photo-archive:latest .
```

The Dockerfile is a multi-stage build using `cargo-chef`; the runtime stage
installs `ca-certificates`, `curl`, and `tzdata` and runs as the non-root
`appuser`. The Docker `HEALTHCHECK` calls `/health/live` with `curl`;
Kubernetes probes are configured by the chart in both workload modes. The
Kellnr token is a BuildKit secret and is never written into an image layer.

## Observability

- **Traces**: OTLP → Jaeger, B3 headers propagated through Knative and Kafka.
- **Metrics**: Prometheus scrapes `/metrics` (HTTP request rate, status, and latency, Kafka publisher metrics).
- **Logs**: structured `tracing` output with request IDs.
- **Dashboards**: a generated Grafana dashboard is provisioned via a labeled ConfigMap; see `docs/GRAFANA_DASHBOARDS.md`.

See `docs/MONITORING.md` and `docs/RUNBOOKS.md`.

## Troubleshooting

```bash
make dev-status                          # cluster and service status
make dev-logs                            # application logs

kubectl get ksvc -n photo   # Knative service state
kubectl describe ksvc photo-archive -n photo

```

Common causes:

- **ImagePullBackOff**: the image tag must match the workload name (hyphens,
  not underscores) and be pushed to the registry the cluster can reach.
- **Revision not ready**: check `/health/ready`; it reports dependency failures.


- **UnknownIssuer on PostgreSQL**: the PgBouncer pooler service name must be in
  the Cluster's `spec.certificates.serverAltDNSNames`.


See `docs/TROUBLESHOOTING.md` and `docs/FAQ.md`.

## Adding a Service

This project is a Cargo workspace. The first service is the workspace root package;
later services are generated into `services/<service-slug>/` with the thin-service
sub-template that ships in the platform template.

```bash
# Recommended: detect existing infrastructure and register the service
make add-service --name orders-api --workload knative
```

Directly with cargo-generate (the subfolder is selected positionally, not through
`sub_templates`):

```bash
mkdir -p services/orders-api
cargo generate --git https://github.com/enchantednatures/rust-knative-flux-template service-template \
  --name orders-api \
  --init \
  --template-values-file /tmp/orders-api-values.toml \
  --destination services/orders-api
```

The values file must be TOML with a `[values]` table, and the destination must already
exist. Use `--workload deployment` through `make add-service` for a plain Kubernetes
Deployment instead of a Knative Service. KafkaSource consumption and Flagger canaries
are Knative-only; added services reuse the existing PostgreSQL cluster, S3 bucket
claim, Redis, telemetry, and Kafka broker rather than re-provisioning them.

See [docs/SERVICE_TEMPLATE.md](docs/SERVICE_TEMPLATE.md) for the full invocation
contract, template values, workload/feature matrix, and limitations.

## Contributing

See [docs/CONTRIBUTING.md](./docs/CONTRIBUTING.md) for the development
workflow, commit conventions, and the pull-request checklist.

## License

MIT License - see the [LICENSE](./LICENSE) file.
