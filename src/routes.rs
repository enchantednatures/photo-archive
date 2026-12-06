use std::sync::Arc;
use std::time::Instant;

use axum::{
    Router,
    body::Body,
    http::Request,
    middleware::Next,
    routing::{get, post},
};
use metrics::{counter, histogram};
use tower_governor::GovernorLayer;
use tower_governor::governor::GovernorConfigBuilder;
use tower_http::trace::TraceLayer;
use utoipa::OpenApi;
use utoipa_swagger_ui::SwaggerUi;

use crate::handlers::{api, events, health};
use crate::middleware::{request_id_middleware, security_headers_middleware};
use crate::observability;
use crate::state::AppState;

#[derive(OpenApi)]
#[openapi(
    paths(
        health::liveness,
        health::readiness,
        health::metrics,
        api::hello,
        crate::handlers::storage::storage_example,
        crate::handlers::ingest::ingest,
        crate::handlers::analyze::analyze,
        crate::handlers::items::upsert_item,
        crate::handlers::items::get_item,
    ),
    components(
        schemas(
            health::HealthResponse,
            api::HelloResponse,
            api::HelloQuery,
            crate::error::ValidationErrorResponse,
            crate::handlers::storage::StorageTestData,
            crate::handlers::storage::StorageExampleResponse,
            crate::handlers::ingest::IngestRequest,
            crate::handlers::ingest::IngestResponse,
            crate::photo::IngestTask,
            crate::handlers::analyze::AnalyzeResponse,
            crate::handlers::analyze::AnalyzeOutcome,
            crate::handlers::s3_events::S3BatchResponse,
            crate::handlers::s3_events::RecordOutcome,
            crate::handlers::items::DemoItem,
            crate::handlers::items::UpsertItemRequest,
        )
    ),
    tags(
        (name = "Health", description = "Health check endpoints"),
        (name = "API", description = "Application endpoints"),
        (name = "Storage", description = "S3 storage examples"),
        (name = "Ingest", description = "Photo archive discovery"),
        (name = "Items", description = "PostgreSQL demo item CRUD"),
    ),
    info(
        title = "Rust Knative Service",
        version = env!("CARGO_PKG_VERSION"),
        description = "Template microservice for Knative + FluxCD with rate limiting, validation, and security headers"
    )
)]
struct ApiDoc;

async fn metrics_middleware(req: Request<Body>, next: Next) -> axum::response::Response {
    let start = Instant::now();
    let response = next.run(req).await;
    let status = response.status().as_u16().to_string();

    counter!("http_requests_total", "status" => status.clone()).increment(1);
    histogram!("http_request_duration_seconds", "status" => status)
        .record(start.elapsed().as_secs_f64());
    tracing::debug!("HTTP request counted with status and duration");
    response
}

pub fn create_router(state: AppState) -> Router {
    let governor_conf = Arc::new(
        GovernorConfigBuilder::default()
            .per_second(100)
            .burst_size(50)
            .finish()
            .expect("Failed to build rate limiter configuration"),
    );

    let api_routes = api_v1_routes().layer(GovernorLayer {
        config: governor_conf,
    });

    Router::new()
        // CloudEvents endpoint (Knative sink)
        .route("/", post(events::handle_event))
        // Health endpoints (not versioned)
        .route("/health/live", get(health::liveness))
        .route("/health/ready", get(health::readiness))
        // Metrics endpoint (Prometheus scraping)
        .route("/metrics", get(health::metrics))
        // Versioned API
        .nest("/api/v1", api_routes)
        // OpenAPI documentation
        .merge(SwaggerUi::new("/swagger-ui").url("/api-docs/openapi.json", ApiDoc::openapi()))
        // Innermost: request counts run inside the HTTP span.
        .layer(axum::middleware::from_fn(metrics_middleware))
        // Security headers run inside the HTTP span as well.
        .layer(axum::middleware::from_fn(security_headers_middleware))
        // The HTTP span is the root of every request trace.
        .layer(
            TraceLayer::new_for_http()
                .make_span_with(|request: &Request<Body>| observability::make_http_span(request))
                .on_response(observability::on_http_response),
        )
        // Outermost: generate/propagate x-request-id before the span is built.
        .layer(axum::middleware::from_fn(request_id_middleware))
        .with_state(state)
}

fn api_v1_routes() -> Router<AppState> {
    Router::new()
        .route("/hello", get(api::hello))
        .route(
            "/storage/example",
            post(crate::handlers::storage::storage_example),
        )
        .route("/ingest", post(crate::handlers::ingest::ingest))
        .route("/analyze", post(crate::handlers::analyze::analyze))
        .route("/items", post(crate::handlers::items::upsert_item))
        .route("/items/{key}", get(crate::handlers::items::get_item))
}
