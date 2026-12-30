// ABOUTME: Rust upload service for Blossom blob uploads
// ABOUTME: Handles resumable sessions, streaming upload to GCS, and media follow-up hooks

mod original_write;

mod coordination;
mod inbox;
mod media_type;
mod outbox;
mod processing;
mod request_log;
mod resources;
mod resumable;
mod server;
mod storage;
mod thumbnail;
mod thumbnail_auth;
mod thumbnail_source;
mod video_processing;

#[cfg(test)]
mod b2_only_thumbnail_tests;
#[cfg(test)]
mod video_processing_tests;

use anyhow::{anyhow, Result};
use axum::{
    body::Body,
    extract::{Path, Query, State},
    http::{header, HeaderName, HeaderValue, Method, StatusCode},
    response::{IntoResponse, Json, Response},
    routing::{delete, get, head, options, post, put},
    Router,
};
use bytes::Bytes;
use futures::StreamExt;
use google_cloud_storage::client::{Client as GcsClient, ClientConfig};
use k256::schnorr::{
    signature::hazmat::{PrehashSigner, PrehashVerifier},
    Signature, SigningKey, VerifyingKey,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    env,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tempfile::NamedTempFile;
use tower_http::cors::{Any, CorsLayer};
use tracing::{error, info, warn};
use tracing_subscriber::filter::Directive;

const DEFAULT_UPLOAD_ROUTE_MAX_BODY_SIZE: u64 = 1024 * 1024;
const HETZNER_TRANSCODE_ORIGIN: &str = "https://transcoder-worker.divine.video";
const TRANSCODE_ADMISSION_HEADER: &str = "x-divine-transcode-admission";

// Configuration
#[derive(Clone)]
struct Config {
    gcs_bucket: String,
    media_write_provider: String,
    cdn_base_url: String,
    upload_base_url: String,
    port: u16,
    migration_nsec: Option<String>,
    transcoder_url: Option<String>,
    transcode_admission_credential: Option<reqwest::header::HeaderValue>,
    transcriber_url: Option<String>,
    /// Self-hosted detector invoked for every newly stored video. The request
    /// is best-effort and runs off the upload response path.
    ai_detector_base_url: Option<String>,
    /// Shared secret the transcoder requires on `/transcribe/audio`. Injected
    /// on every proxied transcription so the transcoder can trust the request
    /// already passed this service's Nostr auth.
    transcribe_shared_secret: Option<String>,
    resumable_session_ttl_secs: u64,
    resumable_chunk_size: u64,
    /// Who may call `/thumbnail/<hash>`; see `thumbnail_auth`.
    thumbnail_auth: thumbnail_auth::Policy,
}

impl Config {
    fn from_env() -> Result<Self> {
        let transcode_admission_credential = match env::var("TRANSCODE_ADMISSION_SECRET") {
            Ok(secret) => {
                let secret = secret.trim();
                if secret.is_empty() {
                    return Err(anyhow!("TRANSCODE_ADMISSION_SECRET is empty"));
                }
                let mut header = reqwest::header::HeaderValue::from_str(secret)
                    .map_err(|_| anyhow!("TRANSCODE_ADMISSION_SECRET is invalid"))?;
                header.set_sensitive(true);
                Some(header)
            }
            Err(env::VarError::NotPresent) => None,
            Err(_) => return Err(anyhow!("TRANSCODE_ADMISSION_SECRET is invalid")),
        };
        Ok(Self {
            media_write_provider: env::var("MEDIA_WRITE_PROVIDER").unwrap_or_else(|_| "gcs".into()),
            gcs_bucket: env::var("GCS_BUCKET")
                .unwrap_or_else(|_| "divine-blossom-media".to_string()),
            cdn_base_url: env::var("CDN_BASE_URL")
                .unwrap_or_else(|_| "https://media.divine.video".to_string()),
            upload_base_url: env::var("UPLOAD_BASE_URL")
                .unwrap_or_else(|_| "https://upload.divine.video".to_string()),
            port: env::var("PORT")
                .unwrap_or_else(|_| "8080".to_string())
                .parse()
                .unwrap_or(8080),
            migration_nsec: env::var("MIGRATION_NSEC").ok(),
            // URL of the divine-transcoder service for HLS generation
            transcoder_url: env::var("TRANSCODER_URL").ok(),
            transcode_admission_credential,
            // URL of the transcription service (defaults to TRANSCODER_URL when not explicitly set)
            transcriber_url: env::var("TRANSCRIBER_URL")
                .ok()
                .or_else(|| env::var("TRANSCODER_URL").ok()),
            ai_detector_base_url: env::var("AI_DETECTOR_BASE_URL")
                .ok()
                .map(|value| value.trim().trim_end_matches('/').to_string())
                .filter(|value| !value.is_empty()),
            transcribe_shared_secret: env::var("TRANSCRIBE_SHARED_SECRET")
                .ok()
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty()),
            resumable_session_ttl_secs: env::var("RESUMABLE_SESSION_TTL_SECS")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(resumable::DEFAULT_RESUMABLE_SESSION_TTL_SECS),
            resumable_chunk_size: resolve_resumable_chunk_size(
                env::var("RESUMABLE_CHUNK_SIZE")
                    .ok()
                    .and_then(|value| value.parse().ok())
                    .filter(|value: &u64| *value > 0)
                    .unwrap_or(resumable::DEFAULT_RESUMABLE_CHUNK_SIZE),
                load_resumable_max_request_body_size(),
            ),
            thumbnail_auth: thumbnail_auth::Policy::from_env()?,
        })
    }
}

fn load_resumable_max_request_body_size() -> u64 {
    [
        "RESUMABLE_MAX_REQUEST_BODY_SIZE",
        "UPLOAD_ROUTE_MAX_BODY_SIZE",
    ]
    .into_iter()
    .find_map(|name| {
        env::var(name)
            .ok()
            .and_then(|value| value.parse().ok())
            .filter(|value: &u64| *value > 0)
    })
    .unwrap_or(DEFAULT_UPLOAD_ROUTE_MAX_BODY_SIZE)
}

fn resolve_resumable_chunk_size(
    configured_chunk_size: u64,
    upload_route_max_body_size: u64,
) -> u64 {
    configured_chunk_size.min(upload_route_max_body_size)
}

fn gcs_compatibility(mode: storage::WriteMode, value: Option<&str>) -> Result<bool> {
    let enabled = match value {
        None => mode != storage::WriteMode::B2,
        Some("true") => true,
        Some("false") => false,
        Some(_) => return Err(anyhow!("GCS_COMPAT_ENABLED must be true or false")),
    };
    if !enabled && mode != storage::WriteMode::B2 {
        return Err(anyhow!("GCS writes require GCS compatibility"));
    }
    Ok(enabled)
}

fn gcs_backup_enabled(mode: storage::WriteMode, value: Option<&str>) -> Result<bool> {
    let enabled = match value {
        None | Some("true") => true,
        Some("false") => false,
        Some(_) => return Err(anyhow!("MEDIA_GCS_BACKUP_ENABLED must be true or false")),
    };
    if mode != storage::WriteMode::B2Primary {
        return Ok(true);
    }
    Ok(enabled)
}

// App state shared across handlers
struct AppState {
    original_write: Option<original_write::Runtime>,
    media_storage: storage::MediaStorage,
    processing_outbox: Option<outbox::ProcessingOutbox>,
    resumable_runtime: resumable::ResumableRuntime,
    config: Config,
    /// Shared HTTP client with explicit timeouts, so a stalled downstream
    /// (e.g. the transcoder) can't pin an inbound request indefinitely.
    http_client: reqwest::Client,
    /// Bounds concurrent `/transcribe` requests. Each holds its buffered audio
    /// (up to `MAX_TRANSCRIBE_AUDIO_BYTES`) for the whole downstream call, so
    /// without this an authenticated flood on the directly-reachable host could
    /// exhaust memory — the edge limiter and the transcoder semaphore don't
    /// protect this process. `MAX_CONCURRENT_TRANSCRIBE` slots cap the buffers.
    transcribe_slots: Arc<tokio::sync::Semaphore>,
}

// Nostr auth event structure
#[derive(Debug, Deserialize)]
struct NostrEvent {
    id: String,
    pubkey: String,
    created_at: i64,
    kind: u32,
    tags: Vec<Vec<String>>,
    content: String,
    sig: String,
}

// Upload response
#[derive(Serialize)]
struct UploadResponse {
    sha256: String,
    size: u64,
    #[serde(rename = "type")]
    content_type: String,
    uploaded: u64,
    url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    thumbnail_url: Option<String>,
    /// Video dimensions as "WIDTHxHEIGHT" (display dimensions after rotation)
    #[serde(skip_serializing_if = "Option::is_none")]
    dim: Option<String>,
}

// Migration request
#[derive(Deserialize)]
struct MigrateRequest {
    source_url: String,
    expected_hash: Option<String>,
    owner: Option<String>, // Owner pubkey for GCS metadata durability
}

// Migration response
#[derive(Serialize)]
struct MigrateResponse {
    sha256: String,
    size: u64,
    #[serde(rename = "type")]
    content_type: String,
    migrated: bool,
    source_url: String,
}

// Error response
#[derive(Serialize)]
struct ErrorResponse {
    error: String,
}

const BLOSSOM_AUTH_KIND: u32 = 24242;

fn cors_exposed_upload_headers() -> Vec<HeaderName> {
    vec![
        HeaderName::from_static("upload-offset"),
        HeaderName::from_static("upload-length"),
        HeaderName::from_static("upload-expires"),
        HeaderName::from_static("upload-expires-at"),
        HeaderName::from_static("x-divine-chunk-size"),
        // Lets cross-origin callers read the /transcribe backoff hint on 503/429.
        header::RETRY_AFTER,
    ]
}

/// Request headers the browser preflight must allow for uploads to succeed.
///
/// Blossom clients (BUD-02/06) send the blob hash in `x-sha256`; without it in
/// the allow-list the CORS preflight blocks the upload ("Failed to fetch").
/// Kept in sync with the main blossom server's allow-list so a client header is
/// never accepted there but rejected here.
fn cors_allowed_request_headers() -> Vec<HeaderName> {
    vec![
        header::AUTHORIZATION,
        header::CONTENT_TYPE,
        header::CONTENT_RANGE,
        HeaderName::from_static("x-sha256"),
        HeaderName::from_static(video_processing::HEADER),
        HeaderName::from_static("x-request-id"),
    ]
}

/// Emit one structured access-log line per request.
///
/// This is what makes the edge's upload records joinable: the divine-blossom
/// edge sets `X-Request-Id` on every proxied upload request, and the same value
/// is logged here as `req_id`. An edge record whose send timed out with no
/// matching line here means the request never completed at origin; a matching
/// line means origin did see it, and shows how long it took.
async fn log_request(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let mut entry = RequestLogEntry::starting(&req);

    let response = next.run(req).await;
    entry.responded(response.status().as_u16());

    response
}

/// Holds one request's log fields and emits the line when it is dropped.
///
/// Emitting from `Drop` rather than after the `await` is what keeps abandoned
/// requests on the record. When the edge gives up at its timeout the connection
/// goes away, hyper drops the in-flight future, and code after the `await`
/// never runs — so the requests this instrumentation exists to explain would be
/// the only ones producing no origin line at all. They now log with `status=-`,
/// which separates "origin had it and was still working after N ms" from "no
/// line at all", meaning origin never saw the request.
struct RequestLogEntry {
    started: std::time::Instant,
    req_id: String,
    method: String,
    path: String,
    content_length: Option<u64>,
    status: Option<u16>,
}

impl RequestLogEntry {
    fn starting(req: &axum::extract::Request) -> Self {
        Self {
            started: std::time::Instant::now(),
            req_id: request_log::correlation_id(req.headers()),
            method: req.method().as_str().to_string(),
            path: req.uri().path().to_string(),
            content_length: request_log::declared_content_length(req.headers()),
            status: None,
        }
    }

    fn responded(&mut self, status: u16) {
        self.status = Some(status);
    }
}

impl Drop for RequestLogEntry {
    fn drop(&mut self) {
        info!(
            "{}",
            request_log::format_request_log(&request_log::RequestLogFields {
                req_id: std::mem::take(&mut self.req_id),
                method: std::mem::take(&mut self.method),
                path: std::mem::take(&mut self.path),
                status: self.status,
                duration_ms: self.started.elapsed().as_millis() as u64,
                content_length: self.content_length,
            })
        );
    }
}

/// Assemble every route, the CORS layer, and the access log around them.
///
/// Extracted from `main` so tests can drive a real request through the real
/// layer stack, which is the only way to prove the access log is actually
/// wired in front of the routes rather than merely defined.
fn build_router(state: Arc<AppState>) -> Router {
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods([
            Method::GET,
            Method::HEAD,
            Method::PUT,
            Method::POST,
            Method::DELETE,
            Method::OPTIONS,
        ])
        .allow_headers(cors_allowed_request_headers())
        .expose_headers(cors_exposed_upload_headers())
        .max_age(std::time::Duration::from_secs(86400));

    Router::new()
        .route("/upload", put(handle_upload))
        .route("/upload", options(handle_cors_preflight))
        .route("/upload/init", post(handle_resumable_init))
        .route("/upload/init", options(handle_cors_preflight))
        .route(
            "/upload/:upload_id/complete",
            post(handle_resumable_complete),
        )
        .route(
            "/upload/:upload_id/complete",
            options(handle_cors_preflight),
        )
        .route("/upload/:upload_id", delete(handle_resumable_abort))
        .route("/upload/:upload_id", options(handle_cors_preflight))
        .route("/sessions/:upload_id", put(handle_session_chunk))
        .route("/sessions/:upload_id", head(handle_session_head))
        .route("/sessions/:upload_id", options(handle_cors_preflight))
        .route("/migrate", post(handle_migrate))
        .route("/migrate", options(handle_cors_preflight))
        .route("/audit", post(handle_audit_log))
        .route("/transcribe", post(handle_transcribe))
        .route("/transcribe", options(handle_cors_preflight))
        .route("/thumbnail/auth-check", get(handle_thumbnail_auth_check))
        .route("/thumbnail/:hash", get(handle_thumbnail_generate))
        .route("/thumbnail/:hash", options(handle_cors_preflight))
        .route("/", get(handle_landing))
        .route("/", put(handle_upload))
        .route("/", options(handle_cors_preflight))
        .layer(cors)
        .layer(axum::middleware::from_fn(log_request))
        .with_state(state)
}

/// `info`-level filter directive for this service's own logs.
///
/// Derived from the crate name rather than spelled out. A directive naming a
/// crate that does not exist matches nothing, and an `EnvFilter` left with no
/// matching directive falls back to `ERROR` — which silently drops every
/// `info!` and `warn!` the service emits, access-log lines included.
fn service_log_directive() -> Result<Directive> {
    Ok(format!("{}=info", env!("CARGO_CRATE_NAME")).parse()?)
}

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive(service_log_directive()?),
        )
        .init();

    resources::validate()?;
    let config = Config::from_env()?;
    let port = config.port;

    // Initialize GCS client
    let mode: storage::WriteMode = config.media_write_provider.parse()?;
    let compatibility = gcs_compatibility(mode, env::var("GCS_COMPAT_ENABLED").ok().as_deref())?;
    let backup_enabled =
        gcs_backup_enabled(mode, env::var("MEDIA_GCS_BACKUP_ENABLED").ok().as_deref())?;
    let gcs_client = if !compatibility {
        None
    } else {
        Some(GcsClient::new(ClientConfig::default().with_auth().await?))
    };
    let b2 = if config.media_write_provider == "gcs" && env::var_os("B2_MEDIA_BUCKET").is_none() {
        None
    } else {
        Some(storage::B2Store::from_env()?)
    };
    let media_storage =
        storage::MediaStorage::new(mode, gcs_client.clone(), config.gcs_bucket.clone(), b2)?
            .with_gcs_backup_enabled(backup_enabled);

    let http_client = reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(10))
        .timeout(std::time::Duration::from_secs(120))
        .build()
        .expect("failed to build HTTP client");

    let original_enabled =
        original_write::enabled(env::var("MEDIA_ORIGINAL_WRITE_ENABLED").ok().as_deref())?;
    let database_url = env::var("COORDINATION_DATABASE_URL").ok();
    media_storage
        .initialize_coordination(database_url.as_deref())
        .await?;
    let finalized_url = env::var("MEDIA_FINALIZED_URL").ok();
    let finalized_token = env::var("MEDIA_FINALIZED_TOKEN").ok();
    validate_processing_policy(mode, finalized_url.is_some(), finalized_token.is_some())?;
    let processing_outbox = match (finalized_url, finalized_token) {
        (None, None)
            if matches!(
                mode,
                storage::WriteMode::Gcs | storage::WriteMode::B2Primary
            ) || original_enabled =>
        {
            None
        }
        (Some(endpoint), Some(token)) => Some(
            outbox::ProcessingOutbox::connect(
                database_url.as_deref().ok_or_else(|| {
                    anyhow!("COORDINATION_DATABASE_URL required for durable processing")
                })?,
                &endpoint,
                &token,
            )
            .await?,
        ),
        _ => {
            return Err(anyhow!(
                "MEDIA_FINALIZED_URL and MEDIA_FINALIZED_TOKEN required for B2 or dual writes"
            ))
        }
    };
    let resumable_runtime = resumable::ResumableRuntime::new(
        media_storage.clone(),
        gcs_client.clone(),
        config.gcs_bucket.clone(),
        database_url.as_deref(),
    )
    .await?;
    let original_write = original_write::Runtime::configured(
        database_url.as_deref(),
        media_storage.clone(),
        resumable_runtime.backend.clone(),
    )
    .await?;
    let cleanup_runtime = resumable_runtime.clone();
    let cleanup_outbox = processing_outbox.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
        loop {
            interval.tick().await;
            if cleanup_runtime
                .sweep_expired(100, cleanup_outbox.as_ref())
                .await
                .is_err()
            {
                warn!("Expired upload cleanup deferred");
            }
        }
    });
    if let Some(dispatcher) = processing_outbox.clone() {
        let recovery_storage = media_storage.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(5));
            loop {
                interval.tick().await;
                if recovery_storage.sweep_stale_multipart(100).await.is_err() {
                    warn!("Multipart cleanup deferred");
                }
                match dispatcher.pending_intents(1).await {
                    Ok(pending) => {
                        if let Some(intent) = pending.first() {
                            let budget = intent.size.saturating_mul(2);
                            if dispatcher
                                .recover_intents(&recovery_storage, 1, budget)
                                .await
                                .is_err()
                            {
                                warn!("Upload intent recovery deferred");
                            }
                        }
                    }
                    Err(_) => warn!("Upload intent discovery deferred"),
                }
                if dispatcher.dispatch_once(20).await.is_err() {
                    warn!("Processing dispatch failed; durable work will retry");
                }
            }
        });
    }

    let state = Arc::new(AppState {
        original_write,
        media_storage,
        processing_outbox,
        resumable_runtime,
        config,
        http_client,
        transcribe_slots: Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_TRANSCRIBE)),
    });

    match state.config.thumbnail_auth {
        thumbnail_auth::Policy::Required(_) => {
            info!("{}", state.config.thumbnail_auth.startup_message())
        }
        _ => warn!("{}", state.config.thumbnail_auth.startup_message()),
    }

    if state.config.transcriber_url.is_some() && state.config.transcribe_shared_secret.is_none() {
        warn!(
            "TRANSCRIBER_URL is set but TRANSCRIBE_SHARED_SECRET is not; \
             /transcribe requests are forwarded without the shared-secret header \
             and the transcoder is expected to reject them"
        );
    }

    let processing_inbox = inbox::configured(database_url.as_deref()).await?;
    let app = build_router(state).merge(inbox::router(processing_inbox));

    let addr = format!("0.0.0.0:{}", port);
    info!("Starting HTTP/2 server on {}", addr);

    let listener = tokio::net::TcpListener::bind(&addr).await?;
    if let Ok(metrics_port) = env::var("METRICS_PORT") {
        let metrics_port: u16 = metrics_port.parse()?;
        let metrics_listener =
            tokio::net::TcpListener::bind((std::net::Ipv4Addr::UNSPECIFIED, metrics_port)).await?;
        tokio::spawn(async move {
            if let Err(error) = axum::serve(metrics_listener, resources::metrics_router()).await {
                error!("Metrics server failed: {}", error);
            }
        });
    }

    server::serve(
        listener,
        app,
        server::shutdown_signal(),
        std::time::Duration::from_secs(300),
    )
    .await
}

async fn handle_landing() -> impl IntoResponse {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
        .body(Body::from(include_str!("landing.html")))
        .unwrap()
}

async fn handle_cors_preflight() -> impl IntoResponse {
    StatusCode::NO_CONTENT
}

fn auth_error_response(error: anyhow::Error) -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(ErrorResponse {
            error: error.to_string(),
        }),
    )
        .into_response()
}

fn resumable_error_response(error: resumable::ResumableError) -> Response {
    let retryable = matches!(error, resumable::ResumableError::Unavailable(_));
    let mut response = (
        error.status_code(),
        Json(ErrorResponse {
            error: error.to_string(),
        }),
    )
        .into_response();
    if retryable {
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from_static("5"));
    }
    response
}

async fn collect_body_bytes(body: Body) -> Result<Bytes> {
    let mut stream = body.into_data_stream();
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| anyhow!("Failed to receive request bytes"))?;
        if bytes.len().saturating_add(chunk.len()) > 16 * 1024 * 1024 {
            return Err(anyhow!("Chunk exceeds 16 MiB request limit"));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(Bytes::from(bytes))
}

fn header_value(value: u64) -> HeaderValue {
    HeaderValue::from_str(&value.to_string()).expect("numeric header values must be valid")
}

fn build_session_status_response(status: resumable::UploadSessionStatus) -> Response {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = StatusCode::NO_CONTENT;
    response.headers_mut().insert(
        resumable::SESSION_OFFSET_HEADER,
        header_value(status.next_offset),
    );
    response.headers_mut().insert(
        resumable::SESSION_LENGTH_HEADER,
        header_value(status.declared_size),
    );
    let expires_at = HeaderValue::from_str(&status.expires_at)
        .expect("session expiry header must be valid ASCII");
    response
        .headers_mut()
        .insert(resumable::SESSION_EXPIRES_AT_HEADER, expires_at.clone());
    response
        .headers_mut()
        .insert(resumable::SESSION_EXPIRES_HEADER, expires_at);
    response.headers_mut().insert(
        resumable::SESSION_CHUNK_SIZE_HEADER,
        header_value(status.chunk_size),
    );
    response
}

/// POST /audit - Receive audit log entries from Fastly edge and write as structured logs.
/// Google Cloud container logging: JSON on stdout is auto-ingested by Cloud Logging.
/// This gives us: queryable logs, retention policies, export to BigQuery, alerting.
async fn handle_audit_log(body: axum::body::Bytes) -> impl IntoResponse {
    // Parse and re-emit as structured log with severity
    match serde_json::from_slice::<serde_json::Value>(&body) {
        Ok(mut entry) => {
            // Add Cloud Logging severity field for proper log level
            entry["severity"] = serde_json::json!("NOTICE");
            entry["logging.googleapis.com/labels"] = serde_json::json!({
                "service": "divine-blossom",
                "component": "audit"
            });
            // Print as JSON to stdout so the platform log collector preserves structure.
            println!("{}", entry);
            StatusCode::OK
        }
        Err(e) => {
            error!("Invalid audit log entry: {}", e);
            StatusCode::BAD_REQUEST
        }
    }
}

async fn handle_upload(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    body: Body,
) -> Response {
    match process_upload(state, headers, body).await {
        Ok(response) => (StatusCode::OK, Json(response)).into_response(),
        Err(e) => {
            if matches!(
                e.downcast_ref::<resources::ResourceError>(),
                Some(resources::ResourceError::Busy)
            ) {
                return upload_busy_response();
            }
            if let Some(response) = original_write::error_response(&e) {
                return response;
            }
            error!("Upload error: {}", e);
            let status = if e.is::<video_processing::Error>() {
                StatusCode::BAD_REQUEST
            } else if e.is::<outbox::ThumbnailPending>() {
                StatusCode::SERVICE_UNAVAILABLE
            } else if e.is::<outbox::IntentConflict>() {
                StatusCode::CONFLICT
            } else if e.downcast_ref::<resources::ResourceError>().is_some() {
                StatusCode::PAYLOAD_TOO_LARGE
            } else if e.to_string().contains("auth") || e.to_string().contains("Auth") {
                StatusCode::UNAUTHORIZED
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            };
            let mut response = (
                status,
                Json(ErrorResponse {
                    error: e.to_string(),
                }),
            )
                .into_response();
            if status == StatusCode::SERVICE_UNAVAILABLE {
                response
                    .headers_mut()
                    .insert(header::RETRY_AFTER, HeaderValue::from_static("5"));
            }
            response
        }
    }
}

fn upload_busy_response() -> Response {
    resumable_error_response(resumable::ResumableError::Unavailable(
        resources::ResourceError::Busy.to_string(),
    ))
}

fn resumable_manager(
    state: &AppState,
) -> resumable::ResumableManager<resumable::MediaResumableBackend, resumable::ProviderSessionStore>
{
    resumable::ResumableManager::new(
        state.resumable_runtime.backend.clone(),
        state.resumable_runtime.store.clone(),
        state.config.upload_base_url.clone(),
        state.config.cdn_base_url.clone(),
        state.config.resumable_chunk_size,
        state.config.resumable_session_ttl_secs,
    )
    .with_outbox(state.processing_outbox.clone())
    .with_original_write(state.original_write.clone())
}

async fn handle_resumable_init(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    Json(request): Json<resumable::ResumableUploadInitRequest>,
) -> Response {
    if let Err(error) = video_processing::VideoProcessing::for_init(&headers) {
        return resumable_error_response(resumable::ResumableError::BadRequest(error.to_string()));
    }
    let auth_event = match validate_auth(&headers, "upload") {
        Ok(event) => event,
        Err(error) => return auth_error_response(error),
    };

    if let Some(expected_hash) = get_tag_value(&auth_event.tags, "x") {
        if expected_hash.to_lowercase() != request.sha256.to_lowercase() {
            return resumable_error_response(resumable::ResumableError::BadRequest(
                "Declared sha256 does not match Blossom auth hash tag".to_string(),
            ));
        }
    }

    let manager = resumable_manager(state.as_ref());
    match manager.init_session(&auth_event.pubkey, request).await {
        Ok(response) => (StatusCode::OK, Json(response)).into_response(),
        Err(error) => resumable_error_response(error),
    }
}

async fn handle_session_head(
    State(state): State<Arc<AppState>>,
    Path(upload_id): Path<String>,
    headers: axum::http::HeaderMap,
) -> Response {
    let manager = resumable_manager(state.as_ref());
    match manager
        .head_session(
            &upload_id,
            headers
                .get(header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok()),
        )
        .await
    {
        Ok(status) => build_session_status_response(status),
        Err(error) => resumable_error_response(error),
    }
}

async fn handle_session_chunk(
    State(state): State<Arc<AppState>>,
    Path(upload_id): Path<String>,
    headers: axum::http::HeaderMap,
    body: Body,
) -> Response {
    handle_session_chunk_with_admission(
        state,
        upload_id,
        headers,
        body,
        resources::acquire_session_verification,
        resources::acquire(),
    )
    .await
}

async fn handle_session_chunk_with_admission(
    state: Arc<AppState>,
    upload_id: String,
    headers: axum::http::HeaderMap,
    body: Body,
    verify_session: impl FnOnce() -> Result<tokio::sync::OwnedSemaphorePermit>,
    admission: impl std::future::Future<Output = Result<tokio::sync::OwnedSemaphorePermit>>,
) -> Response {
    let content_range = match headers
        .get(header::CONTENT_RANGE)
        .and_then(|value| value.to_str().ok())
    {
        Some(value) => value.to_string(),
        None => {
            return resumable_error_response(resumable::ResumableError::BadRequest(
                "Content-Range header required".to_string(),
            ))
        }
    };

    let authorization = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok());
    if resumable::parse_bearer_token(authorization).is_none() {
        return resumable_error_response(resumable::ResumableError::Unauthorized(
            "Bearer upload token required".to_string(),
        ));
    }

    let manager = resumable_manager(state.as_ref());
    {
        // Bound provider lookups before token ownership is known. Release this
        // permit before entering the authenticated upload queue.
        let _verification = match verify_session() {
            Ok(permit) => permit,
            Err(_) => return upload_busy_response(),
        };
        if let Err(error) = manager.head_session(&upload_id, authorization).await {
            return resumable_error_response(error);
        }
    }

    let _permit = match admission.await {
        Ok(permit) => permit,
        Err(_) => return upload_busy_response(),
    };
    let chunk = match collect_body_bytes(body).await {
        Ok(bytes) => bytes,
        Err(error) => {
            return resumable_error_response(resumable::ResumableError::BadRequest(format!(
                "Failed to read request body: {}",
                error
            )))
        }
    };

    match manager
        .upload_chunk(&upload_id, authorization, &content_range, chunk)
        .await
    {
        Ok(status) => build_session_status_response(status),
        Err(error) => resumable_error_response(error),
    }
}

async fn handle_resumable_complete(
    State(state): State<Arc<AppState>>,
    Path(upload_id): Path<String>,
    headers: axum::http::HeaderMap,
) -> Response {
    if let Err(error) = video_processing::VideoProcessing::for_upload(&headers, &state).await {
        return resumable_error_response(resumable::ResumableError::BadRequest(error.to_string()));
    }
    let auth_event = match validate_auth(&headers, "upload") {
        Ok(event) => event,
        Err(error) => return auth_error_response(error),
    };

    let manager = resumable_manager(state.as_ref());
    let mut result = match manager
        .complete_authorized_session(&upload_id, &auth_event)
        .await
    {
        Ok(response) => {
            if !response.processing_via_outbox {
                spawn_nsfw_scan(
                    &state,
                    &response.sha256,
                    &response.content_type,
                    response.newly_stored,
                );
            }
            (StatusCode::OK, Json(response)).into_response()
        }
        Err(error) => resumable_error_response(error),
    };
    if state.original_write.is_some() {
        result.headers_mut().insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static("private, no-store"),
        );
    }
    result
}

async fn handle_resumable_abort(
    State(state): State<Arc<AppState>>,
    Path(upload_id): Path<String>,
    headers: axum::http::HeaderMap,
) -> Response {
    let manager = resumable_manager(state.as_ref());
    match manager
        .abort_session(
            &upload_id,
            headers
                .get(header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok()),
        )
        .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => resumable_error_response(error),
    }
}

async fn process_upload(
    state: Arc<AppState>,
    headers: axum::http::HeaderMap,
    body: Body,
) -> Result<UploadResponse> {
    let video_processing = video_processing::VideoProcessing::for_upload(&headers, &state).await?;
    // Validate auth
    let auth_event = validate_auth(&headers, "upload")?;
    let permit = Arc::new(resources::acquire().await?);

    // Get content type
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream")
        .to_string();

    // Stream body while hashing (with owner metadata for durability)
    let StoredUpload {
        sha256: sha256_hash,
        size,
        derivative_bytes: all_bytes,
        newly_stored,
        spooled_dimensions,
        storage: upload_storage,
        thumbnail_finalization,
        processing_outbox,
    } = stream_to_gcs_with_hash(
        &state.media_storage,
        state.processing_outbox.as_ref(),
        &content_type,
        body,
        &auth_event.pubkey,
        state
            .original_write
            .as_ref()
            .map(|runtime| (runtime, &auth_event)),
    )
    .await?;

    let all_bytes = Bytes::from(all_bytes);

    // GCS retains best-effort thumbnails. Protected dual requests cannot
    // finalize until their exact original and thumbnail copies are recorded.
    let thumbnail_url = if (thumbnail::is_video_type(&content_type)
        || thumbnail_finalization.is_some())
        && !all_bytes.is_empty()
    {
        match extract_and_upload_thumbnail(
            &upload_storage,
            &state.config.cdn_base_url,
            &sha256_hash,
            all_bytes.clone(),
            Some(permit.clone()),
        )
        .await
        {
            Ok(thumbnail) => {
                if let Some((reservation, originals)) = thumbnail_finalization {
                    let outbox = processing_outbox.as_ref().ok_or(outbox::ThumbnailPending)?;
                    outbox
                        .record_thumbnail(
                            &sha256_hash,
                            &auth_event.pubkey,
                            &reservation,
                            originals.clone(),
                            thumbnail.verified,
                        )
                        .await
                        .map_err(|_| outbox::ThumbnailPending)?;
                    outbox
                        .enqueue_upload(
                            &sha256_hash,
                            size,
                            &content_type,
                            &auth_event.pubkey,
                            originals,
                        )
                        .await
                        .map_err(|_| outbox::ThumbnailPending)?;
                }
                info!("Generated thumbnail for {}", sha256_hash);
                Some(thumbnail.url)
            }
            Err(e) => {
                if thumbnail_finalization.is_some() {
                    return Err(outbox::ThumbnailPending.into());
                }
                error!("Thumbnail extraction failed for {}: {}", sha256_hash, e);
                None
            }
        }
    } else {
        None
    };

    // Probe video dimensions (non-blocking - failures don't fail the upload)
    let dim = if spooled_dimensions.is_some() {
        spooled_dimensions
    } else if thumbnail::is_video_type(&content_type) && !all_bytes.is_empty() {
        match probe_video_dimensions(&all_bytes).await {
            Ok(d) => {
                info!("Probed video dimensions for {}: {}", sha256_hash, d);
                Some(d)
            }
            Err(e) => {
                error!("Video probe failed for {}: {}", sha256_hash, e);
                None
            }
        }
    } else {
        None
    };

    // Trigger HLS transcoding for videos (fire-and-forget)
    if video_processing != video_processing::VideoProcessing::CopyOnly
        && processing_outbox.is_none()
        && thumbnail::is_video_type(&content_type)
    {
        let admission_credential = state.config.transcode_admission_credential.clone();
        let transcoder_url = if admission_credential.is_some() {
            Some(HETZNER_TRANSCODE_ORIGIN)
        } else {
            state.config.transcoder_url.as_deref()
        };
        if let Some(transcoder_url) = transcoder_url {
            // Spawn background task to trigger transcoder - don't block upload response
            let transcoder_url = transcoder_url.to_owned();
            let hash = sha256_hash.clone();
            let owner = auth_event.pubkey.clone();
            tokio::spawn(async move {
                if let Err(e) =
                    trigger_transcoding(&transcoder_url, &hash, &owner, admission_credential).await
                {
                    error!("Failed to trigger transcoding for {}: {}", hash, e);
                }
            });
        } else {
            info!(
                "TRANSCODER_URL not configured, skipping HLS transcoding for {}",
                sha256_hash
            );
        }
    }

    // Trigger transcript generation for transcribable media (audio/video)
    if processing_outbox.is_none() && is_transcribable_type(&content_type) {
        if let Some(ref transcriber_url) = state.config.transcriber_url {
            let transcriber_url = transcriber_url.clone();
            let hash = sha256_hash.clone();
            let owner = auth_event.pubkey.clone();
            tokio::spawn(async move {
                if let Err(e) = trigger_transcription(&transcriber_url, &hash, &owner).await {
                    error!("Failed to trigger transcription for {}: {}", hash, e);
                }
            });
        } else {
            info!(
                "TRANSCRIBER_URL not configured, skipping transcript generation for {}",
                sha256_hash
            );
        }
    }

    if processing_outbox.is_none() {
        spawn_nsfw_scan(&state, &sha256_hash, &content_type, newly_stored);
    }

    // Build response
    let extension = get_extension(&content_type);
    let uploaded = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();

    Ok(UploadResponse {
        sha256: sha256_hash.clone(),
        size,
        content_type,
        uploaded,
        url: format!(
            "{}/{}.{}",
            state.config.cdn_base_url, sha256_hash, extension
        ),
        thumbnail_url,
        dim,
    })
}

struct StoredUpload {
    sha256: String,
    size: u64,
    derivative_bytes: Vec<u8>,
    newly_stored: bool,
    spooled_dimensions: Option<String>,
    storage: storage::MediaStorage,
    thumbnail_finalization: Option<(outbox::ThumbnailReservation, Vec<storage::ObjectRef>)>,
    processing_outbox: Option<outbox::ProcessingOutbox>,
}

async fn stream_to_gcs_with_hash(
    client: &storage::MediaStorage,
    outbox: Option<&outbox::ProcessingOutbox>,
    content_type: &str,
    body: Body,
    owner: &str,
    original: Option<(&original_write::Runtime, &NostrEvent)>,
) -> Result<StoredUpload> {
    use tokio::io::AsyncWriteExt;
    let spool = NamedTempFile::new()?;
    let mut file = tokio::fs::File::from_std(spool.reopen()?);
    let mut stream = body.into_data_stream();
    let mut hasher = Sha256::new();
    let mut total_size = 0u64;
    while let Some(chunk_result) = stream.next().await {
        let chunk = chunk_result.map_err(|_| anyhow!("Failed to receive upload bytes"))?;
        total_size = total_size
            .checked_add(chunk.len() as u64)
            .ok_or_else(|| anyhow!("Upload size overflow"))?;
        resources::check_size(total_size)?;
        hasher.update(&chunk);
        file.write_all(&chunk).await?;
    }
    file.flush().await?;
    let sha256_hash = hex::encode(hasher.finalize());
    if let Some((original, auth)) = original {
        if auth.pubkey != owner {
            return Err(original_write::Error::Invalid.into());
        }
        original
            .prepare_direct(auth, &sha256_hash, total_size, content_type)
            .await?;
        return Err(original_write::Error::Unavailable.into());
    }
    let resolved = outbox::resolve_admission(
        client,
        outbox,
        &sha256_hash,
        total_size,
        content_type,
        owner,
        true,
    )
    .await?;
    let client = resolved.storage;
    let thumbnail_reservation = resolved.thumbnail;
    let selected_outbox = resolved.processing_outbox;
    let outbox = selected_outbox.as_ref();
    let written = client
        .put_file(&sha256_hash, spool.path(), content_type, Some(owner))
        .await?;
    let thumbnail_finalization =
        thumbnail_reservation.map(|reservation| (reservation, written.objects.clone()));
    if let Some(outbox) = outbox.filter(|_| thumbnail_finalization.is_none()) {
        outbox
            .enqueue_upload(
                &sha256_hash,
                total_size,
                content_type,
                owner,
                written.objects,
            )
            .await?;
    }
    // Keep the legacy synchronous-thumbnail size range without buffering larger
    // originals. Probing a spool needs no whole-video allocation or consumer.
    let spooled_dimensions = if thumbnail::is_video_type(content_type)
        && total_size > thumbnail::MAX_SYNC_VIDEO_BYTES as u64
        && outbox.is_none()
    {
        probe_video_dimensions_path(spool.path()).await.ok()
    } else {
        None
    };
    let derivative_bytes = if (thumbnail::is_video_type(content_type)
        || thumbnail_finalization.is_some())
        && total_size <= thumbnail::MAX_SYNC_VIDEO_BYTES as u64
    {
        let original = tokio::fs::read(spool.path()).await?;
        match sanitize_video(&original).await {
            Ok(bytes) => bytes,
            Err(_) => original,
        }
    } else {
        Vec::new()
    };
    Ok(StoredUpload {
        sha256: sha256_hash,
        size: total_size,
        derivative_bytes,
        newly_stored: written.newly_stored,
        spooled_dimensions,
        storage: client,
        thumbnail_finalization,
        processing_outbox: outbox.cloned(),
    })
}

#[derive(Debug, Serialize)]
struct DetectorRequest<'a> {
    url: &'a str,
    mime_type: &'a str,
    sha256: &'a str,
    signals: [&'static str; 1],
}

/// Start one evidence-only NSFW scan after a new video is durably stored.
///
/// Repeated direct uploads and repeated resumable completion calls do not
/// resubmit the same content. The detector computes the hash again before it
/// publishes evidence, so the upload server's claim is never trusted blindly.
fn spawn_nsfw_scan(state: &Arc<AppState>, sha256: &str, content_type: &str, newly_stored: bool) {
    if !newly_stored || !thumbnail::is_video_type(content_type) {
        return;
    }
    let Some(detector_base_url) = state.config.ai_detector_base_url.clone() else {
        info!(
            "AI_DETECTOR_BASE_URL not configured, skipping NSFW scan for {}",
            sha256
        );
        return;
    };

    let video_url = format!(
        "{}/{}",
        state.config.cdn_base_url.trim_end_matches('/'),
        sha256
    );
    let hash = sha256.to_string();
    let mime_type = content_type.to_string();
    let client = state.http_client.clone();

    tokio::spawn(async move {
        match trigger_nsfw_scan(&client, &detector_base_url, &video_url, &hash, &mime_type).await {
            Ok(signal_state) => info!("NSFW scan for {} returned {}", hash, signal_state),
            Err(error) => warn!("NSFW scan failed for {}: {}", hash, error),
        }
    });
}

async fn trigger_nsfw_scan(
    client: &reqwest::Client,
    detector_base_url: &str,
    video_url: &str,
    sha256: &str,
    mime_type: &str,
) -> Result<String> {
    let response = client
        .post(format!(
            "{}/detect",
            detector_base_url.trim_end_matches('/')
        ))
        .json(&DetectorRequest {
            url: video_url,
            mime_type,
            sha256,
            signals: ["nsfw"],
        })
        .send()
        .await
        .map_err(|error| anyhow!("detector request failed: {}", error))?;

    let status = response.status();
    if !status.is_success() {
        return Err(anyhow!("detector returned HTTP {}", status));
    }

    let payload: serde_json::Value = response
        .json()
        .await
        .map_err(|error| anyhow!("detector returned invalid JSON: {}", error))?;
    let signal_state = payload
        .pointer("/signals/nsfw/state")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| anyhow!("detector response omitted signals.nsfw.state"))?;

    match signal_state {
        // `skipped` is the detector's documented answer for a signal whose
        // model is not configured. It is explicitly not an error there, so it
        // must not be reported as a failed scan here.
        "detected" | "absent" | "skipped" => Ok(signal_state.to_string()),
        other => Err(anyhow!("detector NSFW signal returned {}", other)),
    }
}

struct StoredThumbnail {
    url: String,
    verified: outbox::VerifiedThumbnail,
}

/// Extract or reuse a thumbnail, verifying every recorded destination.
async fn extract_and_upload_thumbnail(
    client: &storage::MediaStorage,
    cdn_base_url: &str,
    hash: &str,
    video_data: Bytes,
    upload_permit: Option<Arc<tokio::sync::OwnedSemaphorePermit>>,
) -> Result<StoredThumbnail> {
    let thumb_path = format!("{}.jpg", hash);
    let bytes = if client.stat(&thumb_path).await?.is_some() {
        // Reuse a prior valid thumbnail rather than comparing a regenerated
        // JPEG (which may differ by input preparation or encoder version).
        // This explicit upload retry can still repair a missing dual replica.
        client.read(&thumb_path).await?
    } else {
        let extracted = run_blocking_with_permit(upload_permit, move || {
            thumbnail::extract_thumbnail(&video_data)
        })
        .await?
        .0;
        Bytes::from(extracted.data)
    };
    let sha256 = hex::encode(Sha256::digest(&bytes));
    let size = bytes.len() as u64;
    let written = client
        .put_derivative(&thumb_path, bytes, "image/jpeg")
        .await?;
    Ok(StoredThumbnail {
        url: format!("{}/{}.jpg", cdn_base_url, hash),
        verified: outbox::VerifiedThumbnail {
            sha256,
            size,
            objects: written.objects,
        },
    })
}

fn media_source_candidates(hash: &str) -> [String; 3] {
    [
        hash.to_string(),
        format!("{}/hls/stream_720p.ts", hash),
        format!("{}/hls/stream_480p.ts", hash),
    ]
}

// Intake-only outboxes would suppress the existing processing hooks. Those hooks
// still run without GCS backups, so their consumers must be able to read B2.
fn validate_processing_policy(
    mode: storage::WriteMode,
    has_url: bool,
    has_token: bool,
) -> Result<()> {
    if mode == storage::WriteMode::B2Primary && (has_url || has_token) {
        return Err(anyhow!("b2_primary requires legacy processing: leave MEDIA_FINALIZED_URL and MEDIA_FINALIZED_TOKEN unset"));
    }
    Ok(())
}

fn recorded_write_mode(
    objects: &[storage::ObjectRef],
    fallback: storage::WriteMode,
) -> storage::WriteMode {
    let gcs = objects
        .iter()
        .any(|object| object.provider == storage::StorageProvider::Gcs);
    let b2 = objects
        .iter()
        .any(|object| object.provider == storage::StorageProvider::B2);
    match (gcs, b2) {
        (true, true) => storage::WriteMode::Dual,
        (true, false) => storage::WriteMode::Gcs,
        (false, true) => storage::WriteMode::B2,
        _ => fallback,
    }
}

async fn thumbnail_storage(
    state: &AppState,
    hash: &str,
) -> Result<(storage::MediaStorage, Option<storage::VerifiedOriginal>)> {
    if let Some(primary) = state.media_storage.thumbnail_primary(hash).await? {
        return Ok(primary);
    }
    let history = match &state.processing_outbox {
        Some(outbox) => outbox.source_history(hash).await?,
        None => outbox::historical_source_history(&state.media_storage, hash).await?,
    };
    let objects = history.objects;
    if objects.is_empty() {
        return Ok((state.media_storage.for_recorded_write(hash).await?, None));
    }
    for object in &objects {
        let valid = match object.provider {
            storage::StorageProvider::Gcs => object.bucket == state.media_storage.gcs_bucket(),
            storage::StorageProvider::B2 => {
                Some(object.bucket.as_str()) == state.media_storage.b2_bucket()
            }
        };
        if !valid {
            return Err(anyhow!("Recorded derivative storage mapping changed"));
        }
    }
    let storage = state.media_storage.with_mode(if history.explicit_primary {
        storage::WriteMode::B2Primary
    } else {
        recorded_write_mode(&objects, state.media_storage.mode)
    })?;
    Ok((storage, None))
}

async fn run_blocking_with_permit<P, T, F>(permit: P, work: F) -> Result<(T, P)>
where
    P: Send + 'static,
    T: Send + 'static,
    F: FnOnce() -> Result<T> + Send + 'static,
{
    tokio::task::spawn_blocking(move || work().map(|value| (value, permit)))
        .await
        .map_err(|e| anyhow!("Thumbnail extraction task panicked: {}", e))
        .and_then(|res| res)
}

/// What the cache check found for a thumbnail request.
enum CachedThumbnail {
    /// Answer the request with this response: the cached image or a 502.
    Respond(Response),
    /// No stored copy exists; generate one and store it.
    Missing,
    /// No stored copy exists, but the lookup succeeded only after a retry in
    /// legacy unfenced B2 mode. Generate and serve without storing.
    MissingAfterRetry,
    /// A stored copy exists but cannot be served. Generate one to serve.
    Unreadable,
}

async fn read_cached_thumbnail_response(
    media_storage: &storage::MediaStorage,
    thumb_path: &str,
    request_id: &str,
) -> CachedThumbnail {
    match media_storage.stat_for_read(thumb_path).await {
        Ok((Some(stored), _)) => match media_storage
            .read_derivative_with_stat(thumb_path, &stored)
            .await
        {
            Ok(data) => CachedThumbnail::Respond(
                (StatusCode::OK, [(header::CONTENT_TYPE, "image/jpeg")], data).into_response(),
            ),
            // The stored copy exists but cannot be served, for example because
            // its B2 write record was left unfinished. That state does not clear
            // by itself, so a 502 here would repeat for every later request.
            // Regenerate instead.
            Err(e) => {
                warn!(
                    request_id = %request_id,
                    thumb_path = %thumb_path,
                    mode = ?media_storage.mode,
                    error = %e,
                    "Thumbnail cache read failed; attempting regeneration"
                );
                CachedThumbnail::Unreadable
            }
        },
        // In legacy unfenced `b2` mode, a 404 learned only after retrying HEAD
        // must not trigger a PUT. In `b2_primary`, recorded thumbnails are
        // fenced by GCS admission, and unrecorded B2-only thumbnails without a
        // coordination database still run `b2.put`'s unretried pre-write HEAD
        // and intentionally permit retried writes (see docs/deployment.md).
        Ok((None, true)) if media_storage.mode == storage::WriteMode::B2 => {
            CachedThumbnail::MissingAfterRetry
        }
        Ok((None, _)) => CachedThumbnail::Missing,
        Err(e) if media_storage.mode == storage::WriteMode::Gcs => {
            warn!(
                request_id = %request_id,
                thumb_path = %thumb_path,
                error = %e,
                "Thumbnail cache lookup failed; attempting regeneration"
            );
            CachedThumbnail::Missing
        }
        Err(e) => {
            error!(
                request_id = %request_id,
                thumb_path = %thumb_path,
                mode = ?media_storage.mode,
                error = %e,
                "Thumbnail cache lookup failed; returning 502"
            );
            CachedThumbnail::Respond(StatusCode::BAD_GATEWAY.into_response())
        }
    }
}

/// Whether a thumbnail regenerated after this cache result may be written.
/// GCS mode keeps its existing store attempt, which compares against an
/// existing object and only creates one that is absent, so it never replaces
/// a stored copy. In B2, dual and B2-primary modes an existing copy that
/// cannot be read may belong to a write whose outcome is still unknown, and
/// reads never repair storage, so the regenerated image is served without
/// being stored rather than risking a second provider write. In legacy B2 mode
/// without an admission fence, a miss learned only after retrying HEAD also
/// skips storing so a retried lookup never decides a PUT.
fn may_store_regenerated(mode: storage::WriteMode, cached: &CachedThumbnail) -> bool {
    match cached {
        CachedThumbnail::Missing => true,
        CachedThumbnail::MissingAfterRetry => false,
        CachedThumbnail::Unreadable => mode == storage::WriteMode::Gcs,
        CachedThumbnail::Respond(_) => false,
    }
}

/// Store a generated thumbnail using the original upload policy. A failed
/// save is logged and the caller still serves the generated bytes: a
/// thumbnail is a derivative that can always be regenerated, and Blossom
/// passes the response through to the viewer without treating it as stored.
/// Returning 502 instead would repeat forever for a thumbnail whose write
/// record is stuck awaiting reconciliation.
async fn store_generated_thumbnail(
    media_storage: &storage::MediaStorage,
    thumb_path: &str,
    data: &[u8],
    request_id: &str,
) {
    if let Err(e) = media_storage
        .put_derivative(thumb_path, Bytes::copy_from_slice(data), "image/jpeg")
        .await
    {
        warn!(
            request_id = %request_id,
            thumb_path = %thumb_path,
            mode = ?media_storage.mode,
            error = %e,
            "Thumbnail storage failed; returning generated image without a persistence claim"
        );
    }
}

/// 404 for a thumbnail whose video can't be found. A request refused for a
/// missing service token gets this same response, so a refusal reveals nothing.
fn thumbnail_not_found() -> Response {
    (
        StatusCode::NOT_FOUND,
        [(header::CONTENT_TYPE, "application/json")],
        Json(ErrorResponse {
            error: "Video not found".to_string(),
        })
        .into_response(),
    )
        .into_response()
}

fn attach_thumbnail_cache_headers(response: &mut Response) {
    // Once a token decides who gets a thumbnail (or on `/thumbnail/auth-check`),
    // no shared cache in front of this host may store any answer, so every
    // response is private and varies on the token header.
    let headers = response.headers_mut();
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
    headers.append(
        header::VARY,
        HeaderValue::from_static(thumbnail_auth::HEADER),
    );
}

/// Non-destructive credential check for `backfill-thumbnails.py` before it
/// deletes stored JPEGs. Positively distinguishes open mode vs a verified token
/// without touching storage or mutating rollout counters.
async fn handle_thumbnail_auth_check(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
) -> Response {
    let mut response = match &state.config.thumbnail_auth {
        thumbnail_auth::Policy::Open => (
            StatusCode::NO_CONTENT,
            [(thumbnail_auth::AUTH_STATUS_HEADER, "open")],
        )
            .into_response(),
        thumbnail_auth::Policy::Observe(_) | thumbnail_auth::Policy::Required(_) => {
            if state.config.thumbnail_auth.verify_presented_token(&headers) {
                (
                    StatusCode::NO_CONTENT,
                    [(thumbnail_auth::AUTH_STATUS_HEADER, "verified")],
                )
                    .into_response()
            } else {
                thumbnail_not_found()
            }
        }
    };
    attach_thumbnail_cache_headers(&mut response);
    response
}

/// On-demand thumbnail generation endpoint
/// Resolves the recorded original, generates a thumbnail, and preserves its storage policy.
async fn handle_thumbnail_generate(
    State(state): State<Arc<AppState>>,
    Path(hash): Path<String>,
    headers: axum::http::HeaderMap,
) -> Response {
    let guarded = !matches!(state.config.thumbnail_auth, thumbnail_auth::Policy::Open);
    let mut response = thumbnail_response(state, hash, headers)
        .await
        .into_response();
    if guarded {
        attach_thumbnail_cache_headers(&mut response);
    }
    response
}

async fn thumbnail_response(
    state: Arc<AppState>,
    hash: String,
    headers: axum::http::HeaderMap,
) -> impl IntoResponse {
    // Blossom decides who may see a thumbnail before it calls this route, so
    // the only caller that should reach storage is the one holding Blossom's
    // service token. Check it first: a refused caller gets the same 404 as a
    // missing video, before any cache read or generation (issue #52).
    let request_id = request_log::correlation_id(&headers);
    match state.config.thumbnail_auth.decide(&headers) {
        thumbnail_auth::Decision::Allow => {}
        thumbnail_auth::Decision::AllowUnauthenticated(reason) => {
            info!(
                request_id = %request_id,
                reason = reason.label(),
                "Thumbnail served without a valid service token (not yet required)"
            );
        }
        thumbnail_auth::Decision::Reject(_) => return thumbnail_not_found(),
    }

    // Validate hash format (64 hex characters)
    if hash.len() != 64 || !hash.chars().all(|c| c.is_ascii_hexdigit()) {
        return (
            StatusCode::BAD_REQUEST,
            [(header::CONTENT_TYPE, "application/json")],
            Json(ErrorResponse {
                error: "Invalid hash format".to_string(),
            })
            .into_response(),
        )
            .into_response();
    }

    let hash = hash.to_lowercase();
    let (media_storage, verified) = match thumbnail_storage(&state, &hash).await {
        Ok(storage) => storage,
        Err(e) => {
            error!(
                request_id = %request_id,
                hash = %hash,
                configured_mode = ?state.media_storage.mode,
                error = %e,
                "Failed to resolve thumbnail storage; returning 502"
            );
            return StatusCode::BAD_GATEWAY.into_response();
        }
    };
    // First check if thumbnail already exists
    let thumb_path = format!("{}.jpg", hash);
    let cached = read_cached_thumbnail_response(&media_storage, &thumb_path, &request_id).await;
    let mut store = match cached {
        CachedThumbnail::Respond(response) => return response,
        ref cached => may_store_regenerated(media_storage.mode, cached),
    };

    // Cache hits do not occupy expensive thumbnail generation admission.
    let permit = match resources::acquire_thumbnail().await {
        Ok(permit) => permit,
        Err(_) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                [(header::RETRY_AFTER, "5")],
            )
                .into_response()
        }
    };
    // Re-check after waiting so a burst for the same hash reuses the generated
    // thumbnail written by an earlier request instead of re-running ffmpeg.
    // Skip it when the first check found a copy nobody will store over: no
    // request can make it readable, and reading it again would hold this slot
    // through another slow B2 read.
    if store {
        match read_cached_thumbnail_response(&media_storage, &thumb_path, &request_id).await {
            CachedThumbnail::Respond(response) => {
                drop(permit);
                return response;
            }
            ref cached => store &= may_store_regenerated(media_storage.mode, cached),
        }
    }
    // Download the original blob, or fall back to the best available HLS transport stream.
    let permit = Arc::new(permit);
    let input = match thumbnail_source::download(
        &media_storage,
        state.processing_outbox.as_ref(),
        &hash,
        verified.as_ref(),
        &permit,
    )
    .await
    {
        Ok(result) => result,
        Err(thumbnail_source::DownloadError::TransientStorage(e)) => {
            error!(
                request_id = %request_id,
                hash = %hash,
                mode = ?media_storage.mode,
                error = %e,
                "Transient storage error downloading video for thumbnail; returning 502"
            );
            return StatusCode::BAD_GATEWAY.into_response();
        }
        Err(thumbnail_source::DownloadError::NotFound(e)) => {
            error!("Failed to download video {}: {}", hash, e);
            return thumbnail_not_found();
        }
    };
    let thumb_result = match input {
        thumbnail_source::Input::Extracted(frame) => frame,
        thumbnail_source::Input::Full(video_data) => {
            match run_blocking_with_permit(permit.clone(), move || {
                thumbnail::extract_thumbnail(&video_data)
            })
            .await
            {
                Ok((result, _)) => result,
                Err(e) => {
                    error!("Failed to generate thumbnail for {}: {}", hash, e);
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        [(header::CONTENT_TYPE, "application/json")],
                        Json(ErrorResponse {
                            error: "Failed to generate thumbnail".to_string(),
                        })
                        .into_response(),
                    )
                        .into_response();
                }
            }
        }
    };

    // Store the thumbnail using the original upload policy, unless an existing
    // copy could not be read or a legacy B2 miss required a retry.
    if store {
        store_generated_thumbnail(&media_storage, &thumb_path, &thumb_result.data, &request_id)
            .await;
    } else {
        warn!(
            request_id = %request_id,
            thumb_path = %thumb_path,
            mode = ?media_storage.mode,
            "Serving regenerated thumbnail without storing it; cache state does not allow a write"
        );
    }

    info!("Generated on-demand thumbnail for {}", hash);

    // Return the thumbnail image
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "image/jpeg")],
        thumb_result.data,
    )
        .into_response()
}

fn new_temp_media_path(suffix: &str) -> Result<tempfile::TempPath> {
    NamedTempFile::with_suffix(suffix)
        .map(|file| file.into_temp_path())
        .map_err(|e| anyhow!("Failed to create temp file {}: {}", suffix, e))
}

/// Sanitize a video file by remuxing with ffmpeg
/// This strips invalid MP4 atoms (e.g. malformed clap boxes from iPhone),
/// ensures faststart (moov before mdat), and produces a web-compatible MP4.
/// Uses -c copy so it's lossless and fast (no re-encoding).
async fn sanitize_video(input_bytes: &[u8]) -> Result<Vec<u8>> {
    use tokio::process::Command;

    let input_path = new_temp_media_path(".mp4")?;
    let output_path = new_temp_media_path(".mp4")?;

    // Write input to temp file
    tokio::fs::write(&input_path, input_bytes)
        .await
        .map_err(|e| anyhow!("Failed to write temp input: {}", e))?;

    // Remux with ffmpeg: -c copy (no re-encode), +faststart (moov at front)
    let output = Command::new("ffmpeg")
        .args([
            "-y", // Overwrite output
            "-v",
            "warning", // Only show warnings/errors
            "-i",
            input_path.to_str().unwrap(),
            "-c",
            "copy", // Copy streams without re-encoding
            "-movflags",
            "+faststart", // Put moov atom at front
            output_path.to_str().unwrap(),
        ])
        .output()
        .await
        .map_err(|e| anyhow!("Failed to run ffmpeg: {}", e))?;

    // Clean up input
    let _ = input_path.close();

    if !output.status.success() {
        let _ = output_path.close();
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(anyhow!("ffmpeg sanitize failed: {}", stderr));
    }

    // Read sanitized output
    let sanitized = tokio::fs::read(&output_path)
        .await
        .map_err(|e| anyhow!("Failed to read sanitized output: {}", e))?;

    // Clean up output
    let _ = output_path.close();

    Ok(sanitized)
}

/// Probe video data with ffprobe to get display dimensions (respecting rotation metadata).
/// Returns "WIDTHxHEIGHT" string suitable for the Nostr `dim` imeta tag.
async fn probe_video_dimensions(video_bytes: &[u8]) -> Result<String> {
    let probe_path = new_temp_media_path(".mp4")?;

    // Write to temp file for ffprobe
    tokio::fs::write(&probe_path, video_bytes)
        .await
        .map_err(|e| anyhow!("Failed to write temp file for probe: {}", e))?;

    probe_video_dimensions_path(&probe_path).await
}

async fn probe_video_dimensions_path(probe_path: &std::path::Path) -> Result<String> {
    use tokio::process::Command;

    let output = Command::new("ffprobe")
        .args([
            "-v",
            "quiet",
            "-print_format",
            "json",
            "-show_streams",
            "-select_streams",
            "v:0",
            probe_path.to_str().unwrap(),
        ])
        .output()
        .await
        .map_err(|e| anyhow!("Failed to run ffprobe: {}", e))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(anyhow!("ffprobe failed: {}", stderr));
    }

    let json: serde_json::Value = serde_json::from_slice(&output.stdout)
        .map_err(|e| anyhow!("Failed to parse ffprobe output: {}", e))?;

    let stream = json["streams"]
        .as_array()
        .and_then(|s| s.first())
        .ok_or_else(|| anyhow!("No video stream found"))?;

    let width = stream["width"].as_u64().unwrap_or(0) as u32;
    let height = stream["height"].as_u64().unwrap_or(0) as u32;

    if width == 0 || height == 0 {
        return Err(anyhow!("Could not determine video dimensions"));
    }

    // Check rotation from tags (older FFmpeg / older files)
    let mut rotation: i32 = stream["tags"]["rotate"]
        .as_str()
        .and_then(|r| r.parse().ok())
        .unwrap_or(0);

    // Check side_data_list for Display Matrix rotation (newer FFmpeg)
    if rotation == 0 {
        if let Some(side_data) = stream["side_data_list"].as_array() {
            for sd in side_data {
                if sd["side_data_type"].as_str() == Some("Display Matrix") {
                    if let Some(r) = sd["rotation"].as_f64() {
                        rotation = r.round() as i32;
                    } else if let Some(r) =
                        sd["rotation"].as_str().and_then(|s| s.parse::<f64>().ok())
                    {
                        rotation = r.round() as i32;
                    }
                }
            }
        }
    }

    let rotation_abs = rotation.unsigned_abs() % 360;

    // Compute display dimensions (after applying rotation)
    let (display_width, display_height) = if rotation_abs == 90 || rotation_abs == 270 {
        (height, width)
    } else {
        (width, height)
    };

    Ok(format!("{}x{}", display_width, display_height))
}

#[cfg(test)]
#[allow(clippy::items_after_test_module)]
mod tests {
    use super::{
        build_router, build_session_status_response, compute_event_id,
        cors_allowed_request_headers, cors_exposed_upload_headers, decode_auth_event,
        get_extension, handle_transcribe, is_transcribable_type, log_request,
        media_source_candidates, new_temp_media_path, proxy_transcribe_audio,
        resolve_resumable_chunk_size, server_tag_host, service_log_directive, transcribe_audio_url,
        transcribe_server_tag_allowed, trigger_nsfw_scan, AppState, Config, GcsClient, NostrEvent,
        TranscribeParams, BLOSSOM_AUTH_KIND, TRANSCRIBE_SHED_RETRY_AFTER,
    };
    use crate::request_log;
    use crate::resumable;
    use axum::body::Body;
    use axum::extract::State;
    use axum::http::{header, HeaderValue, Request, StatusCode};
    use axum::{routing::get, routing::post, Json, Router};
    use google_cloud_storage::client::ClientConfig;
    use k256::schnorr::{signature::hazmat::PrehashSigner, SigningKey};
    use std::sync::Arc;
    use std::time::{SystemTime, UNIX_EPOCH};
    use tower::ServiceExt;
    use tracing_subscriber::EnvFilter;

    use crate::storage;

    pub(crate) static ADMISSION_TEST_MUTEX: tokio::sync::Mutex<()> =
        tokio::sync::Mutex::const_new(());

    #[test]
    fn unauthenticated_migration_owner_is_not_registration_authority() {
        let owner = "a".repeat(64);
        assert_eq!(super::migration_owner(Some(&owner), true), None);
        assert_eq!(
            super::migration_owner(Some(&owner), false),
            Some(owner.as_str())
        );
    }

    #[test]
    fn retryable_session_errors_have_a_backoff_header() {
        let response =
            super::resumable_error_response(resumable::ResumableError::Unavailable("busy".into()));
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()[header::RETRY_AFTER], "5");
    }

    #[tokio::test]
    async fn maintenance_requests_cannot_take_upload_admission() {
        let _guard = ADMISSION_TEST_MUTEX.lock().await;
        let mut mirrors = Vec::new();
        while let Ok(permit) = crate::resources::acquire_mirror() {
            mirrors.push(permit);
        }
        let response = super::handle_migrate(
            State(test_state(None, 1)),
            Json(super::MigrateRequest {
                source_url: "https://not-requested.invalid".into(),
                expected_hash: None,
                owner: None,
            }),
        )
        .await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let thumbnail = crate::resources::try_acquire_thumbnail()
            .expect("mirrors cannot take thumbnail admission");
        drop(thumbnail);
        drop(mirrors);
    }

    #[test]
    fn mirror_host_allowlist_checks_the_domain_boundary() {
        assert!(super::mirror_host_matches("nostr.build", "nostr.build"));
        assert!(super::mirror_host_matches(
            "media.nostr.build",
            "nostr.build"
        ));
        assert!(!super::mirror_host_matches(
            "evilnostr.build",
            "nostr.build"
        ));
    }

    #[tokio::test]
    async fn mirror_fetch_total_deadline_includes_the_body() {
        use axum::body::Bytes;
        let app = Router::new().route(
            "/",
            get(|| async {
                Body::from_stream(futures::stream::once(async {
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                    Ok::<_, std::convert::Infallible>(Bytes::from_static(b"late"))
                }))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = super::mirror_http_client(std::time::Duration::from_millis(500)).unwrap();
        let result = async { client.get(endpoint).send().await?.bytes().await }.await;
        assert!(result.unwrap_err().is_timeout());
        server.abort();
    }

    #[tokio::test]
    async fn thumbnail_cache_hit_does_not_need_generation_admission() {
        use axum::{http::Uri, response::IntoResponse};
        let _guard = ADMISSION_TEST_MUTEX.lock().await;
        let mut permits = Vec::new();
        while let Ok(permit) = crate::resources::try_acquire_thumbnail() {
            permits.push(permit);
        }
        let app = Router::new().route("/*path", get(|uri: Uri| async move {
            if uri.path().contains("b2-primary-writes") {return (StatusCode::NOT_FOUND,Json(serde_json::json!({"error":{"code":404,"message":"missing","errors":[]}}))).into_response();}

            if uri.query().unwrap_or_default().contains("alt=media") { return "prior-jpeg".into_response(); }
            Json(serde_json::json!({"name":"fixture.jpg","bucket":"test-bucket","generation":"1","metageneration":"1","selfLink":"test","mediaLink":"test","etag":"test","id":"test","size":"10","contentType":"image/jpeg"})).into_response()
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut state = test_state(None, 1);
        Arc::get_mut(&mut state).unwrap().media_storage = storage::MediaStorage::new(
            storage::WriteMode::Gcs,
            Some(GcsClient::new(
                ClientConfig {
                    storage_endpoint: endpoint,
                    ..Default::default()
                }
                .anonymous(),
            )),
            "test-bucket".into(),
            None,
        )
        .unwrap();
        let response = super::handle_thumbnail_generate(
            State(state),
            axum::extract::Path("a".repeat(64)),
            axum::http::HeaderMap::new(),
        )
        .await
        .into_response();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        assert_eq!(&bytes[..], b"prior-jpeg");
        server.abort();
        drop(permits);
    }

    #[tokio::test]
    async fn b2_thumbnail_cache_lookup_failure_logs_the_cause_before_502() {
        use axum::response::IntoResponse;
        let _guard = ADMISSION_TEST_MUTEX.lock().await;
        let (capture, _log_guard) = capture_service_logs();
        let app = Router::new().fallback(|| async { StatusCode::INTERNAL_SERVER_ERROR });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let b2 = storage::B2Store::new(
            "test-bucket".into(),
            "us-west-004".into(),
            "key".into(),
            "secret".into(),
        )
        .unwrap()
        .with_endpoint(endpoint);
        let mut state = test_state(None, 1);
        Arc::get_mut(&mut state).unwrap().media_storage =
            storage::MediaStorage::new(storage::WriteMode::B2, None, String::new(), Some(b2))
                .unwrap();
        let hash = "a".repeat(64);
        let thumb_path = format!("{hash}.jpg");
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            request_log::REQUEST_ID_HEADER,
            "edge-lookup-502".parse().unwrap(),
        );

        let response =
            super::handle_thumbnail_generate(State(state), axum::extract::Path(hash), headers)
                .await
                .into_response();

        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        let logs = capture.contents();
        let line = logs
            .lines()
            .find(|line| line.contains("Thumbnail cache lookup failed; returning 502"))
            .unwrap_or_else(|| panic!("no lookup 502 log line in: {logs}"));
        for expected in [
            "request_id",
            "edge-lookup-502",
            "thumb_path",
            thumb_path.as_str(),
            "mode",
            "B2",
            "B2 request failed with HTTP 500",
        ] {
            assert!(line.contains(expected), "missing {expected:?} in: {line}");
        }
        server.abort();
    }

    #[tokio::test]
    async fn b2_thumbnail_cache_read_failure_falls_back_to_regeneration() {
        use axum::{http::Method, response::IntoResponse};
        let _guard = ADMISSION_TEST_MUTEX.lock().await;
        let (capture, _log_guard) = capture_service_logs();
        let app = Router::new().fallback(|method: Method| async move {
            if method == Method::HEAD {
                (
                    StatusCode::OK,
                    [
                        ("x-amz-version-id", "v1"),
                        ("content-length", "10"),
                        ("content-type", "image/jpeg"),
                    ],
                )
                    .into_response()
            } else {
                StatusCode::INTERNAL_SERVER_ERROR.into_response()
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let b2 = storage::B2Store::new(
            "test-bucket".into(),
            "us-west-004".into(),
            "key".into(),
            "secret".into(),
        )
        .unwrap()
        .with_endpoint(endpoint);
        let mut state = test_state(None, 1);
        Arc::get_mut(&mut state).unwrap().media_storage =
            storage::MediaStorage::new(storage::WriteMode::B2, None, String::new(), Some(b2))
                .unwrap();
        let thumb_path = format!("{}.jpg", "a".repeat(64));

        // The object exists but cannot be read back. Regenerating serves the
        // viewer a thumbnail instead of a 502, which for a copy that stays
        // unreadable (such as a B2-primary copy whose write record was left
        // unfinished) would repeat on every later request.
        let response = super::read_cached_thumbnail_response(
            &state.media_storage,
            &thumb_path,
            "edge-read-regen",
        )
        .await;

        assert!(
            matches!(response, super::CachedThumbnail::Unreadable),
            "unreadable cache should regenerate"
        );
        let logs = capture.contents();
        let line = logs
            .lines()
            .find(|line| line.contains("Thumbnail cache read failed; attempting regeneration"))
            .unwrap_or_else(|| panic!("no cache read regeneration log line in: {logs}"));
        for expected in [
            "request_id",
            "edge-read-regen",
            "thumb_path",
            thumb_path.as_str(),
            "mode",
            "B2",
            "B2 request failed with HTTP 500",
        ] {
            assert!(line.contains(expected), "missing {expected:?} in: {line}");
        }
        server.abort();
    }

    /// A tiny real MP4, so the thumbnail route can run its ffmpeg extraction.
    pub(crate) fn synthetic_test_video() -> Vec<u8> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("clip.mp4");
        let status = std::process::Command::new("ffmpeg")
            .args([
                "-loglevel",
                "error",
                "-f",
                "lavfi",
                "-i",
                "testsrc=size=64x64:rate=1:duration=1",
                "-pix_fmt",
                "yuv420p",
            ])
            .arg(&path)
            .status()
            .expect("ffmpeg is required for thumbnail route tests");
        assert!(status.success(), "ffmpeg could not build the test video");
        std::fs::read(path).unwrap()
    }

    /// Runs two thumbnail requests in dual mode where GCS holds the JPEG that
    /// regeneration produces but B2 has no copy, so the stored thumbnail
    /// cannot be verified. The first `hidden_lookups` GCS lookups of the JPEG
    /// report it missing. Returns the (GCS, B2) write counts.
    async fn dual_mode_unreadable_thumbnail_writes(hidden_lookups: usize) -> (usize, usize) {
        use axum::{
            body::Bytes as BodyBytes,
            http::{Method, Uri},
            response::IntoResponse,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};
        let _guard = ADMISSION_TEST_MUTEX.lock().await;
        let hash = "c".repeat(64);
        let video = Arc::new(synthetic_test_video());
        // GCS already holds exactly the JPEG regeneration produces, so a write
        // attempt would get past GCS and reach B2.
        let stored = Arc::new(crate::thumbnail::extract_thumbnail(&video).unwrap().data);
        let gcs_writes = Arc::new(AtomicUsize::new(0));
        let jpeg_lookups = Arc::new(AtomicUsize::new(0));
        let b2_writes = Arc::new(AtomicUsize::new(0));

        // GCS holds the original video and a stored JPEG; B2 has no copy of
        // the JPEG and fails every write, like a PUT whose outcome is unknown.
        let gcs_app = Router::new().fallback({
            let video = video.clone();
            let stored = stored.clone();
            let gcs_writes = gcs_writes.clone();
            let jpeg_lookups = jpeg_lookups.clone();
            let hash = hash.clone();
            move |method: Method, uri: Uri, _body: BodyBytes| {
                let video = video.clone();
                let stored = stored.clone();
                let gcs_writes = gcs_writes.clone();
                let jpeg_lookups = jpeg_lookups.clone();
                let hash = hash.clone();
                async move {
                    let path = uri.path().to_string();
                    let media = uri.query().unwrap_or_default().contains("alt=media");
                    if method != Method::GET {
                        gcs_writes.fetch_add(1, Ordering::SeqCst);
                        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
                    }
                    let (size, content_type, body): (usize, &str, Vec<u8>) =
                        if path.ends_with(&format!("{hash}.jpg")) {
                            if !media
                                && jpeg_lookups.fetch_add(1, Ordering::SeqCst) < hidden_lookups
                            {
                                return (
                                    StatusCode::NOT_FOUND,
                                    Json(serde_json::json!({"error":{"code":404,"message":"missing","errors":[]}})),
                                )
                                    .into_response();
                            }
                            (stored.len(), "image/jpeg", stored.to_vec())
                        } else if path.ends_with(&hash) {
                            (video.len(), "video/mp4", video.to_vec())
                        } else {
                            return (
                                StatusCode::NOT_FOUND,
                                Json(serde_json::json!({"error":{"code":404,"message":"missing","errors":[]}})),
                            )
                                .into_response();
                        };
                    if media {
                        return body.into_response();
                    }
                    Json(serde_json::json!({"name":"fixture","bucket":"test-bucket","generation":"1","metageneration":"1","selfLink":"test","mediaLink":"test","etag":"test","id":"test","size":size.to_string(),"contentType":content_type})).into_response()
                }
            }
        });
        let b2_app = Router::new().fallback({
            let b2_writes = b2_writes.clone();
            move |method: Method| {
                let b2_writes = b2_writes.clone();
                async move {
                    if method == Method::PUT || method == Method::POST {
                        b2_writes.fetch_add(1, Ordering::SeqCst);
                        return StatusCode::BAD_GATEWAY;
                    }
                    StatusCode::NOT_FOUND
                }
            }
        });
        let gcs_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gcs_endpoint = format!("http://{}", gcs_listener.local_addr().unwrap());
        let gcs_server =
            tokio::spawn(async move { axum::serve(gcs_listener, gcs_app).await.unwrap() });
        let b2_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let b2_endpoint = format!("http://{}", b2_listener.local_addr().unwrap());
        let b2_server =
            tokio::spawn(async move { axum::serve(b2_listener, b2_app).await.unwrap() });
        let b2 = storage::B2Store::new(
            "test-bucket".into(),
            "us-west-004".into(),
            "key".into(),
            "secret".into(),
        )
        .unwrap()
        .with_endpoint(b2_endpoint);
        let mut state = test_state(None, 1);
        Arc::get_mut(&mut state).unwrap().media_storage = storage::MediaStorage::new(
            storage::WriteMode::Dual,
            Some(GcsClient::new(
                ClientConfig {
                    storage_endpoint: gcs_endpoint,
                    ..Default::default()
                }
                .anonymous(),
            )),
            "test-bucket".into(),
            Some(b2),
        )
        .unwrap();

        for _ in 0..2 {
            let response = super::handle_thumbnail_generate(
                State(state.clone()),
                axum::extract::Path(hash.clone()),
                axum::http::HeaderMap::new(),
            )
            .await
            .into_response();
            assert_eq!(response.status(), StatusCode::OK);
            let bytes = axum::body::to_bytes(response.into_body(), 10 * 1024 * 1024)
                .await
                .unwrap();
            assert!(
                bytes.starts_with(&[0xFF, 0xD8]),
                "expected a regenerated JPEG"
            );
        }
        gcs_server.abort();
        b2_server.abort();
        (
            gcs_writes.load(Ordering::SeqCst),
            b2_writes.load(Ordering::SeqCst),
        )
    }

    #[tokio::test]
    async fn dual_mode_unreadable_thumbnail_is_served_without_any_provider_write() {
        assert_eq!(dual_mode_unreadable_thumbnail_writes(0).await, (0, 0));
    }

    #[tokio::test]
    async fn thumbnail_found_unreadable_on_the_second_check_is_not_stored() {
        // The first lookup misses, so the request takes a slot; the re-check
        // then finds a copy that cannot be verified, which must not be written.
        assert_eq!(dual_mode_unreadable_thumbnail_writes(1).await, (0, 0));
    }

    #[test]
    fn only_gcs_mode_stores_a_thumbnail_regenerated_over_an_unreadable_copy() {
        use super::{may_store_regenerated, CachedThumbnail};
        use storage::WriteMode;
        for mode in [
            WriteMode::Gcs,
            WriteMode::B2,
            WriteMode::Dual,
            WriteMode::B2Primary,
        ] {
            assert!(may_store_regenerated(mode, &CachedThumbnail::Missing));
            assert!(!may_store_regenerated(
                mode,
                &CachedThumbnail::MissingAfterRetry
            ));
            assert_eq!(
                may_store_regenerated(mode, &CachedThumbnail::Unreadable),
                mode == WriteMode::Gcs,
                "{mode:?}"
            );
        }
    }

    #[tokio::test]
    async fn legacy_b2_retried_cache_miss_serves_regenerated_thumbnail_without_storing() {
        use axum::{
            body::Bytes,
            http::{HeaderMap, Method, Uri},
            response::IntoResponse,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};
        let _guard = ADMISSION_TEST_MUTEX.lock().await;
        let hash = "e".repeat(64);
        let thumb_key = format!("{hash}.jpg");
        let video = Arc::new(synthetic_test_video());
        let expected_jpeg = crate::thumbnail::extract_thumbnail(&video).unwrap().data;
        let thumb_heads = Arc::new(AtomicUsize::new(0));
        let b2_puts = Arc::new(AtomicUsize::new(0));

        let app = Router::new().fallback({
            let video = video.clone();
            let thumb_key = thumb_key.clone();
            let hash = hash.clone();
            let thumb_heads = thumb_heads.clone();
            let b2_puts = b2_puts.clone();
            move |method: Method, uri: Uri| {
                let video = video.clone();
                let thumb_key = thumb_key.clone();
                let hash = hash.clone();
                let thumb_heads = thumb_heads.clone();
                let b2_puts = b2_puts.clone();
                async move {
                    let key = uri.path().rsplit('/').next().unwrap_or_default();
                    if method == Method::PUT || method == Method::POST {
                        b2_puts.fetch_add(1, Ordering::SeqCst);
                        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
                    }
                    if key == thumb_key && method == Method::HEAD {
                        if thumb_heads.fetch_add(1, Ordering::SeqCst) == 0 {
                            return StatusCode::SERVICE_UNAVAILABLE.into_response();
                        }
                        return StatusCode::NOT_FOUND.into_response();
                    }
                    if key == hash {
                        return (
                            StatusCode::OK,
                            [
                                ("x-amz-version-id", "v1"),
                                ("content-type", "video/mp4"),
                                ("content-length", &video.len().to_string()),
                            ],
                            if method == Method::HEAD {
                                Bytes::new()
                            } else {
                                Bytes::from(video.as_ref().clone())
                            },
                        )
                            .into_response();
                    }
                    StatusCode::NOT_FOUND.into_response()
                }
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let b2 = storage::B2Store::new(
            "test-bucket".into(),
            "us-west-004".into(),
            "key".into(),
            "secret".into(),
        )
        .unwrap()
        .with_endpoint(endpoint);
        let mut state = test_state(None, 1);
        Arc::get_mut(&mut state).unwrap().media_storage =
            storage::MediaStorage::new(storage::WriteMode::B2, None, String::new(), Some(b2))
                .unwrap();

        let response = super::handle_thumbnail_generate(
            State(state),
            axum::extract::Path(hash),
            HeaderMap::new(),
        )
        .await
        .into_response();

        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 10 * 1024 * 1024)
            .await
            .unwrap();
        assert_eq!(body, expected_jpeg);
        assert_eq!(thumb_heads.load(Ordering::SeqCst), 2);
        assert_eq!(
            b2_puts.load(Ordering::SeqCst),
            0,
            "a retried HEAD miss in legacy B2 mode must not trigger an unfenced PUT"
        );
        server.abort();
    }

    #[tokio::test]
    async fn thumbnail_storage_resolution_failure_logs_configured_mode_before_502() {
        use axum::response::IntoResponse;
        let _guard = ADMISSION_TEST_MUTEX.lock().await;
        let (capture, _log_guard) = capture_service_logs();
        let app = Router::new().fallback(|| async { StatusCode::INTERNAL_SERVER_ERROR });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut state = test_state(None, 1);
        Arc::get_mut(&mut state).unwrap().media_storage = storage::MediaStorage::new(
            storage::WriteMode::Gcs,
            Some(GcsClient::new(
                ClientConfig {
                    storage_endpoint: endpoint,
                    ..Default::default()
                }
                .anonymous(),
            )),
            "test-bucket".into(),
            None,
        )
        .unwrap();
        let hash = "a".repeat(64);
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            request_log::REQUEST_ID_HEADER,
            "edge-resolve-502".parse().unwrap(),
        );

        let response = super::handle_thumbnail_generate(
            State(state),
            axum::extract::Path(hash.clone()),
            headers,
        )
        .await
        .into_response();

        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        let logs = capture.contents();
        let line = logs
            .lines()
            .find(|line| line.contains("Failed to resolve thumbnail storage; returning 502"))
            .unwrap_or_else(|| panic!("no storage resolution 502 log line in: {logs}"));
        for expected in [
            "request_id",
            "edge-resolve-502",
            "hash",
            hash.as_str(),
            "configured_mode",
            "Gcs",
            "B2-primary admission lookup failed",
        ] {
            assert!(line.contains(expected), "missing {expected:?} in: {line}");
        }
        server.abort();
    }

    #[tokio::test]
    async fn generated_thumbnail_write_failure_still_serves_the_image_in_b2_and_gcs_modes() {
        let (capture, _log_guard) = capture_service_logs();
        let app = Router::new().fallback(|| async { StatusCode::INTERNAL_SERVER_ERROR });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let b2 = storage::B2Store::new(
            "test-bucket".into(),
            "us-west-004".into(),
            "key".into(),
            "secret".into(),
        )
        .unwrap()
        .with_endpoint(endpoint.clone());
        let b2_storage =
            storage::MediaStorage::new(storage::WriteMode::B2, None, String::new(), Some(b2))
                .unwrap();
        let thumb_path = format!("{}.jpg", "a".repeat(64));

        // A failed save must not turn a generated thumbnail into a 502: the
        // caller serves the bytes either way, without claiming they were stored.
        super::store_generated_thumbnail(&b2_storage, &thumb_path, b"jpeg", "edge-write-b2").await;

        let gcs_storage = storage::MediaStorage::new(
            storage::WriteMode::Gcs,
            Some(GcsClient::new(
                ClientConfig {
                    storage_endpoint: endpoint,
                    ..Default::default()
                }
                .anonymous(),
            )),
            "test-bucket".into(),
            None,
        )
        .unwrap();
        super::store_generated_thumbnail(&gcs_storage, &thumb_path, b"jpeg", "edge-write-gcs")
            .await;

        let logs = capture.contents();
        assert!(
            !logs.contains("returning 502"),
            "write failure should not return 502: {logs}"
        );
        for (request_id, mode, cause) in [
            ("edge-write-b2", "B2", "B2 request failed with HTTP 500"),
            ("edge-write-gcs", "Gcs", "GCS metadata request failed"),
        ] {
            let line = logs
                .lines()
                .find(|line| {
                    line.contains(
                        "Thumbnail storage failed; returning generated image without a persistence claim",
                    ) && line.contains(request_id)
                })
                .unwrap_or_else(|| panic!("no {mode} write warn log line in: {logs}"));
            for expected in ["thumb_path", thumb_path.as_str(), "mode", mode, cause] {
                assert!(line.contains(expected), "missing {expected:?} in: {line}");
            }
        }

        server.abort();
    }

    /// Storage stub that serves a stored `<hash>.jpg` and counts every request,
    /// so a test can prove a refused thumbnail request never touched storage
    /// (neither the cache read nor the original download for generation).
    async fn counting_thumbnail_storage() -> (
        String,
        Arc<std::sync::atomic::AtomicUsize>,
        tokio::task::JoinHandle<()>,
    ) {
        use axum::{http::Uri, response::IntoResponse};
        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = hits.clone();
        let app = Router::new().route("/*path", get(move |uri: Uri| {
            let seen = seen.clone();
            async move {
                seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if uri.path().contains("b2-primary-writes") {return (StatusCode::NOT_FOUND,Json(serde_json::json!({"error":{"code":404,"message":"missing","errors":[]}}))).into_response();}
                if uri.query().unwrap_or_default().contains("alt=media") { return "prior-jpeg".into_response(); }
                Json(serde_json::json!({"name":"fixture.jpg","bucket":"test-bucket","generation":"1","metageneration":"1","selfLink":"test","mediaLink":"test","etag":"test","id":"test","size":"10","contentType":"image/jpeg"})).into_response()
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (endpoint, hits, server)
    }

    fn thumbnail_state(endpoint: String, policy: crate::thumbnail_auth::Policy) -> Arc<AppState> {
        let mut state = test_state(None, 1);
        let inner = Arc::get_mut(&mut state).unwrap();
        inner.media_storage = storage::MediaStorage::new(
            storage::WriteMode::Gcs,
            Some(GcsClient::new(
                ClientConfig {
                    storage_endpoint: endpoint,
                    ..Default::default()
                }
                .anonymous(),
            )),
            "test-bucket".into(),
            None,
        )
        .unwrap();
        inner.config.thumbnail_auth = policy;
        state
    }

    fn token_headers(token: Option<&str>) -> axum::http::HeaderMap {
        let mut headers = axum::http::HeaderMap::new();
        if let Some(token) = token {
            headers.insert(crate::thumbnail_auth::HEADER, token.parse().unwrap());
        }
        headers
    }

    #[tokio::test]
    async fn required_thumbnail_token_refuses_without_touching_storage() {
        use axum::response::IntoResponse;
        let _guard = ADMISSION_TEST_MUTEX.lock().await;
        let (endpoint, hits, server) = counting_thumbnail_storage().await;
        let state = thumbnail_state(
            endpoint,
            crate::thumbnail_auth::Policy::Required("svc-token".into()),
        );
        for presented in [None, Some("wrong-token"), Some("svc-token-extra")] {
            let response = super::handle_thumbnail_generate(
                State(state.clone()),
                axum::extract::Path("a".repeat(64)),
                token_headers(presented),
            )
            .await
            .into_response();
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{presented:?}");
            let body = axum::body::to_bytes(response.into_body(), 1024)
                .await
                .unwrap();
            // Same body as a missing video, so a refusal reveals nothing.
            assert_eq!(&body[..], br#"{"error":"Video not found"}"#);
        }
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
        server.abort();
    }

    #[tokio::test]
    async fn required_thumbnail_token_serves_the_cache_hit_with_the_token() {
        use axum::response::IntoResponse;
        let _guard = ADMISSION_TEST_MUTEX.lock().await;
        let authenticated_before = crate::thumbnail_auth::counts().authenticated;
        let (endpoint, _hits, server) = counting_thumbnail_storage().await;
        let state = thumbnail_state(
            endpoint,
            crate::thumbnail_auth::Policy::Required("svc-token".into()),
        );
        let response = super::handle_thumbnail_generate(
            State(state),
            axum::extract::Path("a".repeat(64)),
            token_headers(Some("svc-token")),
        )
        .await
        .into_response();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        assert_eq!(&body[..], b"prior-jpeg");
        assert_eq!(
            crate::thumbnail_auth::counts().authenticated,
            authenticated_before + 1
        );
        server.abort();
    }

    #[tokio::test]
    async fn observed_thumbnail_token_serves_unauthenticated_requests_and_counts_them() {
        use axum::response::IntoResponse;
        let _guard = ADMISSION_TEST_MUTEX.lock().await;
        let (endpoint, _hits, server) = counting_thumbnail_storage().await;
        let state = thumbnail_state(
            endpoint,
            crate::thumbnail_auth::Policy::Observe("svc-token".into()),
        );
        let before = crate::thumbnail_auth::counts().unauthenticated_missing;
        let response = super::handle_thumbnail_generate(
            State(state),
            axum::extract::Path("a".repeat(64)),
            token_headers(None),
        )
        .await
        .into_response();
        assert_eq!(response.status(), StatusCode::OK);
        let after = crate::thumbnail_auth::counts().unauthenticated_missing;
        assert_eq!(after, before + 1);
        server.abort();
    }

    #[tokio::test]
    async fn thumbnail_route_reads_the_token_header_end_to_end() {
        let _guard = ADMISSION_TEST_MUTEX.lock().await;
        let (endpoint, hits, server) = counting_thumbnail_storage().await;
        let state = thumbnail_state(
            endpoint,
            crate::thumbnail_auth::Policy::Required("svc-token".into()),
        );
        let app = super::build_router(state);
        let uri = format!("/thumbnail/{}", "c".repeat(64));
        let refused = app
            .clone()
            .oneshot(Request::get(&uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(refused.status(), StatusCode::NOT_FOUND);
        assert_not_shared_cacheable(&refused, "router refused");
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
        let served = app
            .oneshot(
                Request::get(&uri)
                    .header(crate::thumbnail_auth::HEADER, "svc-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(served.status(), StatusCode::OK);
        assert_not_shared_cacheable(&served, "router served");
        server.abort();
    }

    #[tokio::test]
    async fn thumbnail_auth_check_positively_verifies_access_without_touching_storage_or_counters()
    {
        let _guard = ADMISSION_TEST_MUTEX.lock().await;
        let (endpoint, hits, server) = counting_thumbnail_storage().await;

        let counters_before = crate::thumbnail_auth::counts();

        let open_app = super::build_router(thumbnail_state(
            endpoint.clone(),
            crate::thumbnail_auth::Policy::Open,
        ));
        let open_resp = open_app
            .oneshot(
                Request::get("/thumbnail/auth-check")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(open_resp.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            open_resp
                .headers()
                .get(crate::thumbnail_auth::AUTH_STATUS_HEADER)
                .map(|v| v.to_str().unwrap()),
            Some("open")
        );
        assert_not_shared_cacheable(&open_resp, "auth-check open");

        for policy in [
            crate::thumbnail_auth::Policy::Observe("svc-token".into()),
            crate::thumbnail_auth::Policy::Required("svc-token".into()),
        ] {
            let mode = policy.mode();
            let app = super::build_router(thumbnail_state(endpoint.clone(), policy));

            let ok_resp = app
                .clone()
                .oneshot(
                    Request::get("/thumbnail/auth-check")
                        .header(crate::thumbnail_auth::HEADER, "svc-token")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(ok_resp.status(), StatusCode::NO_CONTENT, "{mode} valid");
            assert_eq!(
                ok_resp
                    .headers()
                    .get(crate::thumbnail_auth::AUTH_STATUS_HEADER)
                    .map(|v| v.to_str().unwrap()),
                Some("verified"),
                "{mode} valid"
            );
            assert_not_shared_cacheable(&ok_resp, &format!("{mode} auth-check valid"));

            for (case, req) in [
                (
                    "missing",
                    Request::get("/thumbnail/auth-check")
                        .body(Body::empty())
                        .unwrap(),
                ),
                (
                    "wrong",
                    Request::get("/thumbnail/auth-check")
                        .header(crate::thumbnail_auth::HEADER, "wrong-token")
                        .body(Body::empty())
                        .unwrap(),
                ),
                (
                    "duplicate",
                    Request::get("/thumbnail/auth-check")
                        .header(crate::thumbnail_auth::HEADER, "svc-token")
                        .header(crate::thumbnail_auth::HEADER, "svc-token")
                        .body(Body::empty())
                        .unwrap(),
                ),
            ] {
                let bad_resp = app.clone().oneshot(req).await.unwrap();
                assert_eq!(bad_resp.status(), StatusCode::NOT_FOUND, "{mode} {case}");
                assert!(
                    bad_resp
                        .headers()
                        .get(crate::thumbnail_auth::AUTH_STATUS_HEADER)
                        .is_none(),
                    "{mode} {case} must not emit auth status header"
                );
                assert_not_shared_cacheable(&bad_resp, &format!("{mode} auth-check {case}"));
                let body = axum::body::to_bytes(bad_resp.into_body(), 1024)
                    .await
                    .unwrap();
                assert_eq!(&body[..], br#"{"error":"Video not found"}"#);
            }
        }

        let counters_after = crate::thumbnail_auth::counts();
        assert_eq!(counters_after.authenticated, counters_before.authenticated);
        assert_eq!(
            counters_after.unauthenticated_missing,
            counters_before.unauthenticated_missing
        );
        assert_eq!(
            counters_after.unauthenticated_invalid,
            counters_before.unauthenticated_invalid
        );
        assert_eq!(
            counters_after.rejected_missing,
            counters_before.rejected_missing
        );
        assert_eq!(
            counters_after.rejected_invalid,
            counters_before.rejected_invalid
        );
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
        server.abort();
    }

    #[tokio::test]
    async fn thumbnail_route_checks_token_before_hash_validation() {
        let _guard = ADMISSION_TEST_MUTEX.lock().await;
        let (endpoint, hits, server) = counting_thumbnail_storage().await;
        let uri = "/thumbnail/not-a-hash";
        let cases = [
            (
                crate::thumbnail_auth::Policy::Required("svc-token".into()),
                None,
                StatusCode::NOT_FOUND,
            ),
            (
                crate::thumbnail_auth::Policy::Required("svc-token".into()),
                Some("wrong"),
                StatusCode::NOT_FOUND,
            ),
            (
                crate::thumbnail_auth::Policy::Required("svc-token".into()),
                Some("svc-token"),
                StatusCode::BAD_REQUEST,
            ),
            (
                crate::thumbnail_auth::Policy::Observe("svc-token".into()),
                None,
                StatusCode::BAD_REQUEST,
            ),
            (
                crate::thumbnail_auth::Policy::Open,
                None,
                StatusCode::BAD_REQUEST,
            ),
        ];
        for (policy, token, expected) in cases {
            let mode = policy.mode();
            let app = super::build_router(thumbnail_state(endpoint.clone(), policy));
            let mut request = Request::get(uri);
            if let Some(token) = token {
                request = request.header(crate::thumbnail_auth::HEADER, token);
            }
            let response = app
                .oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), expected, "{mode} {token:?}");
        }
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
        server.abort();
    }

    fn assert_not_shared_cacheable(response: &axum::response::Response, case: &str) {
        assert_eq!(
            response
                .headers()
                .get(header::CACHE_CONTROL)
                .map(|v| v.to_str().unwrap()),
            Some("private, no-store"),
            "{case}"
        );
        let vary = response
            .headers()
            .get_all(header::VARY)
            .iter()
            .map(|v| v.to_str().unwrap().to_ascii_lowercase())
            .collect::<Vec<_>>()
            .join(",");
        assert!(
            vary.contains(crate::thumbnail_auth::HEADER),
            "{case}: vary={vary}"
        );
    }

    #[tokio::test]
    async fn token_guarded_thumbnail_responses_are_never_shared_cacheable() {
        use axum::response::IntoResponse;
        let _guard = ADMISSION_TEST_MUTEX.lock().await;
        let (endpoint, _hits, server) = counting_thumbnail_storage().await;
        let a = "a".repeat(64);
        for policy in [
            crate::thumbnail_auth::Policy::Observe("svc-token".into()),
            crate::thumbnail_auth::Policy::Required("svc-token".into()),
        ] {
            let mode = policy.mode();
            let state = thumbnail_state(endpoint.clone(), policy);
            let mut cases = vec![
                ("cache hit with token", a.clone(), Some("svc-token")),
                (
                    "invalid hash with token",
                    "zz".to_string(),
                    Some("svc-token"),
                ),
            ];
            cases.push(if mode == "required" {
                ("refused without token", a.clone(), None)
            } else {
                ("served without token", a.clone(), None)
            });
            for (case, hash, token) in cases {
                let response = super::handle_thumbnail_generate(
                    State(state.clone()),
                    axum::extract::Path(hash),
                    token_headers(token),
                )
                .await
                .into_response();
                assert_not_shared_cacheable(&response, &format!("{mode}: {case}"));
            }
        }
        server.abort();
    }

    #[tokio::test]
    async fn token_guarded_generation_errors_are_never_shared_cacheable() {
        use axum::{http::Uri, response::IntoResponse};
        let _guard = ADMISSION_TEST_MUTEX.lock().await;
        let app = Router::new().route("/*path", get(|uri: Uri| async move {
            if uri.path().contains("b2-primary-writes") {return (StatusCode::NOT_FOUND,Json(serde_json::json!({"error":{"code":404,"message":"missing","errors":[]}}))).into_response();}
            if uri.query().unwrap_or_default().contains("alt=media") {
                if uri.path().ends_with(".jpg") { return StatusCode::NOT_FOUND.into_response(); }
                return "not-video".into_response();
            }
            if uri.path().ends_with(".jpg") { return StatusCode::NOT_FOUND.into_response(); }
            Json(serde_json::json!({"name":"fixture","bucket":"test-bucket","generation":"1","metageneration":"1","selfLink":"test","mediaLink":"test","etag":"test","id":"test","size":"9","contentType":"video/mp4"})).into_response()
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let state = thumbnail_state(
            endpoint,
            crate::thumbnail_auth::Policy::Required("svc-token".into()),
        );
        let response = super::handle_thumbnail_generate(
            State(state),
            axum::extract::Path("a".repeat(64)),
            token_headers(Some("svc-token")),
        )
        .await
        .into_response();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_not_shared_cacheable(&response, "generation failure");
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        assert_eq!(&body[..], br#"{"error":"Failed to generate thumbnail"}"#);
        server.abort();
    }

    #[tokio::test]
    async fn open_thumbnail_responses_keep_their_existing_headers() {
        use axum::response::IntoResponse;
        let _guard = ADMISSION_TEST_MUTEX.lock().await;
        let (endpoint, _hits, server) = counting_thumbnail_storage().await;
        let state = thumbnail_state(endpoint, crate::thumbnail_auth::Policy::Open);
        let response = super::handle_thumbnail_generate(
            State(state),
            axum::extract::Path("a".repeat(64)),
            token_headers(None),
        )
        .await
        .into_response();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(response.headers().get(header::CACHE_CONTROL).is_none());
        assert!(response.headers().get(header::VARY).is_none());
        server.abort();
    }

    #[tokio::test]
    async fn metrics_endpoint_exports_thumbnail_token_counters() {
        let response = crate::resources::metrics_router()
            .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        let body = String::from_utf8_lossy(&body);
        assert!(body.contains("# TYPE divine_thumbnail_unauthenticated_total counter\n"));
        assert!(body.contains("# TYPE divine_thumbnail_rejected_total counter\n"));
        assert!(body.contains("# TYPE divine_thumbnail_authenticated_total counter\n"));
    }

    #[tokio::test]
    async fn queued_thumbnail_request_uses_cache_hit_after_waiting() {
        use axum::{http::Uri, response::IntoResponse};
        use std::sync::atomic::{AtomicBool, Ordering};

        let _guard = ADMISSION_TEST_MUTEX.lock().await;
        let mut permits = Vec::new();
        while let Ok(permit) = crate::resources::try_acquire_thumbnail() {
            permits.push(permit);
        }

        let cache_ready = Arc::new(AtomicBool::new(false));
        let video_fetched = Arc::new(AtomicBool::new(false));
        let first_miss = Arc::new(tokio::sync::Notify::new());

        let app = Router::new().route(
            "/*path",
            get({
                let cache_ready = cache_ready.clone();
                let video_fetched = video_fetched.clone();
                let first_miss = first_miss.clone();
                move |uri: Uri| {
                    let cache_ready = cache_ready.clone();
                    let video_fetched = video_fetched.clone();
                    let first_miss = first_miss.clone();
                    async move {
                        if uri.path().contains("b2-primary-writes") {
                            return (
                                StatusCode::NOT_FOUND,
                                Json(serde_json::json!({"error":{"code":404,"message":"missing","errors":[]}})),
                            )
                                .into_response();
                        }
                        if uri.path().ends_with(".jpg") {
                            if !cache_ready.load(Ordering::SeqCst) {
                                first_miss.notify_one();
                                return (
                                    StatusCode::NOT_FOUND,
                                    Json(serde_json::json!({"error":{"code":404,"message":"missing","errors":[]}})),
                                )
                                    .into_response();
                            }
                            if uri.query().unwrap_or_default().contains("alt=media") {
                                return "cached-after-wait".into_response();
                            }
                            return Json(serde_json::json!({"name":"fixture.jpg","bucket":"test-bucket","generation":"1","metageneration":"1","selfLink":"test","mediaLink":"test","etag":"test","id":"test","size":"17","contentType":"image/jpeg"}))
                                .into_response();
                        }
                        video_fetched.store(true, Ordering::SeqCst);
                        (
                            StatusCode::NOT_FOUND,
                            Json(serde_json::json!({"error":{"code":404,"message":"missing","errors":[]}})),
                        )
                            .into_response()
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut state = test_state(None, 1);
        Arc::get_mut(&mut state).unwrap().media_storage = storage::MediaStorage::new(
            storage::WriteMode::Gcs,
            Some(GcsClient::new(
                ClientConfig {
                    storage_endpoint: endpoint,
                    ..Default::default()
                }
                .anonymous(),
            )),
            "test-bucket".into(),
            None,
        )
        .unwrap();

        let request_task = tokio::spawn(async move {
            super::handle_thumbnail_generate(
                State(state),
                axum::extract::Path("b".repeat(64)),
                axum::http::HeaderMap::new(),
            )
            .await
            .into_response()
        });

        first_miss.notified().await;
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while crate::resources::thumbnail_waiting_count() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("queued request should enter thumbnail wait queue");

        cache_ready.store(true, Ordering::SeqCst);
        drop(permits.pop());

        let response = request_task.await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        assert_eq!(&bytes[..], b"cached-after-wait");
        assert!(!video_fetched.load(Ordering::SeqCst));
        server.abort();
        drop(permits);
    }

    #[tokio::test]
    async fn cancelled_blocking_thumbnail_keeps_permit_until_worker_finishes() {
        for use_arc_permit in [false, true] {
            let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
            let permit = semaphore.clone().acquire_owned().await.unwrap();
            let (started_tx, started_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();

            if use_arc_permit {
                let shared_permit = Arc::new(permit);
                let future =
                    super::run_blocking_with_permit(Some(shared_permit.clone()), move || {
                        let _ = started_tx.send(());
                        let _ = release_rx.recv();
                        Ok(())
                    });
                let mut future = std::pin::pin!(future);
                tokio::select! {
                    _ = &mut future => panic!("blocking work finished before release"),
                    res = started_rx => res.unwrap(),
                }
                drop(shared_permit);
            } else {
                let future = super::run_blocking_with_permit(permit, move || {
                    let _ = started_tx.send(());
                    let _ = release_rx.recv();
                    Ok(())
                });
                let mut future = std::pin::pin!(future);
                tokio::select! {
                    _ = &mut future => panic!("blocking work finished before release"),
                    res = started_rx => res.unwrap(),
                }
            }

            assert_eq!(semaphore.available_permits(), 0);
            release_tx.send(()).unwrap();
            let reacquired =
                tokio::time::timeout(std::time::Duration::from_secs(5), semaphore.acquire_owned())
                    .await;
            assert!(matches!(reacquired, Ok(Ok(_))));
        }
    }

    #[test]
    fn upload_admission_busy_response_is_retryable() {
        let response = super::upload_busy_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()[header::RETRY_AFTER], "5");
    }

    /// Serves `storage` as the GCS endpoint behind the resumable session store.
    async fn state_with_session_storage(
        storage: Router,
    ) -> (Arc<AppState>, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, storage).await.unwrap() });
        let gcs = GcsClient::new(
            ClientConfig {
                storage_endpoint: endpoint,
                ..Default::default()
            }
            .anonymous(),
        );
        let media = storage::MediaStorage::new(
            storage::WriteMode::Gcs,
            Some(gcs.clone()),
            "fixture".into(),
            None,
        )
        .unwrap();
        let runtime = resumable::ResumableRuntime::new(media, Some(gcs), "fixture".into(), None)
            .await
            .unwrap();
        let mut state = test_state(None, 1);
        Arc::get_mut(&mut state).unwrap().resumable_runtime = runtime;
        (state, server)
    }

    #[tokio::test]
    async fn unknown_chunk_session_is_rejected_before_reading_body() {
        use axum::{routing::any, Router};
        let app = Router::new().route(
            "/*path",
            any(|| async {
                (
                    StatusCode::NOT_FOUND,
                    Json(
                        serde_json::json!({"error":{"code":404,"message":"Not Found","errors":[]}}),
                    ),
                )
            }),
        );
        let (state, server) = state_with_session_storage(app).await;
        let body = Body::from_stream(futures::stream::poll_fn(
            |_| -> std::task::Poll<Option<Result<bytes::Bytes, std::convert::Infallible>>> {
                panic!("unverified session body must not be read")
            },
        ));
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            header::CONTENT_RANGE,
            HeaderValue::from_static("bytes 0-7/8"),
        );
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer fixture"),
        );
        let response = super::handle_session_chunk_with_admission(
            state,
            "missing".into(),
            headers,
            body,
            crate::resources::acquire_session_verification,
            async { panic!("unverified session must not occupy upload admission") },
        )
        .await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        server.abort();
    }

    #[tokio::test]
    async fn verified_chunk_sheds_on_exhausted_admission_before_reading_body() {
        use axum::routing::any;
        use std::sync::atomic::{AtomicBool, Ordering};
        let expires_at_epoch_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 3600;
        let manifest = serde_json::to_vec(&resumable::UploadSession {
            processing_outbox_required: None,
            revision: 0,
            chunk_size: 0,
            upload_id: "fixture-session".into(),
            owner: "fixture-owner".into(),
            final_sha256: "0".repeat(64),
            declared_size: 8,
            content_type: "video/mp4".into(),
            file_name: None,
            expires_at_epoch_secs,
            next_offset: 0,
            session_url: "https://upload.divine.video/fixture-session".into(),
            session_token: "fixture".into(),
            temp_object: "__resumable/fixture-session".into(),
            storage_complete: false,
            finalized_object: None,
        })
        .unwrap();
        let app = Router::new().route(
            "/*path",
            any(move || {
                let manifest = manifest.clone();
                async move { manifest }
            }),
        );
        let (state, server) = state_with_session_storage(app).await;
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            header::CONTENT_RANGE,
            HeaderValue::from_static("bytes 0-7/8"),
        );
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer fixture"),
        );
        let body = Body::from_stream(futures::stream::poll_fn(
            |_| -> std::task::Poll<Option<Result<bytes::Bytes, std::convert::Infallible>>> {
                panic!("refused chunk body must not be read")
            },
        ));
        let admission_requested = AtomicBool::new(false);
        let session_checks = Arc::new(tokio::sync::Semaphore::new(1));
        let response = super::handle_session_chunk_with_admission(
            state,
            "fixture-session".into(),
            headers,
            body,
            || {
                session_checks
                    .clone()
                    .try_acquire_owned()
                    .map_err(Into::into)
            },
            async {
                assert_eq!(
                    session_checks.available_permits(),
                    1,
                    "a queued chunk must release its session-check slot"
                );
                admission_requested.store(true, Ordering::SeqCst);
                Err(crate::resources::ResourceError::Busy.into())
            },
        )
        .await;
        assert!(
            admission_requested.load(Ordering::SeqCst),
            "a verified session must reach upload admission"
        );
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()[header::RETRY_AFTER], "5");
        server.abort();
    }

    #[tokio::test]
    async fn chunk_verification_sheds_before_provider_lookup_or_body() {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            header::CONTENT_RANGE,
            HeaderValue::from_static("bytes 0-7/8"),
        );
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer fixture"),
        );
        let body = Body::from_stream(futures::stream::poll_fn(
            |_| -> std::task::Poll<Option<Result<bytes::Bytes, std::convert::Infallible>>> {
                panic!("busy session body must not be read")
            },
        ));
        let response = super::handle_session_chunk_with_admission(
            test_state(None, 1),
            "fixture-session".into(),
            headers,
            body,
            || Err(crate::resources::ResourceError::Busy.into()),
            async { panic!("busy session must not occupy upload admission") },
        )
        .await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()[header::RETRY_AFTER], "5");
    }

    #[tokio::test]
    async fn derivative_input_preserves_legacy_100_mib_thumbnail_range() {
        use crate::storage::{MediaStorage, ObjectRef, StorageProvider, WriteMode};
        use axum::{body::Bytes, http::Uri, routing::get, Router};
        let app = Router::new().route(
            "/*path",
            get(|uri: Uri| async move {
                let mib = if uri.path().ends_with("/65") { 65 } else { 101 };
                let chunk = Bytes::from(vec![0_u8; 1024 * 1024]);
                Body::from_stream(futures::stream::iter(
                    (0..mib).map(move |_| Ok::<_, std::convert::Infallible>(chunk.clone())),
                ))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let gcs = GcsClient::new(
            ClientConfig {
                storage_endpoint: endpoint,
                ..Default::default()
            }
            .anonymous(),
        );
        let storage = MediaStorage::new(WriteMode::Gcs, Some(gcs), "fixture".into(), None).unwrap();
        for size in [65, 101] {
            let reference = ObjectRef {
                provider: StorageProvider::Gcs,
                bucket: "fixture".into(),
                key: size.to_string(),
                version: Some("1".into()),
            };
            let result = crate::thumbnail_source::read_derivative_input(&storage, &reference).await;
            if size == 65 {
                assert_eq!(result.unwrap().len(), 65 * 1024 * 1024);
            } else {
                assert!(result.is_err());
            }
        }
        server.abort();
    }

    #[tokio::test]
    async fn duplicate_upload_reuses_existing_thumbnail_without_regeneration() {
        use crate::storage::{MediaStorage, WriteMode};
        use axum::{http::Uri, routing::get, Json, Router};
        let app = Router::new().route("/*path", get(|uri: Uri| async move {
            if uri.query().unwrap_or_default().contains("alt=media") {
                return axum::response::IntoResponse::into_response("prior-jpeg");
            }
            axum::response::IntoResponse::into_response(Json(serde_json::json!({"name":"hash.jpg","bucket":"fixture","generation":"1","metageneration":"1","selfLink":"test","mediaLink":"test","etag":"test","id":"test","size":"10","contentType":"image/jpeg"})))
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let gcs = GcsClient::new(
            ClientConfig {
                storage_endpoint: endpoint,
                ..Default::default()
            }
            .anonymous(),
        );
        let storage = MediaStorage::new(WriteMode::Gcs, Some(gcs), "fixture".into(), None).unwrap();
        let url = super::extract_and_upload_thumbnail(
            &storage,
            "https://media.example",
            "hash",
            bytes::Bytes::from_static(b"not a decodable video"),
            None,
        )
        .await
        .unwrap();
        assert_eq!(url.url, "https://media.example/hash.jpg");
        server.abort();
    }

    #[tokio::test]
    async fn gcs_thumbnail_cache_read_failure_attempts_regeneration() {
        use axum::{http::Uri, response::IntoResponse, routing::get, Router};
        let _guard = ADMISSION_TEST_MUTEX.lock().await;
        let app = Router::new().route("/*path", get(|uri: Uri| async move {
            if uri.path().contains("b2-primary-writes") {return (StatusCode::NOT_FOUND,Json(serde_json::json!({"error":{"code":404,"message":"missing","errors":[]}}))).into_response();}

            if uri.query().unwrap_or_default().contains("alt=media") {
                if uri.path().ends_with(".jpg") { return StatusCode::FORBIDDEN.into_response(); }
                return "not-video".into_response();
            }
            Json(serde_json::json!({"name":"fixture","bucket":"test-bucket","generation":"1","metageneration":"1","selfLink":"test","mediaLink":"test","etag":"test","id":"test","size":"9","contentType":"video/mp4"})).into_response()
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut state = test_state(None, 1);
        let state_mut = Arc::get_mut(&mut state).unwrap();
        state_mut.media_storage = storage::MediaStorage::new(
            storage::WriteMode::Gcs,
            Some(GcsClient::new(
                ClientConfig {
                    storage_endpoint: endpoint,
                    ..Default::default()
                }
                .anonymous(),
            )),
            "test-bucket".into(),
            None,
        )
        .unwrap();
        let response = super::handle_thumbnail_generate(
            State(state),
            axum::extract::Path("a".repeat(64)),
            axum::http::HeaderMap::new(),
        )
        .await
        .into_response();
        // Invalid source bytes reach generation (500), not the cache-read 502.
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        server.abort();
    }

    #[test]
    fn derivative_storage_retains_original_policy_after_mode_switch() {
        use crate::storage::{ObjectRef, StorageProvider, WriteMode};
        let reference = |provider| ObjectRef {
            provider,
            bucket: "fixture".into(),
            key: "a".repeat(64),
            version: Some("v1".into()),
        };
        assert_eq!(
            super::recorded_write_mode(&[reference(StorageProvider::B2)], WriteMode::Gcs),
            WriteMode::B2
        );
        assert_eq!(
            super::recorded_write_mode(
                &[
                    reference(StorageProvider::Gcs),
                    reference(StorageProvider::B2)
                ],
                WriteMode::Gcs
            ),
            WriteMode::Dual
        );
        assert_eq!(
            super::recorded_write_mode(
                &[
                    reference(StorageProvider::B2),
                    reference(StorageProvider::Gcs)
                ],
                WriteMode::Gcs
            ),
            WriteMode::Dual
        );
        assert_eq!(
            super::recorded_write_mode(&[], WriteMode::Gcs),
            WriteMode::Gcs
        );
    }

    #[test]
    fn storage_compatibility_is_explicit_and_preserves_b2_independence() {
        use crate::storage::WriteMode;
        assert!(!super::gcs_compatibility(WriteMode::B2, None).unwrap());
        assert!(super::gcs_compatibility(WriteMode::B2, Some("true")).unwrap());
        assert!(super::gcs_compatibility(WriteMode::Dual, None).unwrap());
        assert!(super::gcs_compatibility(WriteMode::Dual, Some("false")).is_err());
        assert!(super::gcs_compatibility(WriteMode::B2Primary, None).unwrap());
        assert!(super::gcs_compatibility(WriteMode::B2Primary, Some("false")).is_err());
        assert!(super::gcs_compatibility(WriteMode::B2, Some("invalid")).is_err());
    }

    #[test]
    fn b2_primary_gcs_backup_toggle_defaults_on_and_rejects_invalid_values() {
        use crate::storage::WriteMode;
        assert!(super::gcs_backup_enabled(WriteMode::B2Primary, None).unwrap());
        assert!(super::gcs_backup_enabled(WriteMode::B2Primary, Some("true")).unwrap());
        assert!(!super::gcs_backup_enabled(WriteMode::B2Primary, Some("false")).unwrap());
        assert!(super::gcs_backup_enabled(WriteMode::B2Primary, Some("invalid")).is_err());
        assert!(super::gcs_backup_enabled(WriteMode::Gcs, Some("false")).unwrap());
        assert!(super::gcs_backup_enabled(WriteMode::Gcs, Some("invalid")).is_err());
        assert!(super::gcs_backup_enabled(WriteMode::Dual, Some("false")).unwrap());
        assert!(super::gcs_backup_enabled(WriteMode::Dual, Some("invalid")).is_err());
        assert!(super::gcs_backup_enabled(WriteMode::B2, Some("false")).unwrap());
        assert!(super::gcs_backup_enabled(WriteMode::B2, Some("invalid")).is_err());
    }

    pub(crate) fn test_state(
        transcriber_url: Option<&str>,
        transcribe_slots: usize,
    ) -> Arc<AppState> {
        Arc::new(AppState {
            original_write: None,
            processing_outbox: None,
            resumable_runtime: resumable::ResumableRuntime::legacy_for_test(),
            media_storage: storage::MediaStorage::new(
                storage::WriteMode::Gcs,
                Some(GcsClient::new(ClientConfig::default().anonymous())),
                "test-bucket".into(),
                None,
            )
            .unwrap(),
            config: Config {
                gcs_bucket: "test-bucket".to_string(),
                media_write_provider: "gcs".into(),
                cdn_base_url: "https://media.divine.video".to_string(),
                upload_base_url: "https://upload.divine.video".to_string(),
                port: 0,
                migration_nsec: None,
                transcoder_url: None,
                transcode_admission_credential: None,
                transcriber_url: transcriber_url.map(str::to_string),
                ai_detector_base_url: None,
                transcribe_shared_secret: Some("secret".to_string()),
                resumable_session_ttl_secs: resumable::DEFAULT_RESUMABLE_SESSION_TTL_SECS,
                resumable_chunk_size: resumable::DEFAULT_RESUMABLE_CHUNK_SIZE,
                thumbnail_auth: crate::thumbnail_auth::Policy::Open,
            },
            http_client: reqwest::Client::new(),
            transcribe_slots: Arc::new(tokio::sync::Semaphore::new(transcribe_slots)),
        })
    }

    /// Collects everything the `tracing` subscriber writes, so a test can
    /// assert on the log line a request actually produced.
    #[derive(Clone, Default)]
    struct LogCapture(Arc<std::sync::Mutex<Vec<u8>>>);

    impl LogCapture {
        fn contents(&self) -> String {
            String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
        }
    }

    impl std::io::Write for LogCapture {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogCapture {
        type Writer = LogCapture;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    /// Subscribe with the service's own directive and an empty `RUST_LOG`,
    /// which is how the deployed container runs.
    fn capture_service_logs() -> (LogCapture, tracing::subscriber::DefaultGuard) {
        let capture = LogCapture::default();
        let subscriber = tracing_subscriber::fmt()
            .with_env_filter(EnvFilter::new("").add_directive(service_log_directive().unwrap()))
            .with_writer(capture.clone())
            .finish();

        (
            capture.clone(),
            tracing::subscriber::set_default(subscriber),
        )
    }

    #[test]
    fn the_service_log_directive_lets_this_crates_info_lines_through() {
        // A directive naming a crate that does not exist matches nothing, and
        // `EnvFilter` then falls back to ERROR — which mutes every access-log
        // line the service emits. Deriving the target from the crate name is
        // only worth anything if it actually resolves, so pin that here.
        let (capture, _guard) = capture_service_logs();

        tracing::info!("info level reaches the subscriber");

        assert!(
            capture
                .contents()
                .contains("info level reaches the subscriber"),
            "expected an info line, got: {}",
            capture.contents()
        );
    }

    #[tokio::test]
    async fn a_request_through_the_router_logs_the_edge_correlation_id() {
        // The formatting functions are unit-tested in `request_log`; what this
        // covers is the wiring — that the layer sits in front of the routes and
        // reads the correlation ID, method, path, and final status off a real
        // request/response pair.
        let (capture, _guard) = capture_service_logs();

        let response = build_router(test_state(None, 1))
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/")
                    .header(request_log::REQUEST_ID_HEADER, "edge-id-123")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);

        let logged = capture.contents();
        assert!(
            logged.contains("[REQUEST] req_id=edge-id-123"),
            "expected the edge correlation ID, got: {logged}"
        );
        assert!(logged.contains("method=GET"), "got: {logged}");
        assert!(logged.contains("path=/"), "got: {logged}");
        assert!(logged.contains("status=200"), "got: {logged}");
    }

    #[tokio::test]
    async fn the_logged_status_is_the_response_status() {
        // Guards against a line that always reports 200: an unmatched route is
        // the cheapest response this service produces that is not a success,
        // and it also shows the layer covers requests no route handles.
        let (capture, _guard) = capture_service_logs();

        let response = build_router(test_state(None, 1))
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/no-such-route")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert!(
            capture.contents().contains("status=404"),
            "got: {}",
            capture.contents()
        );
    }

    #[tokio::test]
    async fn a_request_without_an_edge_correlation_id_still_logs() {
        // Resumable chunk appends go straight to this service and carry no edge
        // header. They are the one path with no edge record, so an origin
        // record is all there is.
        let (capture, _guard) = capture_service_logs();

        build_router(test_state(None, 1))
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert!(
            capture.contents().contains("[REQUEST] req_id=-"),
            "got: {}",
            capture.contents()
        );
    }

    #[tokio::test]
    async fn an_abandoned_request_is_still_logged() {
        // What the edge giving up at its timeout looks like from here: the
        // future is dropped mid-flight and code after the `await` never runs.
        // Without a line for these, the requests under investigation are the
        // only ones leaving no origin record, and "no line" could not tell
        // "origin never saw it" from "origin was still working on it".
        let (capture, _guard) = capture_service_logs();

        let app = Router::new()
            .route(
                "/never-completes",
                get(|| async {
                    std::future::pending::<()>().await;
                    StatusCode::OK
                }),
            )
            .layer(axum::middleware::from_fn(log_request));

        let outcome = tokio::time::timeout(
            std::time::Duration::from_millis(50),
            app.oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/never-completes")
                    .header(request_log::REQUEST_ID_HEADER, "abandoned-id")
                    .body(Body::empty())
                    .unwrap(),
            ),
        )
        .await;

        assert!(outcome.is_err(), "the request should not have completed");

        let logged = capture.contents();
        assert!(logged.contains("req_id=abandoned-id"), "got: {logged}");
        assert!(logged.contains("status=-"), "got: {logged}");
        assert!(logged.contains("path=/never-completes"), "got: {logged}");
    }

    #[test]
    fn extension_matching_ignores_case_and_parameters() {
        // The extension lands in the response `url`, which is published as the
        // Blossom descriptor, so a video that took the video path must not be
        // handed back as `.bin`.
        assert_eq!(get_extension("video/mp4"), "mp4");
        assert_eq!(get_extension("VIDEO/MP4"), "mp4");
        assert_eq!(get_extension("video/mp4;codecs=\"avc1.42E01E\""), "mp4");
        assert_eq!(get_extension("Video/QuickTime"), "mov");
        assert_eq!(get_extension("IMAGE/PNG"), "png");
        assert_eq!(get_extension("audio/mpeg; rate=44100"), "mp3");
    }

    #[test]
    fn undeclared_types_still_get_the_fallback_extension() {
        assert_eq!(get_extension("application/octet-stream"), "bin");
        assert_eq!(get_extension(""), "bin");
        assert_eq!(get_extension(";codecs=avc1"), "bin");
    }

    #[test]
    fn transcribable_matching_ignores_case_and_parameters() {
        assert!(is_transcribable_type("video/mp4"));
        assert!(is_transcribable_type("VIDEO/MP4"));
        assert!(is_transcribable_type("Audio/MPEG"));
        assert!(is_transcribable_type("audio/ogg; codecs=opus"));
        assert!(!is_transcribable_type("image/png"));
        assert!(!is_transcribable_type("application/octet-stream"));
        assert!(!is_transcribable_type(""));
    }

    #[tokio::test]
    async fn detector_request_uses_verified_hash_url_and_nsfw_only() {
        let (payload_tx, mut payload_rx) = tokio::sync::mpsc::channel(1);
        let app = Router::new().route(
            "/detect",
            post(move |Json(payload): Json<serde_json::Value>| {
                let payload_tx = payload_tx.clone();
                async move {
                    payload_tx.send(payload).await.expect("capture request");
                    Json(serde_json::json!({
                        "signals": { "nsfw": { "state": "absent" } }
                    }))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind detector fixture");
        let address = listener.local_addr().expect("fixture address");
        tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve detector fixture");
        });

        let hash = "5322a546ac6f5f79f70050a2550cda08a7070ddd531a15a7d81cab992d6fd600";
        let state = trigger_nsfw_scan(
            &reqwest::Client::new(),
            &format!("http://{address}/"),
            &format!("https://media.divine.video/{hash}"),
            hash,
            "video/mp4",
        )
        .await
        .expect("detector scan");

        assert_eq!(state, "absent");
        let payload = payload_rx.recv().await.expect("captured request");
        assert_eq!(payload["url"], format!("https://media.divine.video/{hash}"));
        assert_eq!(payload["sha256"], hash);
        assert_eq!(payload["mime_type"], "video/mp4");
        assert_eq!(payload["signals"], serde_json::json!(["nsfw"]));
    }

    /// Serve one canned `/detect` response and return the fixture's base URL.
    async fn detector_fixture(state: &'static str) -> String {
        let app = Router::new().route(
            "/detect",
            post(move || async move {
                Json(serde_json::json!({
                    "signals": { "nsfw": { "state": state } }
                }))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind detector fixture");
        let address = listener.local_addr().expect("fixture address");
        tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve detector fixture");
        });
        format!("http://{address}")
    }

    async fn scan_against(base_url: &str) -> anyhow::Result<String> {
        let hash = "5322a546ac6f5f79f70050a2550cda08a7070ddd531a15a7d81cab992d6fd600";
        trigger_nsfw_scan(
            &reqwest::Client::new(),
            base_url,
            &format!("https://media.divine.video/{hash}"),
            hash,
            "video/mp4",
        )
        .await
    }

    #[tokio::test]
    async fn unconfigured_detector_model_is_not_a_failed_scan() {
        // The detector answers `skipped` when a signal's model is not
        // configured, and documents that as explicitly not an error. Folding it
        // into the error arm would log a failed scan for every single upload.
        let base_url = detector_fixture("skipped").await;

        assert_eq!(
            scan_against(&base_url)
                .await
                .expect("skipped is not an error"),
            "skipped"
        );
    }

    #[tokio::test]
    async fn detector_signal_error_is_reported_as_a_failure() {
        let base_url = detector_fixture("error").await;

        let message = scan_against(&base_url)
            .await
            .expect_err("error state must surface as a failure")
            .to_string();
        assert!(message.contains("error"), "unexpected message: {message}");
    }

    fn transcribe_auth_header(extra_tags: Vec<Vec<String>>) -> axum::http::HeaderMap {
        let signing_key = SigningKey::from_bytes(&[7u8; 32]).expect("test signing key");
        let pubkey = hex::encode(signing_key.verifying_key().to_bytes());
        let mut tags = vec![vec!["t".to_string(), "media".to_string()]];
        tags.extend(extra_tags);
        let mut event = NostrEvent {
            id: String::new(),
            pubkey,
            created_at: 1,
            kind: BLOSSOM_AUTH_KIND,
            tags,
            content: String::new(),
            sig: String::new(),
        };
        event.id = compute_event_id(&event).expect("compute test event id");
        let id_bytes = hex::decode(&event.id).expect("hex event id");
        event.sig = hex::encode(
            signing_key
                .sign_prehash(&id_bytes)
                .expect("sign test event")
                .to_bytes(),
        );

        let event_json = serde_json::to_string(&serde_json::json!({
            "id": event.id,
            "pubkey": event.pubkey,
            "created_at": event.created_at,
            "kind": event.kind,
            "tags": event.tags,
            "content": event.content,
            "sig": event.sig,
        }))
        .expect("serialize test event");
        let encoded =
            base64::Engine::encode(&base64::engine::general_purpose::STANDARD, event_json);

        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            axum::http::header::AUTHORIZATION,
            axum::http::HeaderValue::from_str(&format!("Nostr {encoded}"))
                .expect("auth header value"),
        );
        headers
    }

    fn future_expiration_tag() -> Vec<String> {
        let expiration = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time after epoch")
            .as_secs()
            + 300;
        vec!["expiration".to_string(), expiration.to_string()]
    }

    #[test]
    fn transcribe_audio_url_appends_path_and_trims_trailing_slash() {
        assert_eq!(
            transcribe_audio_url("https://transcoder.example"),
            "https://transcoder.example/transcribe/audio"
        );
        assert_eq!(
            transcribe_audio_url("https://transcoder.example/"),
            "https://transcoder.example/transcribe/audio"
        );
    }

    #[test]
    fn temp_media_paths_are_unique_per_request() {
        let first = new_temp_media_path(".mp4").expect("first temp path");
        let second = new_temp_media_path(".mp4").expect("second temp path");
        let first_path = first.to_string_lossy().to_string();
        let second_path = second.to_string_lossy().to_string();

        assert_ne!(first_path, second_path);
        assert!(first_path.ends_with(".mp4"));
        assert!(second_path.ends_with(".mp4"));
    }

    #[test]
    fn media_source_candidates_prefer_original_then_hls_variants() {
        let hash = "5b48aa1fcf30af61243ac9307eb98b7fa22df1c58573c3ca5d1b14fc30099929";
        let candidates = media_source_candidates(hash);

        assert_eq!(candidates[0], hash);
        assert_eq!(candidates[1], format!("{}/hls/stream_720p.ts", hash));
        assert_eq!(candidates[2], format!("{}/hls/stream_480p.ts", hash));
    }

    #[test]
    fn session_responses_include_upload_expires_at_header() {
        let response = build_session_status_response(resumable::UploadSessionStatus {
            next_offset: 0,
            declared_size: 1024,
            expires_at: "2026-03-28T00:40:00Z".to_string(),
            chunk_size: 8 * 1024 * 1024,
        });

        assert_eq!(
            response
                .headers()
                .get("Upload-Expires-At")
                .expect("contract expiry header"),
            "2026-03-28T00:40:00Z"
        );
    }

    #[test]
    fn cors_exposes_upload_expires_at_header() {
        assert!(cors_exposed_upload_headers()
            .iter()
            .any(|header| header.as_str() == "upload-expires-at"));
    }

    #[test]
    fn cors_allows_blossom_upload_request_headers() {
        let headers = cors_allowed_request_headers();
        let allowed: Vec<&str> = headers.iter().map(|header| header.as_str()).collect();

        for expected in [
            "authorization",
            "content-type",
            "content-range",
            "x-sha256",
            "x-request-id",
        ] {
            assert!(
                allowed.contains(&expected),
                "missing CORS request header: {expected}",
            );
        }
    }

    #[test]
    fn advertised_chunk_size_is_capped_to_upload_route_body_limit() {
        assert_eq!(
            resolve_resumable_chunk_size(8 * 1024 * 1024, 1024 * 1024),
            1024 * 1024
        );
    }

    #[test]
    fn advertised_chunk_size_keeps_smaller_configured_value() {
        assert_eq!(
            resolve_resumable_chunk_size(512 * 1024, 1024 * 1024),
            512 * 1024
        );
    }

    #[test]
    fn decode_auth_event_accepts_standard_and_url_safe() {
        use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
        use base64::Engine;
        // All-0xff bytes force index-63 chars (`/` vs `_`); five bytes force
        // standard padding that url-safe-unpadded omits — so both encodings
        // differ and both must decode back.
        let raw: &[u8] = &[0xff, 0xff, 0xff, 0xff, 0xff];
        let standard = STANDARD.encode(raw);
        let url_safe = URL_SAFE_NO_PAD.encode(raw);
        assert_ne!(standard, url_safe);
        assert_eq!(decode_auth_event(&standard).unwrap(), raw);
        assert_eq!(decode_auth_event(&url_safe).unwrap(), raw);
    }

    #[test]
    fn decode_auth_event_rejects_non_base64() {
        assert!(decode_auth_event("@ not base64 @").is_err());
    }

    #[test]
    fn server_tag_host_strips_scheme_port_and_path() {
        assert_eq!(server_tag_host("media.divine.video"), "media.divine.video");
        assert_eq!(
            server_tag_host("https://media.divine.video"),
            "media.divine.video"
        );
        assert_eq!(
            server_tag_host("https://media.divine.video:443/upload"),
            "media.divine.video"
        );
        assert_eq!(
            server_tag_host("HTTPS://Media.Divine.Video/"),
            "media.divine.video"
        );
        // Crafted values must resolve to the real authority, not a decoy tail.
        assert_eq!(
            server_tag_host("https://evil.example/x://media.divine.video"),
            "evil.example"
        );
        assert_eq!(
            server_tag_host("https://media.divine.video:x@evil.com"),
            "evil.com"
        );
    }

    #[test]
    fn transcribe_server_tag_allows_divine_hosts_only() {
        assert!(transcribe_server_tag_allowed("https://media.divine.video"));
        assert!(transcribe_server_tag_allowed("upload.divine.video"));
        assert!(!transcribe_server_tag_allowed("https://evil.example.com"));
        assert!(!transcribe_server_tag_allowed("cdn.divine.video"));
        assert!(!transcribe_server_tag_allowed(
            "https://evil.example/x://media.divine.video"
        ));
        assert!(!transcribe_server_tag_allowed(
            "https://media.divine.video:x@evil.com"
        ));
    }

    #[tokio::test]
    async fn proxy_transcribe_audio_forwards_request_and_returns_response() {
        use axum::routing::post;
        use axum::Router;
        use std::sync::{Arc, Mutex};

        #[derive(Clone)]
        struct Captured {
            content_type: Option<String>,
            secret: Option<String>,
            language: Option<String>,
            body: Vec<u8>,
        }

        async fn capture(
            axum::extract::State(store): axum::extract::State<
                std::sync::Arc<std::sync::Mutex<Option<Captured>>>,
            >,
            headers: axum::http::HeaderMap,
            axum::extract::Query(params): axum::extract::Query<
                std::collections::HashMap<String, String>,
            >,
            body: bytes::Bytes,
        ) -> axum::response::Response {
            *store.lock().unwrap() = Some(Captured {
                content_type: headers
                    .get(axum::http::header::CONTENT_TYPE)
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_string),
                secret: headers
                    .get("x-divine-transcribe-secret")
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_string),
                language: params.get("language").cloned(),
                body: body.to_vec(),
            });
            let mut response = axum::response::Response::new(axum::body::Body::from(
                "WEBVTT\n\n00:00.000 --> 00:01.000\nhi\n",
            ));
            response.headers_mut().insert(
                axum::http::header::CONTENT_TYPE,
                axum::http::HeaderValue::from_static("text/vtt; charset=utf-8"),
            );
            response.headers_mut().insert(
                axum::http::header::RETRY_AFTER,
                axum::http::HeaderValue::from_static("7"),
            );
            response
        }

        let store: Arc<Mutex<Option<Captured>>> = Arc::new(Mutex::new(None));
        let app = Router::new()
            .route("/transcribe/audio", post(capture))
            .with_state(store.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test server");
        let addr = listener.local_addr().expect("test server addr");
        tokio::spawn(async move {
            axum::serve(listener, app).await.expect("serve test server");
        });

        let client = reqwest::Client::new();
        let base = format!("http://{}", addr);
        let audio = bytes::Bytes::from_static(b"RIFF....fake-wav");

        let (status, content_type, retry_after, vtt) = proxy_transcribe_audio(
            &client,
            &base,
            Some("s3cr3t"),
            audio.clone(),
            Some("  en-US  "),
        )
        .await
        .expect("proxy call succeeds");

        assert_eq!(status, axum::http::StatusCode::OK);
        assert_eq!(content_type, "text/vtt; charset=utf-8");
        assert_eq!(retry_after.as_deref(), Some("7"));
        assert!(String::from_utf8_lossy(&vtt).starts_with("WEBVTT"));

        let captured = store
            .lock()
            .unwrap()
            .clone()
            .expect("server captured the forwarded request");
        assert_eq!(captured.content_type.as_deref(), Some("audio/wav"));
        assert_eq!(captured.secret.as_deref(), Some("s3cr3t"));
        // Language is forwarded once, trimmed.
        assert_eq!(captured.language.as_deref(), Some("en-US"));
        assert_eq!(captured.body, audio.to_vec());
    }

    #[tokio::test]
    async fn handle_transcribe_requires_expiration_tag() {
        let response = handle_transcribe(
            State(test_state(Some("http://127.0.0.1:9"), 1)),
            transcribe_auth_header(vec![]),
            axum::extract::Query(TranscribeParams { language: None }),
            Body::from("audio"),
        )
        .await;

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn handle_transcribe_rejects_disallowed_server_tag() {
        let response = handle_transcribe(
            State(test_state(Some("http://127.0.0.1:9"), 1)),
            transcribe_auth_header(vec![
                future_expiration_tag(),
                vec!["server".to_string(), "https://evil.example".to_string()],
            ]),
            axum::extract::Query(TranscribeParams { language: None }),
            Body::from("audio"),
        )
        .await;

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn handle_transcribe_rejects_empty_body() {
        let response = handle_transcribe(
            State(test_state(Some("http://127.0.0.1:9"), 1)),
            transcribe_auth_header(vec![future_expiration_tag()]),
            axum::extract::Query(TranscribeParams { language: None }),
            Body::empty(),
        )
        .await;

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn handle_transcribe_sheds_when_admission_slots_are_exhausted() {
        let response = handle_transcribe(
            State(test_state(Some("http://127.0.0.1:9"), 0)),
            transcribe_auth_header(vec![future_expiration_tag()]),
            axum::extract::Query(TranscribeParams { language: None }),
            Body::from("audio"),
        )
        .await;

        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response.headers().get(header::RETRY_AFTER),
            Some(&HeaderValue::from_static(TRANSCRIBE_SHED_RETRY_AFTER))
        );
    }
}

/// Decodes a Blossom auth event, accepting either encoding: BUD-11 specifies
/// URL-safe unpadded Base64, while the current Divine client emits standard
/// padded Base64. Accepting both keeps deployed clients working while allowing
/// compliant `-`/`_`/unpadded tokens.
fn decode_auth_event(encoded: &str) -> Result<Vec<u8>> {
    use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
    use base64::Engine;
    for engine in [STANDARD, URL_SAFE_NO_PAD, URL_SAFE, STANDARD_NO_PAD] {
        if let Ok(bytes) = engine.decode(encoded) {
            return Ok(bytes);
        }
    }
    Err(anyhow!("Invalid base64 authorization event"))
}

fn validate_auth(headers: &axum::http::HeaderMap, required_action: &str) -> Result<NostrEvent> {
    let auth_header = headers
        .get(header::AUTHORIZATION)
        .ok_or_else(|| anyhow!("Authorization header required"))?
        .to_str()
        .map_err(|_| anyhow!("Invalid authorization header"))?;

    if !auth_header.starts_with("Nostr ") {
        return Err(anyhow!("Authorization must start with 'Nostr '"));
    }

    let event_json = decode_auth_event(&auth_header[6..])?;

    let event: NostrEvent =
        serde_json::from_slice(&event_json).map_err(|e| anyhow!("Invalid event JSON: {}", e))?;

    validate_event(&event, required_action)?;

    Ok(event)
}

fn validate_event(event: &NostrEvent, required_action: &str) -> Result<()> {
    // Check kind
    if event.kind != BLOSSOM_AUTH_KIND {
        return Err(anyhow!(
            "Invalid event kind: expected {}",
            BLOSSOM_AUTH_KIND
        ));
    }

    // Check action tag
    let action = get_tag_value(&event.tags, "t");
    if action.as_deref() != Some(required_action) {
        return Err(anyhow!(
            "Action mismatch: expected {}, got {:?}",
            required_action,
            action
        ));
    }

    // Check expiration
    if let Some(expiration) = get_tag_value(&event.tags, "expiration") {
        let exp: i64 = expiration.parse().unwrap_or(0);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        if now > exp {
            return Err(anyhow!("Authorization expired"));
        }
    }

    // Verify event ID
    let computed_id = compute_event_id(event)?;
    if computed_id != event.id {
        return Err(anyhow!("Invalid event ID"));
    }

    // Verify signature
    verify_signature(event)?;

    Ok(())
}

fn get_tag_value(tags: &[Vec<String>], tag_name: &str) -> Option<String> {
    tags.iter()
        .find(|tag| tag.len() >= 2 && tag[0] == tag_name)
        .map(|tag| tag[1].clone())
}

fn compute_event_id(event: &NostrEvent) -> Result<String> {
    let serialized = serde_json::to_string(&(
        0,
        &event.pubkey,
        event.created_at,
        event.kind,
        &event.tags,
        &event.content,
    ))
    .map_err(|e| anyhow!("Serialization error: {}", e))?;

    let mut hasher = Sha256::new();
    hasher.update(serialized.as_bytes());
    Ok(hex::encode(hasher.finalize()))
}

fn verify_signature(event: &NostrEvent) -> Result<()> {
    let pubkey_bytes = hex::decode(&event.pubkey).map_err(|_| anyhow!("Invalid pubkey hex"))?;
    let sig_bytes = hex::decode(&event.sig).map_err(|_| anyhow!("Invalid signature hex"))?;
    let msg_bytes = hex::decode(&event.id).map_err(|_| anyhow!("Invalid event ID hex"))?;

    // Convert Vec<u8> to [u8; 32] for pubkey
    let pubkey_array: [u8; 32] = pubkey_bytes
        .try_into()
        .map_err(|_| anyhow!("Invalid pubkey length"))?;

    let verifying_key =
        VerifyingKey::from_bytes(&pubkey_array).map_err(|e| anyhow!("Invalid pubkey: {}", e))?;

    let signature = Signature::try_from(sig_bytes.as_slice())
        .map_err(|e| anyhow!("Invalid signature: {}", e))?;

    // Use verify_prehash since the event ID is already a SHA-256 hash
    verifying_key
        .verify_prehash(&msg_bytes, &signature)
        .map_err(|_| anyhow!("Invalid signature"))?;

    Ok(())
}

fn get_extension(content_type: &str) -> &'static str {
    match media_type::normalize(content_type).as_str() {
        "image/png" => "png",
        "image/jpeg" => "jpg",
        "image/gif" => "gif",
        "image/webp" => "webp",
        "video/mp4" => "mp4",
        "video/webm" => "webm",
        "video/quicktime" => "mov",
        "audio/mpeg" => "mp3",
        "audio/ogg" => "ogg",
        "application/pdf" => "pdf",
        _ => "bin",
    }
}

fn is_transcribable_type(content_type: &str) -> bool {
    let normalized = media_type::normalize(content_type);
    normalized.starts_with("video/") || normalized.starts_with("audio/")
}

/// Trigger HLS transcoding for a video (fire-and-forget)
/// Sends a POST request to the divine-transcoder service
async fn trigger_transcoding(
    transcoder_url: &str,
    hash: &str,
    owner: &str,
    admission_credential: Option<reqwest::header::HeaderValue>,
) -> Result<()> {
    info!(
        "Triggering HLS transcoding for {} via {}",
        hash, transcoder_url
    );

    let authenticated = admission_credential.is_some();
    let (client, path) = if authenticated {
        (
            reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(std::time::Duration::from_secs(12))
                .build()?,
            "/transcode/queue",
        )
    } else {
        (reqwest::Client::new(), "/transcode")
    };
    let transcode_request = serde_json::json!({
        "hash": hash,
        "owner": owner
    });

    let mut request = client
        .post(format!("{transcoder_url}{path}"))
        .json(&transcode_request);
    if let Some(credential) = admission_credential {
        request = request.header(TRANSCODE_ADMISSION_HEADER, credential);
    }
    let response = request
        .send()
        .await
        .map_err(|e| anyhow!("Failed to call transcoder: {}", e))?;

    if authenticated && response.status() != reqwest::StatusCode::ACCEPTED {
        return Err(anyhow!(
            "Transcode admission rejected ({})",
            response.status()
        ));
    }
    if response.status().is_success() {
        info!("Transcoding triggered successfully for {}", hash);
        Ok(())
    } else {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        Err(anyhow!("Transcoder returned error {}: {}", status, body))
    }
}

/// Max audio body accepted by `POST /transcribe`. Matches the production ingress
/// limit for this host: the `divine-upload-server` HTTPRoute attaches the
/// `upload-body-size` SnippetsFilter (`client_max_body_size 16m`), which is a
/// location-context directive and so overrides the 100 MiB gateway-wide
/// `ClientSettingsPolicy`. Anything larger is rejected before it reaches this
/// handler, so a higher limit here would be a lie.
/// Editor clip audio (16 kHz mono PCM, ~32 KB/s) is far under this.
const MAX_TRANSCRIBE_AUDIO_BYTES: usize = 16 * 1024 * 1024;

/// Concurrent `/transcribe` requests admitted before shedding load. Caps the
/// buffered *inbound* audio at
/// `MAX_CONCURRENT_TRANSCRIBE * MAX_TRANSCRIBE_AUDIO_BYTES` (~128 MiB). The
/// downstream transcoder response is buffered separately and uncapped — a
/// trusted internal service returning small WebVTT — so it is not counted
/// here. Tune to the pod's memory limit; the transcoder's own semaphore is a
/// separate cap.
const MAX_CONCURRENT_TRANSCRIBE: usize = 8;

/// Retry-After (seconds, as sent) advertised when the local admission
/// semaphore sheds an over-capacity `/transcribe` request.
const TRANSCRIBE_SHED_RETRY_AFTER: &str = "5";

/// Content-Type stamped on the body forwarded to the transcoder. Editor clips
/// are extracted as 16 kHz mono WAV, so every inbound body is relabeled WAV
/// regardless of the client's declared type.
const TRANSCRIBE_FORWARD_CONTENT_TYPE: &str = "audio/wav";

/// Divine hosts a `t=media` transcription token may be `server`-scoped to
/// (BUD-11). A token carrying a `server` tag for any other domain is being
/// replayed from elsewhere and is rejected on this route.
const TRANSCRIBE_ALLOWED_SERVER_HOSTS: [&str; 2] = ["media.divine.video", "upload.divine.video"];

/// Reduces a BUD-11 `server` tag value to a bare lowercase host. Parses with
/// `url::Url` so the authority is extracted correctly — dropping userinfo,
/// path, and port — rather than a hand-rolled split that a crafted value such
/// as `https://evil.example/x://media.divine.video` or
/// `https://media.divine.video:x@evil.com` could slip past. Bare hosts (no
/// scheme) are supported by prepending `https://` before parsing.
fn server_tag_host(value: &str) -> String {
    let trimmed = value.trim();
    let candidate = if trimmed.contains("://") {
        trimmed.to_string()
    } else {
        format!("https://{trimmed}")
    };
    url::Url::parse(&candidate)
        .ok()
        .and_then(|parsed| parsed.host_str().map(str::to_ascii_lowercase))
        .unwrap_or_else(|| trimmed.to_ascii_lowercase())
}

/// Whether a `server` tag value targets this service (BUD-11 domain match).
fn transcribe_server_tag_allowed(server: &str) -> bool {
    TRANSCRIBE_ALLOWED_SERVER_HOSTS.contains(&server_tag_host(server).as_str())
}

#[derive(Debug, Deserialize)]
struct TranscribeParams {
    /// Optional BCP-47 recognition-language hint, forwarded to the transcoder.
    language: Option<String>,
}

/// POST /transcribe — authenticated proxy for synchronous audio transcription.
///
/// The editor posts extracted clip audio here (Blossom kind-24242 auth,
/// `t=media`) and gets WebVTT back. We forward the bytes to the private
/// transcoder's `/transcribe/audio` (the same service the by-hash flow uses)
/// and pass its response straight through.
///
/// Rate limiting lives at the edge (`media.divine.video`, divine-blossom). This
/// directly-reachable host adds local admission control (`transcribe_slots`) to
/// bound buffered-audio memory, not a per-pubkey throttle. An audio-hash result
/// cache in the transcoder remains a deferred optimization — every call is still
/// an uncached, billable provider request.
async fn handle_transcribe(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    Query(params): Query<TranscribeParams>,
    body: Body,
) -> Response {
    let auth_event = match validate_auth(&headers, "media") {
        Ok(event) => event,
        Err(error) => return auth_error_response(error),
    };
    // BUD-11: a transcription token must expire. `validate_auth` only checks
    // the `expiration` tag when present, so a token without one would be valid
    // forever — reject it here on this billable route.
    if get_tag_value(&auth_event.tags, "expiration").is_none() {
        return (
            StatusCode::UNAUTHORIZED,
            "Authorization must include an expiration tag",
        )
            .into_response();
    }

    // BUD-11: honor an explicit `server` scope. A token scoped to another
    // domain is being replayed here — `validate_auth` never inspects it.
    if let Some(server) = get_tag_value(&auth_event.tags, "server") {
        if !transcribe_server_tag_allowed(&server) {
            return (
                StatusCode::UNAUTHORIZED,
                "Authorization server tag does not match this host",
            )
                .into_response();
        }
    }

    let Some(transcriber_url) = state.config.transcriber_url.clone() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "Transcription is not configured",
        )
            .into_response();
    };

    // Admission control: cap concurrent buffered-audio memory. Acquired before
    // reading the body so an over-limit request is shed without buffering it.
    let _permit = match state.transcribe_slots.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(_) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                [(header::RETRY_AFTER, TRANSCRIBE_SHED_RETRY_AFTER)],
                "Transcription is busy; retry shortly",
            )
                .into_response();
        }
    };

    let audio = match axum::body::to_bytes(body, MAX_TRANSCRIBE_AUDIO_BYTES).await {
        Ok(bytes) => bytes,
        Err(error) => {
            // axum's `to_bytes` error is opaque: it fires both on oversize and
            // on a genuine mid-body stream failure (client disconnect, HTTP/2
            // RST, ingress read timeout). Log it so transient failures aren't
            // invisible; 413 stays the best-guess status since this cap mirrors
            // the ingress `client_max_body_size`.
            error!("Transcribe body read failed: {}", error);
            return (
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("Audio exceeds {} bytes", MAX_TRANSCRIBE_AUDIO_BYTES),
            )
                .into_response();
        }
    };
    if audio.is_empty() {
        return (StatusCode::BAD_REQUEST, "Empty audio body").into_response();
    }

    match proxy_transcribe_audio(
        &state.http_client,
        &transcriber_url,
        state.config.transcribe_shared_secret.as_deref(),
        audio,
        params.language.as_deref(),
    )
    .await
    {
        Ok((status, content_type, retry_after, body)) => {
            let mut response = Response::new(Body::from(body));
            *response.status_mut() = status;
            if let Ok(value) = HeaderValue::from_str(&content_type) {
                response.headers_mut().insert(header::CONTENT_TYPE, value);
            }
            if let Some(retry_after) = retry_after {
                if let Ok(value) = HeaderValue::from_str(&retry_after) {
                    response.headers_mut().insert(header::RETRY_AFTER, value);
                }
            }
            response
        }
        Err(error) => {
            error!("Transcribe proxy failed: {}", error);
            (StatusCode::BAD_GATEWAY, "Transcription service unavailable").into_response()
        }
    }
}

/// Builds the transcoder's `/transcribe/audio` URL, tolerating a trailing
/// slash on the configured base URL.
fn transcribe_audio_url(transcriber_url: &str) -> String {
    format!("{}/transcribe/audio", transcriber_url.trim_end_matches('/'))
}

/// Header carrying the shared secret the transcoder requires on
/// `/transcribe/audio` (that service is `--allow-unauthenticated`).
const TRANSCRIBE_SECRET_HEADER: &str = "X-Divine-Transcribe-Secret";

/// Forwards [audio] to the transcoder's `/transcribe/audio`, returning its
/// status, content-type, and body verbatim so WebVTT (or an error) passes
/// straight back to the caller.
///
/// [secret] is injected as the transcoder's shared-secret header; this is what
/// lets the transcoder trust that the request already passed this service's
/// Nostr auth. When it is `None` the header is omitted and the transcoder is
/// expected to reject the request; a startup `warn!` flags that misconfig.
async fn proxy_transcribe_audio(
    client: &reqwest::Client,
    transcriber_url: &str,
    secret: Option<&str>,
    audio: Bytes,
    language: Option<&str>,
) -> Result<(StatusCode, String, Option<String>, Bytes)> {
    let url = transcribe_audio_url(transcriber_url);
    let lang = language.map(str::trim).filter(|lang| !lang.is_empty());

    let mut request = client
        .post(&url)
        .header(
            reqwest::header::CONTENT_TYPE,
            TRANSCRIBE_FORWARD_CONTENT_TYPE,
        )
        .body(audio);
    if let Some(lang) = lang {
        request = request.query(&[("language", lang)]);
    }
    if let Some(secret) = secret {
        request = request.header(TRANSCRIBE_SECRET_HEADER, secret);
    }

    let response = request
        .send()
        .await
        .map_err(|e| anyhow!("Failed to call transcriber: {}", e))?;

    let status =
        StatusCode::from_u16(response.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("text/vtt; charset=utf-8")
        .to_string();
    // Forward a throttle backoff verbatim if the transcoder ever emits one
    // (429/503), so the caller isn't left guessing when to retry.
    let retry_after = response
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let body = response
        .bytes()
        .await
        .map_err(|e| anyhow!("Failed to read transcriber response: {}", e))?;

    Ok((status, content_type, retry_after, body))
}

/// Trigger transcript generation for audio/video (fire-and-forget)
async fn trigger_transcription(transcriber_url: &str, hash: &str, owner: &str) -> Result<()> {
    info!(
        "Triggering transcript generation for {} via {}",
        hash, transcriber_url
    );

    let client = reqwest::Client::new();
    let request_payload = serde_json::json!({
        "hash": hash,
        "owner": owner
    });

    let response = client
        .post(format!("{}/transcribe", transcriber_url))
        .header("Content-Type", "application/json")
        .json(&request_payload)
        .send()
        .await
        .map_err(|e| anyhow!("Failed to call transcriber: {}", e))?;

    if response.status().is_success() {
        info!("Transcription triggered successfully for {}", hash);
        Ok(())
    } else {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        Err(anyhow!("Transcriber returned error {}: {}", status, body))
    }
}

/// Handle migration requests - fetch from URL and upload to GCS
/// POST /migrate { "source_url": "https://cdn.example.com/hash", "expected_hash": "abc123" }
async fn handle_migrate(
    State(state): State<Arc<AppState>>,
    Json(request): Json<MigrateRequest>,
) -> Response {
    let _permit = match resources::acquire_mirror() {
        Ok(permit) => permit,
        Err(_) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                [(header::RETRY_AFTER, "5")],
            )
                .into_response()
        }
    };
    match process_migrate(state, request).await {
        Ok(response) => (StatusCode::OK, Json(response)).into_response(),
        Err(e) => {
            if let Some(response) = original_write::error_response(&e) {
                return response;
            }
            error!("Migration error: {}", e);
            (
                if e.is::<outbox::IntentConflict>() {
                    StatusCode::CONFLICT
                } else if e.downcast_ref::<resources::ResourceError>().is_some() {
                    StatusCode::PAYLOAD_TOO_LARGE
                } else {
                    StatusCode::INTERNAL_SERVER_ERROR
                },
                Json(ErrorResponse {
                    error: e.to_string(),
                }),
            )
                .into_response()
        }
    }
}

async fn process_migrate(state: Arc<AppState>, request: MigrateRequest) -> Result<MigrateResponse> {
    if state.original_write.is_some() {
        return Err(original_write::Error::Unavailable.into());
    }
    info!("Migration request for: {}", request.source_url);

    // Validate URL is from allowed Blossom/CDN sources
    // Expanded to include popular Blossom servers for BUD-04 mirror support
    let allowed_domains = [
        // Divine infrastructure
        "cdn.divine.video",
        "blossom.divine.video",
        // Satellite.earth
        "cdn.satellite.earth",
        "satellite.earth",
        // nostr.build - popular media host
        "nostr.build",
        "image.nostr.build",
        "media.nostr.build",
        "video.nostr.build",
        // void.cat - another popular host
        "void.cat",
        // Primal
        "primal.b-cdn.net",
        "media.primal.net",
        // Other Blossom servers
        "blossom.oxtr.dev",
        "blossom.primal.net",
        "files.sovbit.host",
        "blossom.f7z.io",
        "nostrcheck.me",
    ];
    let url = url::Url::parse(&request.source_url).map_err(|e| anyhow!("Invalid URL: {}", e))?;

    let host = url
        .host_str()
        .ok_or_else(|| anyhow!("URL must have a host"))?;
    if url.scheme() != "https"
        || !url.username().is_empty()
        || url.password().is_some()
        || !allowed_domains.iter().any(|d| mirror_host_matches(host, d))
    {
        return Err(anyhow!("Source URL must be from an allowed domain"));
    }

    // Fetch content from source
    let client = mirror_http_client(resources::mirror_fetch_timeout())?;
    let mut response = client
        .get(&request.source_url)
        .send()
        .await
        .map_err(|e| anyhow!("Failed to fetch source: {}", e))?;

    // If we get 401, try with Nostr auth
    if response.status() == reqwest::StatusCode::UNAUTHORIZED {
        info!("Source requires auth, attempting Nostr auth...");

        if let Some(nsec) = &state.config.migration_nsec {
            let auth_header = create_blossom_auth(nsec, "get", &request.source_url)?;
            response = client
                .get(&request.source_url)
                .header("Authorization", auth_header)
                .send()
                .await
                .map_err(|e| anyhow!("Failed to fetch source with auth: {}", e))?;
        } else {
            return Err(anyhow!(
                "Source requires auth but no MIGRATION_NSEC configured"
            ));
        }
    }

    if !response.status().is_success() {
        return Err(anyhow!("Source returned status: {}", response.status()));
    }

    // Get content type from response
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream")
        .to_string();

    // Stream and hash the content
    let mut hasher = Sha256::new();
    use tokio::io::AsyncWriteExt;
    let spool = NamedTempFile::new()?;
    let mut file = tokio::fs::File::from_std(spool.reopen()?);
    let mut total_size: u64 = 0;

    let mut stream = response.bytes_stream();
    while let Some(chunk_result) = stream.next().await {
        let chunk = chunk_result.map_err(|e| anyhow!("Stream error: {}", e))?;
        hasher.update(&chunk);
        total_size = total_size
            .checked_add(chunk.len() as u64)
            .ok_or_else(|| anyhow!("Upload size overflow"))?;
        resources::check_size(total_size)?;
        file.write_all(&chunk).await?;
    }

    file.flush().await?;
    let sha256_hash = hex::encode(hasher.finalize());

    // Verify hash if expected_hash is provided
    if let Some(expected) = &request.expected_hash {
        if &sha256_hash != expected {
            return Err(anyhow!(
                "Hash mismatch: expected {}, got {}",
                expected,
                sha256_hash
            ));
        }
    }

    finish_migrate_storage(
        &state,
        &request,
        sha256_hash,
        total_size,
        content_type,
        spool.path(),
    )
    .await
}

async fn finish_migrate_storage(
    state: &AppState,
    request: &MigrateRequest,
    sha256_hash: String,
    total_size: u64,
    content_type: String,
    path: &std::path::Path,
) -> Result<MigrateResponse> {
    let historical = if state.processing_outbox.is_none() {
        outbox::historical_outbox(&state.media_storage, &sha256_hash, "").await?
    } else {
        None
    };
    let processing_outbox = state.processing_outbox.as_ref().or(historical.as_ref());
    let has_processing_history = state.media_storage.coordination_url().await.is_some();
    let trusted_owner = migration_owner(
        request.owner.as_deref(),
        processing_outbox.is_some() || has_processing_history,
    );
    let owner = trusted_owner.unwrap_or("");
    let resolved = outbox::resolve_admission(
        &state.media_storage,
        processing_outbox,
        &sha256_hash,
        total_size,
        &content_type,
        owner,
        false,
    )
    .await?;
    let storage = resolved.storage;
    let selected_outbox = resolved.processing_outbox;
    let processing_outbox = selected_outbox.as_ref();
    let written = storage
        .put_file(&sha256_hash, path, &content_type, trusted_owner)
        .await?;

    if let Some(outbox) = processing_outbox {
        outbox
            .enqueue_upload(
                &sha256_hash,
                total_size,
                &content_type,
                owner,
                written.objects,
            )
            .await?;
    }

    info!(
        "Migrated {} bytes as {} from {} (owner: {:?})",
        total_size, sha256_hash, request.source_url, request.owner
    );

    Ok(MigrateResponse {
        sha256: sha256_hash,
        size: total_size,
        content_type,
        migrated: written.newly_stored,
        source_url: request.source_url.clone(),
    })
}

fn migration_owner(owner: Option<&str>, outbox_enabled: bool) -> Option<&str> {
    // /migrate has no caller proof. Legacy metadata is not ownership authority;
    // do not promote an untrusted declaration into per-owner registration.
    if outbox_enabled {
        None
    } else {
        owner
    }
}

fn mirror_http_client(timeout: std::time::Duration) -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(std::time::Duration::from_secs(10))
        .timeout(timeout)
        .build()
        .map_err(|_| anyhow!("Mirror HTTP client initialization failed"))
}

fn mirror_host_matches(host: &str, domain: &str) -> bool {
    host == domain || host.ends_with(&format!(".{domain}"))
}

/// Create a Blossom auth header from an nsec
/// nsec is a bech32-encoded Nostr secret key
fn create_blossom_auth(nsec: &str, action: &str, _url: &str) -> Result<String> {
    // Decode nsec (bech32)
    let secret_key_bytes = decode_nsec(nsec)?;

    // Create signing key
    let signing_key = SigningKey::from_bytes(&secret_key_bytes)
        .map_err(|e| anyhow!("Invalid secret key: {}", e))?;

    // Get public key
    let verifying_key = signing_key.verifying_key();
    let pubkey_bytes = verifying_key.to_bytes();
    let pubkey_hex = hex::encode(pubkey_bytes);

    // Create event timestamp
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;

    // Create expiration (5 minutes from now)
    let expiration = now + 300;

    // Create tags
    let tags = vec![
        vec!["t".to_string(), action.to_string()],
        vec!["expiration".to_string(), expiration.to_string()],
    ];

    // Create event (without id and sig)
    let event_data = serde_json::json!([0, pubkey_hex, now, BLOSSOM_AUTH_KIND, tags, ""]);

    // Hash to get event ID
    let event_str = serde_json::to_string(&event_data)?;
    let mut hasher = Sha256::new();
    hasher.update(event_str.as_bytes());
    let event_id = hex::encode(hasher.finalize());

    // Sign the event ID
    let id_bytes = hex::decode(&event_id)?;
    let signature = signing_key
        .sign_prehash(&id_bytes)
        .map_err(|e| anyhow!("Signing error: {}", e))?;
    let sig_hex = hex::encode(signature.to_bytes());

    // Create full event
    let event = serde_json::json!({
        "id": event_id,
        "pubkey": pubkey_hex,
        "created_at": now,
        "kind": BLOSSOM_AUTH_KIND,
        "tags": tags,
        "content": "",
        "sig": sig_hex
    });

    // Base64 encode for Authorization header
    let event_json = serde_json::to_string(&event)?;
    let encoded = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, event_json);

    Ok(format!("Nostr {}", encoded))
}

/// Decode an nsec (bech32-encoded Nostr secret key) to raw bytes
fn decode_nsec(nsec: &str) -> Result<[u8; 32]> {
    if !nsec.starts_with("nsec1") {
        return Err(anyhow!("Invalid nsec: must start with 'nsec1'"));
    }

    // Simple bech32 decode (Nostr uses bech32 without checksum verification for keys)
    let data = &nsec[5..]; // Skip "nsec1" prefix

    // Bech32 alphabet
    const CHARSET: &str = "qpzry9x8gf2tvdw0s3jn54khce6mua7l";

    let mut bits: Vec<u8> = Vec::new();
    for c in data.chars() {
        let val = CHARSET
            .find(c)
            .ok_or_else(|| anyhow!("Invalid bech32 character: {}", c))? as u8;
        bits.push(val);
    }

    // Convert 5-bit groups to 8-bit bytes
    let mut result = Vec::new();
    let mut acc: u32 = 0;
    let mut bits_count = 0;

    for val in bits {
        acc = (acc << 5) | (val as u32);
        bits_count += 5;
        while bits_count >= 8 {
            bits_count -= 8;
            result.push((acc >> bits_count) as u8);
            acc &= (1 << bits_count) - 1;
        }
    }

    // Take the first 32 bytes (ignore any padding/checksum)
    if result.len() < 32 {
        return Err(anyhow!("Invalid nsec: decoded data too short"));
    }

    let mut key = [0u8; 32];
    key.copy_from_slice(&result[..32]);
    Ok(key)
}

#[cfg(test)]
mod b2_primary_processing_tests {
    #[test]
    fn b2_primary_keeps_legacy_handoff_and_rejects_intake_only_suppression() {
        use crate::storage::WriteMode;
        assert!(super::validate_processing_policy(WriteMode::B2Primary, false, false).is_ok());
        for (url, token) in [(true, false), (false, true), (true, true)] {
            assert!(super::validate_processing_policy(WriteMode::B2Primary, url, token).is_err());
        }
        assert!(super::validate_processing_policy(WriteMode::Dual, true, true).is_ok());
    }
}
