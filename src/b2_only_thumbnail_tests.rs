//! Thumbnails in B2-primary mode are stored in B2 only: no GCS admission
//! record and no GCS backup, even while original media backups are enabled.
use crate::storage::{B2Store, MediaStorage, StorageProvider, WriteMode};
use axum::{
    extract::State,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
    Json, Router,
};
use bytes::Bytes;
use google_cloud_storage::client::{Client as GcsClient, ClientConfig};
use std::{
    collections::HashMap,
    future::IntoFuture,
    sync::{Arc, Mutex},
};

#[derive(Clone)]
struct Stored {
    bytes: Bytes,
    mime: String,
    owner: Option<String>,
    generation: i64,
}

/// Every object each provider holds, by key, and every write it accepted.
#[derive(Default)]
struct Providers {
    b2: HashMap<String, Stored>,
    gcs: HashMap<String, Stored>,
    writes: Vec<String>,
    fail_b2_writes: bool,
}

struct Fixture {
    storage: MediaStorage,
    providers: Arc<Mutex<Providers>>,
    server: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

fn query(uri: &Uri) -> HashMap<String, String> {
    url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
        .into_owned()
        .collect()
}

fn position(bytes: &[u8], pattern: &[u8]) -> usize {
    bytes
        .windows(pattern.len())
        .position(|window| window == pattern)
        .expect("multipart boundary")
}

/// Split a GCS multipart upload into its JSON metadata and media bytes.
fn multipart(body: &Bytes) -> (serde_json::Value, Bytes) {
    let start = position(body, b"\r\n\r\n") + 4;
    let end = start + position(&body[start..], b"\r\n--");
    let metadata = serde_json::from_slice(&body[start..end]).unwrap();
    let start = end + position(&body[end..], b"\r\n\r\n") + 4;
    let end = body
        .windows(4)
        .rposition(|window| window == b"\r\n--")
        .unwrap();
    (metadata, body.slice(start..end))
}

fn gcs(state: &mut Providers, method: Method, uri: &Uri, body: Bytes) -> Response {
    let mut query = query(uri);
    let error = |code: u16| {
        (
            StatusCode::from_u16(code).unwrap(),
            Json(serde_json::json!({"error":{"code":code,"message":"fixture","errors":[]}})),
        )
            .into_response()
    };
    let resource = |name: &str, stored: &Stored| {
        Json(serde_json::json!({
            "name": name, "bucket": "fixture-gcs", "id": "test", "etag": "test",
            "generation": stored.generation.to_string(), "metageneration": "1",
            "selfLink": "test", "mediaLink": "test",
            "size": stored.bytes.len().to_string(), "contentType": stored.mime,
            "metadata": stored.owner.iter().map(|owner| ("owner", owner)).collect::<HashMap<_, _>>(),
        }))
        .into_response()
    };
    if method == Method::POST {
        let (name, mime, owner, bytes) = match query.remove("name") {
            Some(name) => (name, "application/json".to_string(), None, body),
            None => {
                let (metadata, bytes) = multipart(&body);
                (
                    metadata["name"].as_str().unwrap().to_string(),
                    metadata["contentType"].as_str().unwrap().to_string(),
                    metadata["metadata"]["owner"].as_str().map(str::to_owned),
                    bytes,
                )
            }
        };
        let current = state.gcs.get(&name).map_or(0, |stored| stored.generation);
        if query.get("ifGenerationMatch") != Some(&current.to_string()) {
            return error(412);
        }
        let stored = Stored {
            bytes,
            mime,
            owner,
            generation: current + 1,
        };
        state.writes.push(format!("gcs:{name}"));
        state.gcs.insert(name.clone(), stored.clone());
        return resource(&name, &stored);
    }
    let encoded = uri.path().split("/o/").nth(1).unwrap_or_default();
    let name = url::form_urlencoded::parse(format!("name={encoded}").as_bytes())
        .next()
        .unwrap()
        .1
        .into_owned();
    match state.gcs.get(&name) {
        None => error(404),
        Some(stored) if query.get("alt").is_some_and(|alt| alt == "media") => {
            stored.bytes.clone().into_response()
        }
        Some(stored) => resource(&name, stored),
    }
}

async fn origin(
    State(state): State<Arc<Mutex<Providers>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let mut state = state.lock().unwrap();
    if uri.path().contains("/storage/") {
        return gcs(&mut state, method, &uri, body);
    }
    let key = uri.path().rsplit('/').next().unwrap().to_string();
    if method == Method::PUT {
        if state.fail_b2_writes {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        let mime = headers["content-type"].to_str().unwrap().to_string();
        let owner = headers
            .get("x-amz-meta-owner")
            .map(|owner| owner.to_str().unwrap().to_owned());
        state.writes.push(format!("b2:{key}"));
        state.b2.insert(
            key,
            Stored {
                bytes: body,
                mime,
                owner,
                generation: 1,
            },
        );
        return ([("x-amz-version-id", "b2-version-1")], "").into_response();
    }
    match state.b2.get(&key) {
        None => StatusCode::NOT_FOUND.into_response(),
        Some(stored) => {
            let mut response = (
                [
                    ("x-amz-version-id", "b2-version-1"),
                    ("content-type", stored.mime.as_str()),
                ],
                stored.bytes.clone(),
            )
                .into_response();
            if let Some(owner) = &stored.owner {
                response
                    .headers_mut()
                    .insert("x-amz-meta-owner", owner.parse().unwrap());
            }
            response
        }
    }
}

impl Fixture {
    /// Production policy: B2 is primary and original media backups are on.
    async fn new() -> Self {
        let providers = Arc::new(Mutex::new(Providers::default()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new()
            .fallback(origin)
            .with_state(providers.clone())
            .layer(axum::extract::DefaultBodyLimit::disable());
        let server = tokio::spawn(axum::serve(listener, app).into_future());
        let gcs = GcsClient::new(
            ClientConfig {
                storage_endpoint: endpoint.clone(),
                ..Default::default()
            }
            .anonymous(),
        );
        let b2 = B2Store::new(
            "fixture-b2".into(),
            "us-west-001".into(),
            "fixture".into(),
            "fixture".into(),
        )
        .unwrap()
        .with_endpoint(endpoint);
        let storage = MediaStorage::new(
            WriteMode::B2Primary,
            Some(gcs),
            "fixture-gcs".into(),
            Some(b2),
        )
        .unwrap();
        assert!(storage.requires_second_copy());
        Self {
            storage,
            providers,
            server,
        }
    }

    /// Place a video in B2 without a write record, like migrated media.
    fn hold_video(&self, hash: &str) {
        self.providers.lock().unwrap().b2.insert(
            hash.into(),
            Stored {
                bytes: Bytes::from(crate::tests::synthetic_test_video()),
                mime: "video/mp4".into(),
                owner: None,
                generation: 1,
            },
        );
    }

    async fn request_thumbnail(&self, hash: &str) -> Bytes {
        let mut state = crate::tests::test_state(None, 1);
        Arc::get_mut(&mut state).unwrap().media_storage = self.storage.clone();
        let response = crate::handle_thumbnail_generate(
            State(state),
            axum::extract::Path(hash.into()),
            HeaderMap::new(),
        )
        .await
        .into_response();
        assert_eq!(response.status(), StatusCode::OK);
        axum::body::to_bytes(response.into_body(), 10 * 1024 * 1024)
            .await
            .unwrap()
    }

    fn writes(&self) -> Vec<String> {
        self.providers.lock().unwrap().writes.clone()
    }
}

#[tokio::test]
async fn generated_thumbnail_is_stored_in_b2_without_touching_gcs_and_then_reused() {
    let _guard = crate::tests::ADMISSION_TEST_MUTEX.lock().await;
    let f = Fixture::new().await;
    let hash = "a".repeat(64);
    f.hold_video(&hash);

    let generated = f.request_thumbnail(&hash).await;
    assert!(generated.starts_with(&[0xFF, 0xD8]), "expected a JPEG");
    assert_eq!(f.writes(), [format!("b2:{hash}.jpg")]);
    assert!(f.providers.lock().unwrap().gcs.is_empty());

    // With the video gone, only the stored copy can answer.
    f.providers.lock().unwrap().b2.remove(&hash);
    assert_eq!(f.request_thumbnail(&hash).await, generated);
    assert_eq!(f.writes().len(), 1);
}

#[tokio::test]
async fn failed_thumbnail_write_is_retried_by_the_next_request() {
    let _guard = crate::tests::ADMISSION_TEST_MUTEX.lock().await;
    let f = Fixture::new().await;
    let hash = "a".repeat(64);
    f.hold_video(&hash);
    f.providers.lock().unwrap().fail_b2_writes = true;
    f.request_thumbnail(&hash).await;
    assert!(f.writes().is_empty());

    f.providers.lock().unwrap().fail_b2_writes = false;
    f.request_thumbnail(&hash).await;
    assert_eq!(f.writes(), [format!("b2:{hash}.jpg")]);
}

#[tokio::test]
async fn recorded_two_copy_thumbnail_is_served_from_b2_without_its_gcs_copy() {
    let _guard = crate::tests::ADMISSION_TEST_MUTEX.lock().await;
    let f = Fixture::new().await;
    let hash = "a".repeat(64);
    let thumb = format!("{hash}.jpg");
    f.storage
        .put(&thumb, Bytes::from_static(b"stored"), "image/jpeg", None)
        .await
        .unwrap();
    let before = f.writes();
    assert!(before.contains(&format!("gcs:{thumb}")));

    f.providers.lock().unwrap().gcs.remove(&thumb).unwrap();
    assert_eq!(f.request_thumbnail(&hash).await, "stored");
    assert_eq!(f.writes(), before);
}

#[tokio::test]
async fn unfinished_recorded_thumbnail_write_is_never_repeated() {
    let _guard = crate::tests::ADMISSION_TEST_MUTEX.lock().await;
    let f = Fixture::new().await;
    let hash = "a".repeat(64);
    let thumb = format!("{hash}.jpg");
    f.hold_video(&hash);
    // An older image issued this write and never learned its outcome.
    f.providers.lock().unwrap().fail_b2_writes = true;
    f.storage
        .put(&thumb, Bytes::from_static(b"stored"), "image/jpeg", None)
        .await
        .unwrap_err();
    f.providers.lock().unwrap().fail_b2_writes = false;

    let served = f.request_thumbnail(&hash).await;
    assert!(served.starts_with(&[0xFF, 0xD8]));
    assert!(!f.writes().contains(&format!("b2:{thumb}")));
    assert!(!f.writes().contains(&format!("gcs:{thumb}")));
}

/// Uploads the synthetic video through `PUT /upload`; returns its hash.
async fn upload_video(state: Arc<crate::AppState>) -> (StatusCode, String) {
    use sha2::Digest;
    use tower::ServiceExt;
    let video = crate::tests::synthetic_test_video();
    let hash = hex::encode(sha2::Sha256::digest(&video));
    let mut request = axum::http::Request::builder()
        .method(Method::PUT)
        .uri("/upload")
        .body(axum::body::Body::from(video))
        .unwrap();
    *request.headers_mut() = crate::video_processing_tests::auth_headers();
    request
        .headers_mut()
        .insert("content-type", "video/mp4".parse().unwrap());
    let response = crate::build_router(state).oneshot(request).await.unwrap();
    (response.status(), hash)
}

#[tokio::test]
async fn direct_upload_backs_up_the_video_but_stores_its_thumbnail_in_b2_only() {
    let f = Fixture::new().await;
    let mut state = crate::tests::test_state(None, 1);
    Arc::get_mut(&mut state).unwrap().media_storage = f.storage.clone();
    let (status, hash) = upload_video(state).await;
    assert_eq!(status, StatusCode::OK);

    let providers = f.providers.lock().unwrap();
    assert!(providers.b2.contains_key(&hash));
    assert!(providers.gcs.contains_key(&hash), "originals keep backups");
    assert!(providers.b2.contains_key(&format!("{hash}.jpg")));
    // One admission record, for the original, and the original's backup.
    assert_eq!(providers.gcs.len(), 2);
    assert!(!providers.gcs.contains_key(&format!("{hash}.jpg")));
}

/// Storage attached to a coordination database, whose uploads may need a
/// receipt that names both thumbnail copies.
async fn coordinated() -> Option<(Fixture, crate::outbox::ProcessingOutbox, String)> {
    let url = crate::outbox::tests::isolated_database_url().await?;
    let outbox = crate::outbox::ProcessingOutbox::connect(
        &url,
        "https://processor.invalid/finalized",
        "fixture-token",
    )
    .await
    .unwrap();
    let f = Fixture::new().await;
    f.storage.initialize_coordination(Some(&url)).await.unwrap();
    Some((f, outbox, url))
}

#[tokio::test]
async fn direct_upload_that_needs_a_thumbnail_receipt_stores_both_copies() {
    let Some((f, outbox, url)) = coordinated().await else {
        return;
    };
    let mut state = crate::tests::test_state(None, 1);
    let inner = Arc::get_mut(&mut state).unwrap();
    inner.media_storage = f.storage.clone();
    inner.processing_outbox = Some(outbox);
    let (status, hash) = upload_video(state).await;
    assert_eq!(status, StatusCode::OK);
    let thumb = format!("{hash}.jpg");
    assert!(f.providers.lock().unwrap().b2.contains_key(&thumb));
    assert!(f.providers.lock().unwrap().gcs.contains_key(&thumb));
    let receipts: i64 = crate::coordination::connect(&url)
        .await
        .unwrap()
        .query_one(
            "SELECT count(*) FROM upload_processing_intents WHERE sync_thumbnail_receipt IS NOT NULL",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(receipts, 1);
}

#[tokio::test]
async fn on_demand_thumbnail_is_recorded_when_an_upload_may_need_its_receipt() {
    let _guard = crate::tests::ADMISSION_TEST_MUTEX.lock().await;
    let Some((f, _outbox, _url)) = coordinated().await else {
        return;
    };
    let hash = "a".repeat(64);
    let thumb = format!("{hash}.jpg");
    f.hold_video(&hash);
    f.request_thumbnail(&hash).await;
    assert!(f.providers.lock().unwrap().gcs.contains_key(&thumb));

    // An upload that extracted different bytes is refused by the shared
    // record, and its retry reuses the stored thumbnail.
    f.storage
        .put_derivative(&thumb, Bytes::from_static(b"other"), "image/jpeg")
        .await
        .unwrap_err();
    let retried = crate::extract_and_upload_thumbnail(
        &f.storage,
        "https://media.example",
        &hash,
        Bytes::new(),
        None,
    )
    .await
    .unwrap();
    let providers: Vec<_> = retried
        .verified
        .objects
        .iter()
        .map(|object| object.provider)
        .collect();
    assert_eq!(providers, [StorageProvider::B2, StorageProvider::Gcs]);
}

#[tokio::test]
async fn completed_b2_only_thumbnail_record_does_not_gain_a_backup() {
    let f = Fixture::new().await;
    let thumb = format!("{}.jpg", "a".repeat(64));
    let stored = Bytes::from_static(b"stored");
    // Recorded by an earlier release while media backups were off.
    f.storage
        .clone()
        .with_gcs_backup_enabled(false)
        .put(&thumb, stored.clone(), "image/jpeg", None)
        .await
        .unwrap();
    let before = f.writes();
    let result = f
        .storage
        .put_derivative(&thumb, stored, "image/jpeg")
        .await
        .unwrap();
    assert_eq!(result.objects.len(), 1);
    assert!(!f.providers.lock().unwrap().gcs.contains_key(&thumb));
    assert!(!f.writes()[before.len()..]
        .iter()
        .any(|w| !w.contains("__resumable")));
}

#[tokio::test]
async fn unrecorded_thumbnail_write_returns_its_pinned_b2_version() {
    let f = Fixture::new().await;
    let thumb = format!("{}.jpg", "a".repeat(64));
    let written = f
        .storage
        .put_derivative(&thumb, Bytes::from_static(b"stored"), "image/jpeg")
        .await
        .unwrap();
    assert!(written.newly_stored);
    assert_eq!(written.objects.len(), 1);
    assert_eq!(written.objects[0].provider, StorageProvider::B2);
    assert_eq!(written.objects[0].key, thumb);
    assert_eq!(written.objects[0].version.as_deref(), Some("b2-version-1"));
}
