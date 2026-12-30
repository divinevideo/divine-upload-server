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
    source_reads: Vec<(Option<String>, usize)>,
    b2_heads: Vec<String>,
    b2_503_budget: HashMap<(String, String), usize>,
    ignore_range: bool,
    throttle: bool,
    fault: Option<&'static str>,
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
    let (response, delay) = {
        let mut state = state.lock().unwrap();
        let reads = state.source_reads.len();
        let response = respond(&mut state, method, uri, headers, body);
        let delay = if state.throttle && state.source_reads.len() > reads {
            // Benchmark only: model 5 ms per source GET plus 10 MiB/s.
            let bytes = state.source_reads.last().unwrap().1;
            Some(std::time::Duration::from_secs_f64(
                0.005 + bytes as f64 / 10_485_760.0,
            ))
        } else {
            None
        };
        (response, delay)
    };
    if let Some(delay) = delay {
        tokio::time::sleep(delay).await;
    }
    response
}

fn respond(
    state: &mut Providers,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if uri.path().contains("/storage/") {
        return gcs(state, method, &uri, body);
    }
    let key = uri.path().rsplit('/').next().unwrap().to_string();
    if method == Method::HEAD {
        state.b2_heads.push(key.clone());
    }
    if let Some(remaining) = state
        .b2_503_budget
        .get_mut(&(method.as_str().to_string(), key.clone()))
    {
        if *remaining > 0 {
            *remaining -= 1;
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
    }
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
    if method == Method::GET && !key.ends_with(".jpg") {
        let Some(stored) = state.b2.get(&key) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        let bytes = stored.bytes.clone();
        let range = headers.get("range").map(|h| h.to_str().unwrap().to_owned());
        if let Some(range) = &range {
            assert_eq!(query(&uri)["versionId"], "b2-version-1");
            assert!(headers["authorization"]
                .to_str()
                .unwrap()
                .contains(";range;"));
            if state.fault == Some("denied") {
                return StatusCode::FORBIDDEN.into_response();
            }
            if state.fault == Some("unsupported") {
                state.source_reads.push((Some(range.clone()), 0));
                return StatusCode::RANGE_NOT_SATISFIABLE.into_response();
            }
            let ignore_resume =
                state.fault == Some("ignore_resume") && !range.starts_with("bytes=0-");
            if !state.ignore_range && !ignore_resume {
                let (start, end) = range
                    .strip_prefix("bytes=")
                    .unwrap()
                    .split_once('-')
                    .unwrap();
                let part =
                    bytes.slice(start.parse::<usize>().unwrap()..=end.parse::<usize>().unwrap());
                let mut content_range = format!("bytes {start}-{end}/{}", bytes.len());
                let mut version = "b2-version-1";
                let mut body = part;
                match state.fault {
                    Some("range") => content_range = "bytes 1-1048576/9999999".into(),
                    Some("version") if start != "0" => version = "b2-version-2",
                    Some("short") => body = body.slice(1..),
                    Some("corrupt") if start != "0" => body = vec![0; body.len()].into(),
                    _ => {}
                }
                state.source_reads.push((Some(range.clone()), body.len()));
                return (
                    StatusCode::PARTIAL_CONTENT,
                    [
                        ("x-amz-version-id", version.to_owned()),
                        ("content-range", content_range),
                    ],
                    body,
                )
                    .into_response();
            }
        }
        state.source_reads.push((range, bytes.len()));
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

    async fn response(&self, hash: &str) -> Response {
        let mut state = crate::tests::test_state(None, 1);
        Arc::get_mut(&mut state).unwrap().media_storage = self.storage.clone();
        crate::handle_thumbnail_generate(
            State(state),
            axum::extract::Path(hash.into()),
            HeaderMap::new(),
        )
        .await
        .into_response()
    }

    async fn request_thumbnail(&self, hash: &str) -> Bytes {
        let response = self.response(hash).await;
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

fn changing_mp4(fast_start: bool) -> Bytes {
    let file = tempfile::NamedTempFile::with_suffix(".mp4").unwrap();
    let mut ffmpeg = std::process::Command::new("ffmpeg");
    ffmpeg.args([
        "-y",
        "-v",
        "error",
        "-f",
        "lavfi",
        "-i",
        "testsrc2=size=640x360:rate=24:duration=9",
        "-c:v",
        "mpeg4",
        "-q:v",
        "3",
        "-threads",
        "1",
    ]);
    if fast_start {
        ffmpeg.args(["-movflags", "+faststart"]);
    }
    assert!(ffmpeg.arg(file.path()).status().unwrap().success());
    let data = std::fs::read(file.path()).unwrap();
    assert!(data.len() > 2 * 1024 * 1024);
    Bytes::from(data)
}

impl Fixture {
    async fn verified_video(&self, bytes: Bytes) -> String {
        use sha2::Digest;
        let hash = hex::encode(sha2::Sha256::digest(&bytes));
        self.storage
            .put(&hash, bytes, "video/mp4", None)
            .await
            .unwrap();
        self.providers.lock().unwrap().source_reads.clear();
        hash
    }
}

#[tokio::test]
async fn verified_fast_start_thumbnail_matches_full_jpeg_with_one_prefix() {
    let _guard = crate::tests::ADMISSION_TEST_MUTEX.lock().await;
    let f = Fixture::new().await;
    let video = changing_mp4(true);
    let hash = f.verified_video(video.clone()).await;
    let full = crate::thumbnail::extract_thumbnail(&video).unwrap();
    assert_eq!(f.request_thumbnail(&hash).await, full.data);
    assert_eq!(
        f.providers.lock().unwrap().source_reads,
        [(Some("bytes=0-1048575".into()), 1048576)]
    );
}

#[tokio::test]
async fn late_metadata_and_ignored_range_transfer_one_video() {
    let _guard = crate::tests::ADMISSION_TEST_MUTEX.lock().await;
    let video = changing_mp4(false);
    let full = crate::thumbnail::extract_thumbnail(&video).unwrap();
    for ignore in [false, true] {
        let f = Fixture::new().await;
        let hash = f.verified_video(video.clone()).await;
        f.providers.lock().unwrap().ignore_range = ignore;
        assert_eq!(f.request_thumbnail(&hash).await, full.data);
        let state = f.providers.lock().unwrap();
        assert_eq!(state.source_reads.len(), if ignore { 1 } else { 2 });
        assert_eq!(state.source_reads[0].0.as_deref(), Some("bytes=0-1048575"));
        if !ignore {
            assert_eq!(
                state.source_reads[1].0,
                Some(format!("bytes=1048576-{}", video.len() - 1))
            );
        }
        assert_eq!(
            state.source_reads.iter().map(|r| r.1).sum::<usize>(),
            video.len()
        );
    }
}

#[tokio::test]
async fn short_clip_needs_whole_input_before_zero_second_retry() {
    let _guard = crate::tests::ADMISSION_TEST_MUTEX.lock().await;
    let file = tempfile::NamedTempFile::with_suffix(".mp4").unwrap();
    assert!(std::process::Command::new("ffmpeg")
        .args([
            "-y",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=64x64:rate=8:duration=0.5",
            "-movflags",
            "+faststart"
        ])
        .arg(file.path())
        .status()
        .unwrap()
        .success());
    // Leave the samples intact and pad the last mdat box past the prefix.
    let mut video = std::fs::read(file.path()).unwrap();
    let start = position(&video, b"mdat") - 4;
    video.resize(3 * 1024 * 1024, 0);
    let size = (video.len() - start) as u32;
    video[start..start + 4].copy_from_slice(&size.to_be_bytes());
    let full = crate::thumbnail::extract_thumbnail(&video).unwrap();
    let mut f = Fixture::new().await;
    f.storage = f.storage.clone().with_gcs_backup_enabled(false);
    let hash = f.verified_video(video.into()).await;
    assert_eq!(f.request_thumbnail(&hash).await, full.data);
    assert_eq!(f.providers.lock().unwrap().source_reads.len(), 2);
}

#[tokio::test]
async fn rejected_or_inconsistent_ranges_never_produce_a_thumbnail() {
    let _guard = crate::tests::ADMISSION_TEST_MUTEX.lock().await;
    let f = Fixture::new().await;
    let hash = f.verified_video(changing_mp4(false)).await;
    for fault in ["denied", "range", "short", "version", "corrupt"] {
        f.providers.lock().unwrap().fault = Some(fault);
        assert_eq!(
            f.response(&hash).await.status(),
            StatusCode::NOT_FOUND,
            "{fault}"
        );
        let mut state = f.providers.lock().unwrap();
        assert!(!state.b2.contains_key(&format!("{hash}.jpg")));
        assert!(state
            .source_reads
            .drain(..)
            .all(|(range, _)| range.is_some()));
    }
}

#[tokio::test]
async fn outbox_digest_mismatch_never_retries_the_same_original_unchecked() {
    let _guard = crate::tests::ADMISSION_TEST_MUTEX.lock().await;
    let Some((f, outbox, _url)) = coordinated().await else {
        return;
    };
    let mut state = crate::tests::test_state(None, 1);
    let inner = Arc::get_mut(&mut state).unwrap();
    inner.media_storage = f.storage.clone();
    inner.processing_outbox = Some(outbox);
    let (status, hash) = upload_video(state.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert!(!state
        .processing_outbox
        .as_ref()
        .unwrap()
        .source_objects(&hash)
        .await
        .unwrap()
        .is_empty());
    let other = changing_mp4(true);
    {
        let mut providers = f.providers.lock().unwrap();
        let thumb = format!("{hash}.jpg");
        providers.b2.remove(&thumb);
        providers.gcs.remove(&thumb);
        providers.b2.get_mut(&hash).unwrap().bytes = other.clone();
        providers.gcs.get_mut(&hash).unwrap().bytes = other;
        providers.source_reads.clear();
    }
    let response =
        crate::handle_thumbnail_generate(State(state), axum::extract::Path(hash), HeaderMap::new())
            .await
            .into_response();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let providers = f.providers.lock().unwrap();
    assert_eq!(providers.source_reads.len(), 1);
    assert_eq!(providers.source_reads[0].0, None);
}

#[tokio::test]
async fn range_refusal_and_ignored_resume_reuse_the_pinned_full_response() {
    let _guard = crate::tests::ADMISSION_TEST_MUTEX.lock().await;
    let video = changing_mp4(false);
    let full = crate::thumbnail::extract_thumbnail(&video).unwrap();
    for fault in ["unsupported", "ignore_resume"] {
        let f = Fixture::new().await;
        let hash = f.verified_video(video.clone()).await;
        f.providers.lock().unwrap().fault = Some(fault);
        assert_eq!(f.request_thumbnail(&hash).await, full.data);
        let state = f.providers.lock().unwrap();
        assert_eq!(state.source_reads.len(), 2);
        assert_eq!(
            state.source_reads[0].1,
            if fault == "unsupported" { 0 } else { 1048576 }
        );
        assert_eq!(state.source_reads[1].1, video.len());
    }
}

#[tokio::test]
async fn unverified_or_changed_sources_do_not_use_ranges() {
    let _guard = crate::tests::ADMISSION_TEST_MUTEX.lock().await;
    let video = changing_mp4(true);
    let f = Fixture::new().await;
    let hash = f.verified_video(video.clone()).await;
    let key = f
        .providers
        .lock()
        .unwrap()
        .gcs
        .keys()
        .find(|k| k.starts_with("__resumable/"))
        .unwrap()
        .clone();
    let record = f.providers.lock().unwrap().gcs[&key].bytes.clone();
    for case in ["digest", "incomplete", "version", "size", "missing"] {
        {
            let mut state = f.providers.lock().unwrap();
            state.b2.remove(&format!("{hash}.jpg"));
            let mut r: serde_json::Value = serde_json::from_slice(&record).unwrap();
            match case {
                "digest" => r["sha256"] = "b".repeat(64).into(),
                "incomplete" => r["gcs"] = serde_json::json!({"state":"not_issued"}),
                "version" => r["b2"]["object"]["version"] = "old".into(),
                "size" => r["size"] = (video.len() + 1).into(),
                "missing" => {
                    state.gcs.remove(&key);
                }
                _ => unreachable!(),
            }
            if let Some(stored) = state.gcs.get_mut(&key) {
                stored.bytes = serde_json::to_vec(&r).unwrap().into();
            }
            state.source_reads.clear();
        }
        f.request_thumbnail(&hash).await;
        assert_eq!(
            f.providers.lock().unwrap().source_reads,
            [(None, video.len())],
            "{case}"
        );
    }
}

#[tokio::test]
async fn malformed_video_needs_all_bytes_and_never_populates_cache() {
    let _guard = crate::tests::ADMISSION_TEST_MUTEX.lock().await;
    let f = Fixture::new().await;
    let hash = f.verified_video(vec![0; 3 * 1024 * 1024].into()).await;
    assert_eq!(
        f.response(&hash).await.status(),
        StatusCode::INTERNAL_SERVER_ERROR
    );
    let state = f.providers.lock().unwrap();
    assert_eq!(state.source_reads.len(), 2);
    assert!(!state.b2.contains_key(&format!("{hash}.jpg")));
}

/// Paired source lookup through JPEG production. Count every source GET,
/// including rejected ranges and retries, excluding cache and upload I/O.
#[tokio::test]
#[ignore = "paired FFmpeg benchmark, run with --ignored --nocapture"]
async fn benchmark_thumbnail_downloads() {
    use crate::thumbnail_source::{download, Input};
    let permit = Arc::new(
        Arc::new(tokio::sync::Semaphore::new(1))
            .acquire_owned()
            .await
            .unwrap(),
    );
    for layout in ["fast", "late", "ignored", "416"] {
        let f = Fixture::new().await;
        let video = changing_mp4(layout != "late");
        let full = crate::thumbnail::extract_thumbnail(&video).unwrap();
        let hash = f.verified_video(video.clone()).await;
        {
            let mut state = f.providers.lock().unwrap();
            state.ignore_range = layout == "ignored";
            state.fault = (layout == "416").then_some("unsupported");
            state.throttle = std::env::var_os("THUMBNAIL_BENCH_THROTTLE").is_some();
        }
        let mut times = [vec![], vec![]];
        let mut bytes = [0; 2];
        let mut requests = [0; 2];
        let mut failed = [0; 2];
        for pair in 0..20 {
            for i in [pair % 2, 1 - pair % 2] {
                let start = std::time::Instant::now();
                let (storage, proof) = f.storage.thumbnail_primary(&hash).await.unwrap().unwrap();
                let input = download(
                    &storage,
                    None,
                    &hash,
                    if i == 0 { None } else { proof.as_ref() },
                    &permit,
                )
                .await;
                let result = match input {
                    Ok(Input::Extracted(frame)) => Ok(frame),
                    Ok(Input::Full(bytes)) => {
                        crate::run_blocking_with_permit(permit.clone(), move || {
                            crate::thumbnail::extract_thumbnail(&bytes)
                        })
                        .await
                        .map(|r| r.0)
                    }
                    Err(e) => Err(e.into()),
                };
                times[i].push(start.elapsed());
                match result {
                    Ok(frame) => assert_eq!(frame.data, full.data),
                    Err(_) => failed[i] += 1,
                }
                for (_, len) in f.providers.lock().unwrap().source_reads.drain(..) {
                    requests[i] += 1;
                    bytes[i] += len;
                }
            }
        }
        for i in 0..2 {
            times[i].sort();
            println!(
                "{layout} {} GETs={} bytes={} p50={:?} p95={:?} failed={}/20",
                ["full", "range"][i],
                requests[i],
                bytes[i],
                times[i][9],
                times[i][18],
                failed[i]
            );
        }
        assert_eq!(failed, [0, 0]);
        assert_eq!(bytes[0], 20 * video.len());
        assert_eq!(
            bytes[1],
            if layout == "fast" {
                20 * 1048576
            } else {
                bytes[0]
            }
        );
    }
}

#[test]
fn reordered_h264_frames_match_at_one_second_or_need_more_input() {
    let file = tempfile::NamedTempFile::with_suffix(".mp4").unwrap();
    assert!(std::process::Command::new("ffmpeg")
        .args([
            "-y",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=640x360:rate=30:duration=7",
            "-f",
            "lavfi",
            "-i",
            "sine=duration=7",
            "-c:v",
            "libx264",
            "-preset",
            "veryfast",
            "-crf",
            "12",
            "-threads",
            "1",
            "-bf",
            "3",
            "-g",
            "90",
            "-c:a",
            "aac",
            "-movflags",
            "+faststart",
        ])
        .arg(file.path())
        .status()
        .unwrap()
        .success());
    let data = std::fs::read(file.path()).unwrap();
    let full = crate::thumbnail::extract_thumbnail(&data).unwrap();
    assert!(crate::thumbnail::extract_prefix(&data[..64 * 1024]).is_err());
    assert!(data.len() > 1048576);
    let prefix = crate::thumbnail::extract_prefix(&data[..1048576]).unwrap();
    assert_eq!(prefix.data, full.data);
}

// Run with MAX_UPLOAD_BYTES=1024 to exercise a limit lowered since upload.
// Keep the environment local to the test process, never mutate it in parallel.
#[tokio::test]
async fn unrecorded_original_with_outbox_keeps_thumbnail_limit_and_digest_check() {
    let Some((f, outbox, _url)) = coordinated().await else {
        return;
    };
    use sha2::Digest;
    let video = Bytes::from(crate::tests::synthetic_test_video());
    assert!(video.len() > 1024);
    let hash = hex::encode(sha2::Sha256::digest(&video));
    f.providers.lock().unwrap().gcs.insert(
        hash.clone(),
        Stored {
            bytes: video.clone(),
            mime: "video/mp4".into(),
            owner: None,
            generation: 1,
        },
    );
    assert!(outbox.source_objects(&hash).await.unwrap().is_empty());
    let storage = f.storage.with_mode(WriteMode::Gcs).unwrap();
    let permit = Arc::new(
        Arc::new(tokio::sync::Semaphore::new(1))
            .acquire_owned()
            .await
            .unwrap(),
    );
    for corrupt in [false, true] {
        if corrupt {
            f.providers
                .lock()
                .unwrap()
                .gcs
                .get_mut(&hash)
                .unwrap()
                .bytes = vec![0; video.len()].into();
        }
        let result =
            crate::thumbnail_source::download(&storage, Some(&outbox), &hash, None, &permit).await;
        if corrupt {
            assert!(result
                .err()
                .unwrap()
                .to_string()
                .contains("digest mismatch"));
        } else {
            assert!(
                matches!(result.unwrap(), crate::thumbnail_source::Input::Full(bytes) if bytes == video)
            );
        }
    }
}

#[tokio::test]
async fn transient_b2_503_on_cache_lookup_and_source_reads_recovers_thumbnail() {
    let _guard = crate::tests::ADMISSION_TEST_MUTEX.lock().await;
    let f = Fixture::new().await;
    let video = changing_mp4(true);
    let expected = crate::thumbnail::extract_thumbnail(&video).unwrap().data;
    let hash = f.verified_video(video).await;
    let thumb = format!("{hash}.jpg");
    {
        let mut state = f.providers.lock().unwrap();
        // Transient 503s on thumbnail HEAD, source HEAD, source prefix GET, and
        // verification GET after thumbnail PUT.
        state
            .b2_503_budget
            .insert(("HEAD".into(), thumb.clone()), 1);
        state.b2_503_budget.insert(("HEAD".into(), hash.clone()), 2);
        state.b2_503_budget.insert(("GET".into(), hash.clone()), 2);
        state.b2_503_budget.insert(("GET".into(), thumb.clone()), 1);
    }

    let jpeg = f.request_thumbnail(&hash).await;

    assert_eq!(jpeg, expected);
    let state = f.providers.lock().unwrap();
    assert!(state.b2.contains_key(&thumb));
    assert!(
        state
            .b2_503_budget
            .values()
            .all(|&remaining| remaining == 0),
        "all injected B2 503 faults (including verification GET) should be exercised: {:?}",
        state.b2_503_budget
    );
}

#[tokio::test]
async fn persistent_b2_503_on_source_lookup_returns_502_not_404() {
    let _guard = crate::tests::ADMISSION_TEST_MUTEX.lock().await;
    let f = Fixture::new().await;
    let hash = f.verified_video(changing_mp4(true)).await;
    f.providers
        .lock()
        .unwrap()
        .b2_503_budget
        .insert(("HEAD".into(), hash.clone()), 10);

    let response = f.response(&hash).await;

    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
}

#[tokio::test]
async fn persistent_b2_503_on_source_range_get_returns_502_not_404() {
    let _guard = crate::tests::ADMISSION_TEST_MUTEX.lock().await;
    let f = Fixture::new().await;
    let hash = f.verified_video(changing_mp4(true)).await;
    f.providers
        .lock()
        .unwrap()
        .b2_503_budget
        .insert(("GET".into(), hash.clone()), 10);

    let response = f.response(&hash).await;

    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
}

#[tokio::test]
async fn missing_video_with_only_404s_still_returns_404() {
    let _guard = crate::tests::ADMISSION_TEST_MUTEX.lock().await;
    let f = Fixture::new().await;
    let hash = "d".repeat(64);

    let response = f.response(&hash).await;

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn cached_b2_only_thumbnail_hit_uses_single_head() {
    let _guard = crate::tests::ADMISSION_TEST_MUTEX.lock().await;
    let f = Fixture::new().await;
    let hash = f.verified_video(changing_mp4(true)).await;
    let expected = f.request_thumbnail(&hash).await;
    let thumb = format!("{hash}.jpg");
    f.providers.lock().unwrap().b2_heads.clear();

    let served = f.request_thumbnail(&hash).await;

    assert_eq!(served, expected);
    let heads = f.providers.lock().unwrap().b2_heads.clone();
    assert_eq!(heads, vec![thumb]);
}
