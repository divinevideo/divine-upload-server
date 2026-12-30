use super::{ObjectRef, StorageProvider, StoredObject, TransientStorageError};
use anyhow::{anyhow, bail, Result};
use bytes::Bytes;
use hmac::{Hmac, Mac};
use reqwest::{Method, Response, StatusCode};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, time::Duration};
use time::OffsetDateTime;

/// Pause before retrying a read whose connection failed.
const READ_RETRY_DELAY: Duration = Duration::from_millis(250);
/// Backoff delays before retrying a read that B2 rejected with 503 or 429.
const BUSY_RETRY_DELAYS: [Duration; 2] = if cfg!(test) {
    [Duration::from_millis(10), Duration::from_millis(20)]
} else {
    [Duration::from_millis(250), Duration::from_millis(750)]
};
/// Maximum jitter added to busy-retry backoff to avoid synchronized retries.
const BUSY_RETRY_JITTER_MS: u64 = if cfg!(test) { 5 } else { 150 };
/// Upper bound for honoring a Retry-After header on a read retry. Longer
/// windows are returned to the caller instead of stalling request slots.
const MAX_BUSY_RETRY_AFTER: Duration = Duration::from_secs(2);
/// Time allowed for response headers, shared by every attempt of a request.
const RESPONSE_DEADLINE: Duration = Duration::from_secs(120);

#[derive(Clone, Copy, PartialEq, Eq)]
enum RetryPolicy {
    None,
    Read,
}

/// The endpoint is derived from the region. Redirects are disabled so credentials
/// are never forwarded to a provider-selected host. Secrets are not Debug.
#[derive(Clone)]
pub struct B2Store {
    bucket: String,
    region: String,
    access_key: String,
    secret_key: String,
    endpoint: String,
    client: reqwest::Client,
    read_client: reqwest::Client,
    tracker: std::sync::Arc<tokio::sync::Mutex<Option<tokio_postgres::Client>>>,
}
impl B2Store {
    pub fn new(
        bucket: String,
        region: String,
        access_key: String,
        secret_key: String,
    ) -> Result<Self> {
        if bucket.is_empty()
            || !bucket
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            bail!("Invalid B2 bucket");
        }
        if region.is_empty()
            || region.len() > 63
            || region.starts_with('-')
            || region.ends_with('-')
            || !region
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            bail!("Invalid B2 region");
        }
        if access_key.is_empty() || secret_key.is_empty() {
            bail!("B2 credentials required");
        }
        let endpoint = format!("https://s3.{region}.backblazeb2.com");
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(120))
            .build()?;
        let read_client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .build()?;
        Ok(Self {
            bucket,
            region,
            access_key,
            secret_key,
            endpoint,
            client,
            read_client,
            tracker: std::sync::Arc::new(tokio::sync::Mutex::new(None)),
        })
    }
    pub fn from_env() -> Result<Self> {
        let required = |name| std::env::var(name).map_err(|_| anyhow!("Missing {name}"));
        Self::new(
            required("B2_MEDIA_BUCKET")?,
            required("B2_REGION")?,
            required("B2_ACCESS_KEY_ID")?,
            required("B2_SECRET_ACCESS_KEY")?,
        )
    }
    pub async fn initialize_coordination(&self, database_url: &str) -> Result<()> {
        let client = crate::coordination::connect(database_url).await?;
        client
            .batch_execute(include_str!("multipart.sql"))
            .await
            .map_err(|_| anyhow!("B2 multipart coordination initialization failed"))?;
        *self.tracker.lock().await = Some(client);
        Ok(())
    }
    pub async fn attach_existing_coordination(&self, database_url: &str) -> Result<()> {
        let client = crate::coordination::connect(database_url).await?;
        let exists: bool = client
            .query_one(
                "SELECT to_regclass('b2_multipart_intents') IS NOT NULL",
                &[],
            )
            .await?
            .get(0);
        if exists {
            *self.tracker.lock().await = Some(client);
        }
        Ok(())
    }
    pub async fn ensure_coordination(&self, database_url: &str) -> Result<()> {
        let attached = self.tracker.lock().await.is_some();
        if !attached {
            self.initialize_coordination(database_url).await?;
        }
        Ok(())
    }
    async fn track(&self, key: &str, upload_id: &str, remove: bool) -> Result<()> {
        let guard = self.tracker.lock().await;
        if let Some(client) = guard.as_ref() {
            if remove {
                client.execute("DELETE FROM b2_multipart_intents WHERE bucket=$1 AND object_key=$2 AND upload_id=$3",&[&self.bucket,&key,&upload_id]).await.map_err(|_|anyhow!("B2 multipart state update failed"))?;
            } else {
                client.execute("INSERT INTO b2_multipart_intents(bucket,object_key,upload_id,lease_expires) VALUES($1,$2,$3,now()+interval '10 minutes') ON CONFLICT(bucket,object_key,upload_id) DO UPDATE SET lease_expires=EXCLUDED.lease_expires",&[&self.bucket,&key,&upload_id]).await.map_err(|_|anyhow!("B2 multipart state update failed"))?;
            }
        }
        Ok(())
    }
    pub async fn sweep_stale_multipart(&self, limit: u32) -> Result<u64> {
        let rows = {
            let guard = self.tracker.lock().await;
            let Some(client) = guard.as_ref() else {
                return Ok(0);
            };
            client.query("WITH candidates AS (SELECT bucket,object_key,upload_id FROM b2_multipart_intents WHERE bucket=$1 AND lease_expires<now() ORDER BY lease_expires LIMIT $2 FOR UPDATE SKIP LOCKED) UPDATE b2_multipart_intents i SET lease_expires=now()+interval '10 minutes' FROM candidates c WHERE i.bucket=c.bucket AND i.object_key=c.object_key AND i.upload_id=c.upload_id RETURNING i.object_key,i.upload_id",&[&self.bucket,&i64::from(limit.min(100))]).await.map_err(|_|anyhow!("B2 multipart cleanup discovery failed"))?
        };
        let mut removed = 0;
        for row in rows {
            let key: String = row.get(0);
            let id: String = row.get(1);
            let response = self
                .request_query(
                    Method::DELETE,
                    &key,
                    &format!("uploadId={}", encode(&id)),
                    Bytes::new(),
                    None,
                    None,
                )
                .await?;
            if response.status() != StatusCode::NOT_FOUND {
                require_success(&response)?;
            }
            self.track(&key, &id, true).await?;
            removed += 1;
        }
        Ok(removed)
    }
    pub fn bucket(&self) -> &str {
        &self.bucket
    }
    fn reference(&self, key: &str, version: String) -> ObjectRef {
        ObjectRef {
            provider: StorageProvider::B2,
            bucket: self.bucket.clone(),
            key: key.into(),
            version: Some(version),
        }
    }
    async fn request(
        &self,
        method: Method,
        key: &str,
        version: Option<&str>,
        body: Bytes,
        content_type: Option<&str>,
        owner: Option<&str>,
    ) -> Result<Response> {
        let query = version
            .map(|v| format!("versionId={}", encode(v)))
            .unwrap_or_default();
        self.request_query(method, key, &query, body, content_type, owner)
            .await
    }
    async fn request_query(
        &self,
        method: Method,
        key: &str,
        query: &str,
        body: Bytes,
        content_type: Option<&str>,
        owner: Option<&str>,
    ) -> Result<Response> {
        self.request_with_range(method, key, query, body, content_type, owner, None)
            .await
    }
    #[allow(clippy::too_many_arguments)]
    async fn request_with_range(
        &self,
        method: Method,
        key: &str,
        query: &str,
        body: Bytes,
        content_type: Option<&str>,
        owner: Option<&str>,
        range: Option<&str>,
    ) -> Result<Response> {
        // A GET reads bytes that already exist, so transient 503/429 responses
        // and one non-timeout connection failure are retried rather than
        // failing the request (and, while verifying a just-written object,
        // leaving its write record unfinished). A failed GET always ends in an
        // error, never in "not found", so retrying one cannot lead to a write.
        // Generic HEAD is not retried: its 404 can decide that a write happens,
        // and a failed lookup is sometimes the only thing stopping a second
        // write after an earlier one whose outcome is unknown. Read-only
        // callers opt in explicitly via `stat_for_read`. Writes are never
        // repeated. All attempts share one response deadline, so retries never
        // hold a request longer than a single attempt could.
        let policy = if method == Method::GET {
            RetryPolicy::Read
        } else {
            RetryPolicy::None
        };
        self.request_with_policy(method, key, query, body, content_type, owner, range, policy)
            .await
            .map(|(response, _)| response)
    }
    #[allow(clippy::too_many_arguments)]
    async fn request_with_policy(
        &self,
        method: Method,
        key: &str,
        query: &str,
        body: Bytes,
        content_type: Option<&str>,
        owner: Option<&str>,
        range: Option<&str>,
        policy: RetryPolicy,
    ) -> Result<(Response, bool)> {
        let max_retries = if policy == RetryPolicy::Read {
            BUSY_RETRY_DELAYS.len()
        } else {
            0
        };
        let deadline = tokio::time::Instant::now() + RESPONSE_DEADLINE;
        let mut transport_retries = 0usize;
        let mut busy_retries = 0usize;
        let mut total_retries = 0usize;
        loop {
            match self
                .send_signed(
                    method.clone(),
                    key,
                    query,
                    body.clone(),
                    content_type,
                    owner,
                    range,
                    deadline,
                )
                .await?
            {
                Ok(response) => {
                    if policy == RetryPolicy::Read
                        && is_retryable_busy_status(response.status())
                        && busy_retries < BUSY_RETRY_DELAYS.len()
                        && total_retries < max_retries
                    {
                        if let Some(delay) =
                            busy_retry_delay(&response, BUSY_RETRY_DELAYS[busy_retries])
                        {
                            if tokio::time::Instant::now() + delay < deadline {
                                tracing::warn!(
                                    method = %method,
                                    status = response.status().as_u16(),
                                    attempt = total_retries + 1,
                                    delay_ms = delay.as_millis() as u64,
                                    "Retrying B2 read after transient busy status"
                                );
                                drop(response);
                                busy_retries += 1;
                                total_retries += 1;
                                tokio::time::sleep(delay).await;
                                continue;
                            }
                        }
                    }
                    return Ok((response, total_retries > 0));
                }
                Err(error)
                    if policy == RetryPolicy::Read
                        && transport_retries < 1
                        && total_retries < max_retries
                        && !error.is_timeout()
                        && tokio::time::Instant::now() + READ_RETRY_DELAY < deadline =>
                {
                    tracing::warn!(
                        method = %method,
                        attempt = total_retries + 1,
                        delay_ms = READ_RETRY_DELAY.as_millis() as u64,
                        "Retrying B2 read after transport failure"
                    );
                    transport_retries += 1;
                    total_retries += 1;
                    tokio::time::sleep(READ_RETRY_DELAY).await;
                }
                Err(_) => break,
            }
        }
        Err(TransientStorageError(
            "B2 transport failure; write outcome may require reconciliation".into(),
        )
        .into())
    }
    /// Sign and send one request. The outer error covers invalid input and
    /// the shared response-header deadline; the inner one is a transport
    /// failure, including the clients' own connect and request timeouts.
    #[allow(clippy::too_many_arguments)]
    async fn send_signed(
        &self,
        method: Method,
        key: &str,
        query: &str,
        body: Bytes,
        content_type: Option<&str>,
        owner: Option<&str>,
        range: Option<&str>,
        deadline: tokio::time::Instant,
    ) -> Result<std::result::Result<Response, reqwest::Error>> {
        if key.is_empty() || key.split('/').any(|s| s == "." || s == "..") {
            bail!("Invalid B2 object key");
        }
        let path = format!(
            "/{}/{}",
            encode(&self.bucket),
            key.split('/').map(encode).collect::<Vec<_>>().join("/")
        );
        let url = format!(
            "{}{path}{}",
            self.endpoint,
            if query.is_empty() {
                String::new()
            } else {
                format!("?{query}")
            }
        );
        let now = OffsetDateTime::now_utc();
        let date = format!(
            "{:04}{:02}{:02}",
            now.year(),
            u8::from(now.month()),
            now.day()
        );
        let timestamp = format!(
            "{date}T{:02}{:02}{:02}Z",
            now.hour(),
            now.minute(),
            now.second()
        );
        let host = url::Url::parse(&self.endpoint)?.authority().to_string();
        let payload_hash = hex::encode(Sha256::digest(&body));
        let mut headers = BTreeMap::new();
        headers.insert("host", host);
        headers.insert("x-amz-content-sha256", payload_hash.clone());
        headers.insert("x-amz-date", timestamp.clone());
        if let Some(mime) = content_type {
            headers.insert("content-type", mime.into());
        }
        if let Some(owner) = owner {
            headers.insert("x-amz-meta-owner", owner.into());
        }
        if let Some(range) = range {
            headers.insert("range", range.into());
        }
        let (canonical, signed_headers) =
            canonical_request(method.as_str(), &path, query, &headers, &payload_hash);
        let scope = format!("{date}/{}/s3/aws4_request", self.region);
        let signature = s3_signature(
            &self.secret_key,
            &self.region,
            &date,
            &timestamp,
            &canonical,
        );
        let authorization=format!("AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",self.access_key);
        let client = if method == Method::GET {
            &self.read_client
        } else {
            &self.client
        };
        let mut req = client
            .request(method, url)
            .header("authorization", authorization);
        for (name, value) in headers {
            req = req.header(name, value);
        }
        // GET bodies use a per-chunk stall deadline, not a whole-object deadline.
        // Headers and control requests still have a bounded response wait.
        tokio::time::timeout_at(deadline, req.body(body).send())
            .await
            .map_err(|_| TransientStorageError("B2 response headers timed out".into()).into())
    }
    pub async fn stat(&self, key: &str) -> Result<Option<StoredObject>> {
        self.stat_at(key, None, RetryPolicy::None)
            .await
            .map(|(object, _)| object)
    }
    /// Read-only HEAD lookup that retries transient B2 503/429 and one
    /// non-timeout transport failure. Returns `(object, retried)` so callers
    /// that can subsequently write know whether a 404 came from a retry.
    pub(super) async fn stat_for_read(&self, key: &str) -> Result<(Option<StoredObject>, bool)> {
        self.stat_at(key, None, RetryPolicy::Read).await
    }
    pub(super) async fn stat_reference(
        &self,
        reference: &ObjectRef,
    ) -> Result<Option<StoredObject>> {
        self.validate_ref(reference)?;
        if reference.version.as_deref() == Some("null") {
            bail!("Invalid B2 immutable version");
        }
        self.stat_at(
            &reference.key,
            reference.version.as_deref(),
            RetryPolicy::None,
        )
        .await
        .map(|(object, _)| object)
    }
    async fn stat_at(
        &self,
        key: &str,
        expected_version: Option<&str>,
        policy: RetryPolicy,
    ) -> Result<(Option<StoredObject>, bool)> {
        let query = expected_version
            .map(|v| format!("versionId={}", encode(v)))
            .unwrap_or_default();
        let (response, retried) = self
            .request_with_policy(
                Method::HEAD,
                key,
                &query,
                Bytes::new(),
                None,
                None,
                None,
                policy,
            )
            .await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok((None, retried));
        }
        require_success(&response)?;
        if response.status() != StatusCode::OK
            || response.headers().contains_key("content-range")
            || response
                .headers()
                .get_all("x-amz-version-id")
                .iter()
                .count()
                != 1
        {
            bail!("Invalid B2 metadata status");
        }
        let header = |name: &str| {
            response
                .headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        };
        let version = header("x-amz-version-id")
            .filter(|v| !v.is_empty() && v != "null")
            .ok_or_else(|| anyhow!("B2 response omitted immutable version"))?;
        if expected_version.is_some_and(|expected| expected != version) {
            bail!("B2 metadata version mismatch");
        }
        let size = header("content-length")
            .ok_or_else(|| anyhow!("B2 response omitted content length"))?
            .parse()
            .map_err(|_| anyhow!("B2 response has invalid content length"))?;
        Ok((
            Some(StoredObject {
                reference: self.reference(key, version),
                size,
                content_type: header("content-type")
                    .unwrap_or_else(|| "application/octet-stream".into()),
                owner: header("x-amz-meta-owner"),
            }),
            retried,
        ))
    }
    pub async fn read(&self, reference: &ObjectRef) -> Result<Bytes> {
        self.validate_ref(reference)?;
        let response = self
            .request(
                Method::GET,
                &reference.key,
                reference.version.as_deref(),
                Bytes::new(),
                None,
                None,
            )
            .await?;
        require_success(&response)?;
        if response
            .headers()
            .get("x-amz-version-id")
            .and_then(|v| v.to_str().ok())
            != reference.version.as_deref()
        {
            bail!("B2 response version mismatch");
        }
        use futures::TryStreamExt;
        body_stream(response, Duration::from_secs(30))
            .try_fold(Vec::new(), |mut bytes, chunk| async move {
                bytes.extend_from_slice(&chunk);
                Ok(bytes)
            })
            .await
            .map(Bytes::from)
    }
    pub async fn put(
        &self,
        key: &str,
        bytes: Bytes,
        content_type: &str,
        owner: Option<&str>,
    ) -> Result<(ObjectRef, bool)> {
        self.put_inner(key, bytes, content_type, owner, None).await
    }
    async fn put_inner(
        &self,
        key: &str,
        bytes: Bytes,
        content_type: &str,
        owner: Option<&str>,
        admission: Option<&super::primary::Admission>,
    ) -> Result<(ObjectRef, bool)> {
        if let Some(o) = self.stat(key).await? {
            if let Some(a) = admission {
                a.acknowledged(&o.reference).await?;
            }
            self.verify(&o.reference, &bytes).await?;
            if let Some(a) = admission {
                a.verified(&o.reference).await?;
            }
            return Ok((o.reference, false));
        }
        if let Some(a) = admission {
            a.issued(StorageProvider::B2).await?;
        }
        let result = self
            .request(
                Method::PUT,
                key,
                None,
                bytes.clone(),
                Some(content_type),
                owner,
            )
            .await;
        let reference = match result {
            Ok(response) if response.status().is_success() => {
                let version = response
                    .headers()
                    .get("x-amz-version-id")
                    .and_then(|v| v.to_str().ok())
                    .filter(|v| !v.is_empty() && *v != "null")
                    .ok_or_else(|| anyhow!("B2 write outcome unresolved: version missing"))?;
                self.reference(key, version.into())
            }
            Ok(response) => {
                require_success(&response)?;
                unreachable!()
            }
            Err(_) if admission.is_some() => {
                bail!("B2 write outcome unresolved; retain pending admission")
            }
            Err(_) => {
                let existing = self
                    .stat(key)
                    .await?
                    .ok_or_else(|| anyhow!("B2 write outcome unresolved"))?;
                self.verify(&existing.reference, &bytes).await?;
                return Ok((existing.reference, false));
            }
        };
        if let Some(a) = admission {
            a.acknowledged(&reference).await?;
        }
        self.verify(&reference, &bytes).await?;
        if let Some(a) = admission {
            a.verified(&reference).await?;
        }
        Ok((reference, true))
    }
    pub(super) async fn verify(&self, reference: &ObjectRef, bytes: &Bytes) -> Result<()> {
        use futures::StreamExt;
        self.validate_ref(reference)?;
        let response = self
            .request(
                Method::GET,
                &reference.key,
                reference.version.as_deref(),
                Bytes::new(),
                None,
                None,
            )
            .await?;
        require_success(&response)?;
        if response
            .headers()
            .get("x-amz-version-id")
            .and_then(|v| v.to_str().ok())
            != reference.version.as_deref()
        {
            bail!("B2 response version mismatch");
        }
        if response.content_length() != Some(bytes.len() as u64) {
            bail!("B2 stored media length mismatch");
        }
        let mut stream = body_stream(response, Duration::from_secs(30));
        let mut total = 0usize;
        let mut hash = Sha256::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| anyhow!("B2 verification body failed"))?;
            total = total
                .checked_add(chunk.len())
                .ok_or_else(|| anyhow!("B2 length overflow"))?;
            if total > bytes.len() {
                bail!("B2 stored media length mismatch");
            }
            hash.update(&chunk);
        }
        if total != bytes.len() || hash.finalize() != Sha256::digest(bytes) {
            bail!("B2 stored media integrity verification failed");
        }
        Ok(())
    }
    fn validate_ref(&self, reference: &ObjectRef) -> Result<()> {
        if reference.provider != StorageProvider::B2
            || reference.bucket != self.bucket
            || reference.version.as_deref().is_none_or(str::is_empty)
            || reference.version.as_deref() == Some("null")
        {
            bail!("Invalid B2 object reference");
        }
        Ok(())
    }
    pub async fn delete(&self, reference: &ObjectRef) -> Result<()> {
        self.validate_ref(reference)?;
        let response = self
            .request(
                Method::DELETE,
                &reference.key,
                reference.version.as_deref(),
                Bytes::new(),
                None,
                None,
            )
            .await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(());
        }
        require_success(&response)
    }
    /// Append exactly the requested interval of one immutable version. A server
    /// ignoring Range has already sent the full input, even on a resume.
    pub(super) async fn append_range(
        &self,
        object: &StoredObject,
        bytes: &mut Vec<u8>,
        end: usize,
    ) -> Result<()> {
        use futures::StreamExt;
        let reference = &object.reference;
        self.validate_ref(reference)?;
        let start = bytes.len();
        let size = usize::try_from(object.size)?;
        if start >= end || end > size || size > crate::thumbnail::MAX_SYNC_VIDEO_BYTES {
            bail!("Invalid thumbnail source bounds");
        }
        let range = format!("bytes={start}-{}", end - 1);
        let version = reference
            .version
            .as_deref()
            .ok_or_else(|| anyhow!("Missing B2 version"))?;
        let response = self
            .request_with_range(
                Method::GET,
                &reference.key,
                &format!("versionId={}", encode(version)),
                Bytes::new(),
                None,
                None,
                Some(&range),
            )
            .await?;
        let retry_full = response.status() == StatusCode::RANGE_NOT_SATISFIABLE;
        let response = if retry_full {
            // No media body was accepted. Retry without Range, still pinned.
            drop(response);
            self.request(
                Method::GET,
                &reference.key,
                Some(version),
                Bytes::new(),
                None,
                None,
            )
            .await?
        } else {
            response
        };
        require_success(&response)?;
        let headers = response.headers();
        let unique = |name: &str| {
            let mut values = headers.get_all(name).iter();
            let first = values.next()?.to_str().ok()?;
            values.next().is_none().then_some(first)
        };
        if unique("x-amz-version-id") != Some(version)
            || (headers.contains_key("content-encoding")
                && unique("content-encoding") != Some("identity"))
        {
            bail!("Invalid B2 thumbnail source version or encoding");
        }
        let target = match response.status() {
            StatusCode::OK if !headers.contains_key("content-range") => {
                bytes.clear();
                size
            }
            StatusCode::PARTIAL_CONTENT if !retry_full => {
                let expected = format!("bytes {start}-{}/{size}", end - 1);
                if unique("content-range") != Some(expected.as_str()) {
                    bail!("B2 thumbnail source range mismatch");
                }
                end
            }
            _ => bail!("Invalid B2 thumbnail response status {}", response.status()),
        };
        if unique("content-length").and_then(|v| v.parse::<usize>().ok())
            != Some(target - bytes.len())
        {
            bail!("Invalid B2 thumbnail response length");
        }
        let mut stream = body_stream(response, Duration::from_secs(30));
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            if chunk.len() > target - bytes.len() {
                bail!("B2 thumbnail source exceeded requested size");
            }
            bytes.extend_from_slice(&chunk);
        }
        if bytes.len() != target {
            bail!("Truncated B2 thumbnail source");
        }
        Ok(())
    }

    pub async fn stream(
        &self,
        reference: &ObjectRef,
    ) -> Result<futures::stream::BoxStream<'static, Result<Bytes>>> {
        self.validate_ref(reference)?;
        let response = self
            .request(
                Method::GET,
                &reference.key,
                reference.version.as_deref(),
                Bytes::new(),
                None,
                None,
            )
            .await?;
        require_success(&response)?;
        if response
            .headers()
            .get("x-amz-version-id")
            .and_then(|v| v.to_str().ok())
            != reference.version.as_deref()
        {
            bail!("B2 response version mismatch");
        }
        Ok(body_stream(response, Duration::from_secs(30)))
    }
    pub async fn put_file(
        &self,
        key: &str,
        path: &std::path::Path,
        content_type: &str,
        owner: Option<&str>,
    ) -> Result<(ObjectRef, bool)> {
        self.put_file_inner(key, path, content_type, owner, None)
            .await
    }
    pub(super) async fn put_file_admitted(
        &self,
        key: &str,
        path: &std::path::Path,
        content_type: &str,
        owner: Option<&str>,
        admission: &super::primary::Admission,
    ) -> Result<(ObjectRef, bool)> {
        self.put_file_inner(key, path, content_type, owner, Some(admission))
            .await
    }
    async fn put_file_inner(
        &self,
        key: &str,
        path: &std::path::Path,
        content_type: &str,
        owner: Option<&str>,
        admission: Option<&super::primary::Admission>,
    ) -> Result<(ObjectRef, bool)> {
        use tokio::io::AsyncReadExt;
        let size = tokio::fs::metadata(path).await?.len();
        if let Some(existing) = self.stat(key).await? {
            if let Some(a) = admission {
                a.acknowledged(&existing.reference).await?;
            }
            super::verify_stream(self.stream(&existing.reference).await?, path).await?;
            if let Some(a) = admission {
                a.verified(&existing.reference).await?;
            }
            return Ok((existing.reference, false));
        }
        const PART: usize = 8 * 1024 * 1024;
        if size <= PART as u64 {
            return self
                .put_inner(
                    key,
                    Bytes::from(tokio::fs::read(path).await?),
                    content_type,
                    owner,
                    admission,
                )
                .await;
        }
        if size > 10000 * PART as u64 {
            bail!("B2 upload exceeds 10000-part limit");
        }
        if let Some(a) = admission {
            a.issued(StorageProvider::B2).await?;
        }
        let response = self
            .request_query(
                Method::POST,
                key,
                "uploads=",
                Bytes::new(),
                Some(content_type),
                owner,
            )
            .await?;
        require_success(&response)?;
        let xml = control_body(response).await?;
        let upload_id = xml_field(&xml, "UploadId")?;
        if let Some(a) = admission {
            a.multipart(&upload_id).await?;
        }
        let upload_query = format!("uploadId={}", encode(&upload_id));
        if admission.is_none() {
            if let Err(error) = self.track(key, &upload_id, false).await {
                let _ = self
                    .request_query(Method::DELETE, key, &upload_query, Bytes::new(), None, None)
                    .await;
                return Err(error);
            }
        }
        let result = async {
            let mut file = tokio::fs::File::open(path).await?;
            let mut parts = String::from("<CompleteMultipartUpload>");
            let mut total = 0u64;
            let mut number = 1;
            loop {
                let mut part = vec![0u8; PART];
                let mut length = 0;
                while length < PART {
                    let read = file.read(&mut part[length..]).await?;
                    if read == 0 {
                        break;
                    }
                    length += read;
                }
                if length == 0 {
                    break;
                }
                part.truncate(length);
                total += length as u64;
                if admission.is_none() {
                    self.track(key, &upload_id, false).await?;
                }
                let query = format!("partNumber={number}&{upload_query}");
                let response = self
                    .request_query(Method::PUT, key, &query, Bytes::from(part), None, None)
                    .await?;
                require_success(&response)?;
                let etag = response
                    .headers()
                    .get("etag")
                    .and_then(|v| v.to_str().ok())
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| anyhow!("B2 part omitted ETag"))?;
                parts.push_str(&format!(
                    "<Part><PartNumber>{number}</PartNumber><ETag>{}</ETag></Part>",
                    escape_xml(etag)
                ));
                number += 1;
            }
            if total != size {
                bail!("Upload source changed while reading");
            }
            parts.push_str("</CompleteMultipartUpload>");
            let response = self
                .request_query(
                    Method::POST,
                    key,
                    &upload_query,
                    Bytes::from(parts),
                    Some("application/xml"),
                    None,
                )
                .await?;
            require_success(&response)?;
            let version = response
                .headers()
                .get("x-amz-version-id")
                .and_then(|v| v.to_str().ok())
                .filter(|v| !v.is_empty() && *v != "null")
                .map(str::to_owned);
            let acknowledged = version
                .as_ref()
                .map(|version| self.reference(key, version.clone()));
            if let (Some(a), Some(reference)) = (admission, acknowledged.as_ref()) {
                a.acknowledged(reference).await?;
            }
            let body = control_body(response).await?;
            // Some S3-compatible services return an XML Error in a 200 response.
            let document = roxmltree::Document::parse(&body)
                .map_err(|_| anyhow!("Malformed B2 completion response"))?;
            if document.root_element().tag_name().name() != "CompleteMultipartUploadResult" {
                bail!("B2 multipart completion failed");
            }
            let reference = self.reference(
                key,
                version.ok_or_else(|| anyhow!("B2 completion omitted immutable version"))?,
            );
            super::verify_stream(self.stream(&reference).await?, path).await?;
            if let Some(a) = admission {
                a.verified(&reference).await?;
            }
            Ok((reference, true))
        }
        .await;
        if result.is_err() {
            // Aborting an already-completed upload cannot remove the resulting
            // object version. A later intent reconciliation verifies that object.
            if let Ok(response) = self
                .request_query(Method::DELETE, key, &upload_query, Bytes::new(), None, None)
                .await
            {
                if admission.is_none()
                    && (response.status().is_success()
                        || response.status() == StatusCode::NOT_FOUND)
                {
                    let _ = self.track(key, &upload_id, true).await;
                }
            }
        } else if admission.is_none() {
            self.track(key, &upload_id, true).await?;
        }
        result
    }
    #[cfg(test)]
    pub(crate) fn with_endpoint(mut self, endpoint: String) -> Self {
        self.endpoint = endpoint;
        self
    }
}
fn is_retryable_busy_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::SERVICE_UNAVAILABLE | StatusCode::TOO_MANY_REQUESTS
    )
}

fn busy_retry_delay(response: &Response, base_delay: Duration) -> Option<Duration> {
    let jitter = Duration::from_millis(rand::random::<u64>() % BUSY_RETRY_JITTER_MS);
    let backoff = base_delay + jitter;
    let mut max_retry_after: Option<Duration> = None;
    for header in response.headers().get_all("retry-after") {
        let secs = header
            .to_str()
            .ok()
            .and_then(|value| value.trim().parse::<u64>().ok())?;
        let retry_after = Duration::from_secs(secs);
        if retry_after > MAX_BUSY_RETRY_AFTER {
            return None;
        }
        max_retry_after = Some(max_retry_after.map_or(retry_after, |prev| prev.max(retry_after)));
    }
    let delay = match max_retry_after {
        Some(retry_after) => backoff.max(retry_after),
        None => backoff,
    };
    Some(delay.min(MAX_BUSY_RETRY_AFTER))
}

fn require_success(response: &Response) -> Result<()> {
    let status = response.status();
    if !status.is_success() {
        let message = format!("B2 request failed with HTTP {}", status.as_u16());
        if status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
            return Err(TransientStorageError(message).into());
        }
        bail!("{message}");
    }
    Ok(())
}

fn body_stream(
    response: Response,
    stall: Duration,
) -> futures::stream::BoxStream<'static, Result<Bytes>> {
    use futures::StreamExt;
    futures::stream::try_unfold(response.bytes_stream(), move |mut stream| async move {
        match tokio::time::timeout(stall, stream.next()).await {
            Ok(Some(chunk)) => Ok(Some((
                chunk.map_err(|_| TransientStorageError("B2 body read failed".into()))?,
                stream,
            ))),
            Ok(None) => Ok(None),
            Err(_) => Err(TransientStorageError("B2 body stalled".into()).into()),
        }
    })
    .boxed()
}
fn canonical_request(
    method: &str,
    path: &str,
    query: &str,
    headers: &BTreeMap<&str, String>,
    payload_hash: &str,
) -> (String, String) {
    let canonical_headers = headers
        .iter()
        .map(|(k, v)| {
            format!(
                "{k}:{}\n",
                v.split_whitespace().collect::<Vec<_>>().join(" ")
            )
        })
        .collect::<String>();
    let signed_headers = headers.keys().copied().collect::<Vec<_>>().join(";");
    (
        format!("{method}\n{path}\n{query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"),
        signed_headers,
    )
}
fn s3_signature(
    secret_key: &str,
    region: &str,
    date: &str,
    timestamp: &str,
    canonical: &str,
) -> String {
    let scope = format!("{date}/{region}/s3/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{}",
        hex::encode(Sha256::digest(canonical.as_bytes()))
    );
    let k_date = hmac(format!("AWS4{secret_key}").as_bytes(), date.as_bytes());
    let k_region = hmac(&k_date, region.as_bytes());
    let k_service = hmac(&k_region, b"s3");
    let k_signing = hmac(&k_service, b"aws4_request");
    hex::encode(hmac(&k_signing, string_to_sign.as_bytes()))
}
fn hmac(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts any key size");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}
fn encode(value: &str) -> String {
    let mut out = String::new();
    for b in value.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

async fn control_body(response: Response) -> Result<String> {
    use futures::StreamExt;
    let mut stream = response.bytes_stream();
    let mut body = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| anyhow!("B2 control body read failed"))?;
        if body.len() + chunk.len() > 1024 * 1024 {
            bail!("B2 control response too large");
        }
        body.extend_from_slice(&chunk);
    }
    String::from_utf8(body).map_err(|_| anyhow!("Invalid B2 control response"))
}
fn xml_field(xml: &str, name: &str) -> Result<String> {
    let document =
        roxmltree::Document::parse(xml).map_err(|_| anyhow!("Malformed B2 control response"))?;
    let mut found = document
        .descendants()
        .filter(|n| n.is_element() && n.tag_name().name() == name);
    let value = found
        .next()
        .and_then(|n| n.text())
        .filter(|v| !v.is_empty())
        .ok_or_else(|| anyhow!("B2 control response missing field"))?;
    if found.next().is_some() {
        bail!("Ambiguous B2 control response");
    }
    Ok(value.into())
}
fn escape_xml(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('\"', "&quot;")
        .replace('\'', "&apos;")
}

#[cfg(test)]
mod signing_tests {
    use super::*;
    #[tokio::test]
    async fn read_stall_deadline_resets_on_progress() {
        use axum::{body::Body, routing::get, Router};
        use futures::TryStreamExt;
        let app = Router::new().route(
            "/",
            get(|| async {
                Body::from_stream(futures::stream::unfold(0, |index| async move {
                    if index == 6 {
                        return None;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    Some((
                        Ok::<_, std::convert::Infallible>(Bytes::from_static(b"x")),
                        index + 1,
                    ))
                }))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let response = reqwest::Client::new().get(endpoint).send().await.unwrap();
        let bytes: Vec<Bytes> = body_stream(response, Duration::from_millis(500))
            .try_collect()
            .await
            .unwrap();
        assert_eq!(bytes.iter().map(Bytes::len).sum::<usize>(), 6);
        server.abort();
    }

    #[tokio::test]
    async fn read_stall_deadline_rejects_a_stopped_body() {
        use axum::{body::Body, routing::get, Router};
        use futures::TryStreamExt;
        let app = Router::new().route(
            "/",
            get(|| async {
                Body::from_stream(futures::stream::once(async {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    Ok::<_, std::convert::Infallible>(Bytes::from_static(b"late"))
                }))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let response = reqwest::Client::new().get(endpoint).send().await.unwrap();
        let error = body_stream(response, Duration::from_millis(500))
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "B2 body stalled");
        server.abort();
    }
    /// Raw HTTP stub that closes a connection without answering whenever
    /// `drop(method, nth_request_for_that_method)` is true and otherwise
    /// answers 404. It counts requests per method, so a test can tell a
    /// retried request from one sent exactly once.
    async fn dropping_b2_stub(
        drop: fn(&str, usize) -> bool,
    ) -> (
        String,
        std::sync::Arc<std::sync::Mutex<std::collections::HashMap<String, usize>>>,
        tokio::task::JoinHandle<()>,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let seen = std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashMap::<
            String,
            usize,
        >::new()));
        let counts = seen.clone();
        let server = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let counts = counts.clone();
                tokio::spawn(async move {
                    let mut buffer = vec![0u8; 8192];
                    let read = socket.read(&mut buffer).await.unwrap_or(0);
                    let request = String::from_utf8_lossy(&buffer[..read]);
                    let method = request.split(' ').next().unwrap_or_default().to_string();
                    let seen = {
                        let mut counts = counts.lock().unwrap();
                        let count = counts.entry(method.clone()).or_default();
                        *count += 1;
                        *count
                    };
                    if drop(&method, seen) {
                        // Close without answering: the client sees a transport failure.
                        return;
                    }
                    let _ = socket
                        .write_all(
                            b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                        )
                        .await;
                });
            }
        });
        (endpoint, seen, server)
    }

    fn stub_store(endpoint: String) -> B2Store {
        B2Store::new(
            "test-bucket".into(),
            "us-west-004".into(),
            "key".into(),
            "secret".into(),
        )
        .unwrap()
        .with_endpoint(endpoint)
    }

    #[tokio::test]
    async fn pre_write_lookup_is_not_retried_after_an_uncertain_write() {
        // Every PUT loses its response, so its outcome is unknown. The third
        // HEAD, the second write's existence check, loses its connection.
        let (endpoint, seen, server) =
            dropping_b2_stub(|method, nth| method == "PUT" || (method == "HEAD" && nth == 3)).await;
        let store = stub_store(endpoint);
        let jpeg = || Bytes::from_static(b"jpeg");

        // First write: HEAD 404, PUT lost, reconciliation HEAD 404.
        assert!(store
            .put("thumb.jpg", jpeg(), "image/jpeg", None)
            .await
            .is_err());
        // Second write: its existence check fails, so it must not write.
        let error = store
            .put("thumb.jpg", jpeg(), "image/jpeg", None)
            .await
            .unwrap_err();

        assert!(
            error.to_string().contains("B2 transport failure"),
            "unexpected error: {error}"
        );
        let seen = seen.lock().unwrap();
        assert_eq!(seen.get("PUT").copied(), Some(1), "second PUT was issued");
        assert_eq!(seen.get("HEAD").copied(), Some(3));
        server.abort();
    }

    #[tokio::test]
    async fn verification_read_retries_one_transport_failure() {
        let (endpoint, seen, server) =
            dropping_b2_stub(|method, nth| method == "GET" && nth == 1).await;
        let store = stub_store(endpoint);
        let reference = store.reference("thumb.jpg", "v1".into());

        // The stub answers 404 once it stops dropping; the point is the retry.
        let error = store
            .verify(&reference, &Bytes::from_static(b"jpeg"))
            .await
            .unwrap_err();

        assert!(
            !error.to_string().contains("B2 transport failure"),
            "retried GET should reach the stub's answer: {error}"
        );
        assert_eq!(seen.lock().unwrap().get("GET").copied(), Some(2));
        server.abort();
    }

    #[tokio::test]
    async fn read_gives_up_after_one_retry() {
        let (endpoint, seen, server) = dropping_b2_stub(|method, _| method == "GET").await;
        let store = stub_store(endpoint);
        let reference = store.reference("thumb.jpg", "v1".into());

        let error = store.read(&reference).await.unwrap_err();

        assert!(
            error.to_string().contains("B2 transport failure"),
            "unexpected error: {error}"
        );
        assert_eq!(seen.lock().unwrap().get("GET").copied(), Some(2));
        server.abort();
    }

    #[tokio::test]
    async fn lookup_is_never_retried() {
        // A HEAD 404 can decide that a write happens, so a lookup whose
        // connection fails must fail rather than be retried into a 404.
        let (endpoint, seen, server) =
            dropping_b2_stub(|method, nth| method == "HEAD" && nth == 1).await;
        let store = stub_store(endpoint);

        let error = store.stat("thumb.jpg").await.unwrap_err();

        assert!(
            error.to_string().contains("B2 transport failure"),
            "unexpected error: {error}"
        );
        assert_eq!(seen.lock().unwrap().get("HEAD").copied(), Some(1));
        server.abort();
    }

    #[tokio::test]
    async fn read_does_not_retry_a_timeout() {
        use tokio::io::AsyncReadExt;
        // A server that accepts and reads the request but never answers.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let connections = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = connections.clone();
        let server = tokio::spawn(async move {
            let mut held = Vec::new();
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let mut buffer = vec![0u8; 8192];
                let _ = socket.read(&mut buffer).await;
                held.push(socket);
            }
        });
        let mut store = stub_store(endpoint);
        // GET uses the read client; give it a short timeout so the test is fast.
        store.read_client = reqwest::Client::builder()
            .timeout(Duration::from_millis(300))
            .build()
            .unwrap();
        let reference = store.reference("thumb.jpg", "v1".into());

        let started = std::time::Instant::now();
        let error = store.read(&reference).await.unwrap_err();

        assert!(
            error.to_string().contains("B2 transport failure"),
            "unexpected error: {error}"
        );
        assert_eq!(connections.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(started.elapsed() < Duration::from_secs(2));
        server.abort();
    }

    #[tokio::test]
    async fn write_request_is_never_retried_after_a_transport_failure() {
        let (endpoint, seen, server) = dropping_b2_stub(|method, _| method == "PUT").await;
        let store = stub_store(endpoint);

        let error = store
            .put("thumb.jpg", Bytes::from_static(b"jpeg"), "image/jpeg", None)
            .await
            .unwrap_err();

        assert!(
            error.to_string().contains("B2 write outcome unresolved")
                || error.to_string().contains("B2 transport failure"),
            "unexpected error: {error}"
        );
        // One PUT only: a repeated write could commit a second version whose
        // outcome nobody recorded.
        assert_eq!(seen.lock().unwrap().get("PUT").copied(), Some(1));
        server.abort();
    }

    async fn status_b2_stub<F>(
        handler: F,
    ) -> (
        String,
        std::sync::Arc<std::sync::Mutex<std::collections::HashMap<String, usize>>>,
        tokio::task::JoinHandle<()>,
    )
    where
        F: Fn(&str, usize) -> axum::response::Response + Send + Sync + 'static,
    {
        use axum::Router;
        let seen = std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashMap::<
            String,
            usize,
        >::new()));
        let counts = seen.clone();
        let handler = std::sync::Arc::new(handler);
        let app = Router::new().fallback(move |method: axum::http::Method| {
            let counts = counts.clone();
            let handler = handler.clone();
            async move {
                let method = method.as_str().to_string();
                let nth = {
                    let mut counts = counts.lock().unwrap();
                    let count = counts.entry(method.clone()).or_default();
                    *count += 1;
                    *count
                };
                handler(&method, nth)
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (endpoint, seen, server)
    }

    #[tokio::test]
    async fn read_retries_transient_503_and_429_and_recovers() {
        use axum::{http::StatusCode as AxumStatus, response::IntoResponse};
        let (endpoint, seen, server) = status_b2_stub(|_, nth| match nth {
            1 => AxumStatus::SERVICE_UNAVAILABLE.into_response(),
            2 => AxumStatus::TOO_MANY_REQUESTS.into_response(),
            _ => (
                AxumStatus::OK,
                [("x-amz-version-id", "v1"), ("content-type", "image/jpeg")],
                Bytes::from_static(b"jpeg"),
            )
                .into_response(),
        })
        .await;
        let store = stub_store(endpoint);
        let reference = store.reference("thumb.jpg", "v1".into());

        let bytes = store.read(&reference).await.unwrap();

        assert_eq!(bytes, Bytes::from_static(b"jpeg"));
        assert_eq!(seen.lock().unwrap().get("GET").copied(), Some(3));
        server.abort();
    }

    #[tokio::test]
    async fn read_gives_up_after_busy_retries_and_marks_transient() {
        use axum::{http::StatusCode as AxumStatus, response::IntoResponse};
        let (endpoint, seen, server) =
            status_b2_stub(|_, _| AxumStatus::SERVICE_UNAVAILABLE.into_response()).await;
        let store = stub_store(endpoint);
        let reference = store.reference("thumb.jpg", "v1".into());

        let error = store.read(&reference).await.unwrap_err();

        assert_eq!(error.to_string(), "B2 request failed with HTTP 503");
        assert!(super::super::is_transient_storage_error(&error));
        assert_eq!(seen.lock().unwrap().get("GET").copied(), Some(3));
        server.abort();
    }

    #[tokio::test]
    async fn read_does_not_retry_503_when_retry_after_exceeds_cap() {
        use axum::{http::StatusCode as AxumStatus, response::IntoResponse};
        let (endpoint, seen, server) = status_b2_stub(|_, _| {
            (AxumStatus::SERVICE_UNAVAILABLE, [("retry-after", "30")]).into_response()
        })
        .await;
        let store = stub_store(endpoint);
        let reference = store.reference("thumb.jpg", "v1".into());

        let error = store.read(&reference).await.unwrap_err();

        assert_eq!(error.to_string(), "B2 request failed with HTTP 503");
        assert!(super::super::is_transient_storage_error(&error));
        assert_eq!(seen.lock().unwrap().get("GET").copied(), Some(1));
        server.abort();
    }

    #[tokio::test]
    async fn read_rejects_unparseable_overflowing_and_conflicting_retry_after_headers() {
        use axum::{
            http::{HeaderMap, HeaderValue, StatusCode as AxumStatus},
            response::IntoResponse,
        };
        let cases: Vec<(&str, Vec<&str>)> = vec![
            ("overflow", vec!["99999999999999999999999"]),
            ("http-date", vec!["Wed, 30 Dec 2026 06:10:00 GMT"]),
            ("negative", vec!["-1"]),
            ("multi-exceeds-cap", vec!["0", "60"]),
        ];
        for (name, values) in cases {
            let values: Vec<String> = values.into_iter().map(str::to_owned).collect();
            let (endpoint, seen, server) = status_b2_stub(move |_, _| {
                let mut headers = HeaderMap::new();
                for v in &values {
                    headers.append("retry-after", HeaderValue::from_str(v).unwrap());
                }
                (AxumStatus::SERVICE_UNAVAILABLE, headers).into_response()
            })
            .await;
            let store = stub_store(endpoint);
            let reference = store.reference("thumb.jpg", "v1".into());

            let error = store.read(&reference).await.unwrap_err();
            assert_eq!(
                error.to_string(),
                "B2 request failed with HTTP 503",
                "{name}"
            );
            assert_eq!(
                seen.lock().unwrap().get("GET").copied(),
                Some(1),
                "case {name} must not ignore Retry-After and retry"
            );
            server.abort();
        }
    }

    #[tokio::test]
    async fn read_retries_503_with_valid_retry_after_zero_and_within_cap() {
        use axum::{http::StatusCode as AxumStatus, response::IntoResponse};
        let (endpoint, seen, server) = status_b2_stub(|_, nth| {
            if nth == 1 {
                (AxumStatus::SERVICE_UNAVAILABLE, [("retry-after", "0")]).into_response()
            } else {
                (
                    AxumStatus::OK,
                    [("x-amz-version-id", "v1"), ("content-type", "image/jpeg")],
                    Bytes::from_static(b"jpeg"),
                )
                    .into_response()
            }
        })
        .await;
        let store = stub_store(endpoint);
        let reference = store.reference("thumb.jpg", "v1".into());

        let bytes = store.read(&reference).await.unwrap();
        assert_eq!(bytes, Bytes::from_static(b"jpeg"));
        assert_eq!(seen.lock().unwrap().get("GET").copied(), Some(2));
        server.abort();
    }

    #[tokio::test]
    async fn read_caps_mixed_busy_and_transport_retries_at_three_attempts() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let attempts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = attempts.clone();
        let server = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let seen = seen.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let _ = socket.read(&mut buf).await;
                    let nth = seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                    match nth {
                        1 => {
                            let _ = socket
                                .write_all(
                                    b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                                )
                                .await;
                        }
                        2 => {
                            // Drop connection without answering: transport failure.
                        }
                        _ => {
                            let _ = socket
                                .write_all(
                                    b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                                )
                                .await;
                        }
                    }
                });
            }
        });
        let store = stub_store(endpoint);
        let reference = store.reference("thumb.jpg", "v1".into());

        let error = store.read(&reference).await.unwrap_err();
        assert_eq!(error.to_string(), "B2 request failed with HTTP 503");
        assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 3);
        server.abort();
    }

    #[tokio::test]
    async fn verification_read_retries_503_and_succeeds() {
        use axum::{http::StatusCode as AxumStatus, response::IntoResponse};
        let (endpoint, seen, server) = status_b2_stub(|_, nth| {
            if nth == 1 {
                AxumStatus::SERVICE_UNAVAILABLE.into_response()
            } else {
                (
                    AxumStatus::OK,
                    [("x-amz-version-id", "v1"), ("content-type", "image/jpeg")],
                    Bytes::from_static(b"jpeg"),
                )
                    .into_response()
            }
        })
        .await;
        let store = stub_store(endpoint);
        let reference = store.reference("thumb.jpg", "v1".into());

        store
            .verify(&reference, &Bytes::from_static(b"jpeg"))
            .await
            .unwrap();

        assert_eq!(seen.lock().unwrap().get("GET").copied(), Some(2));
        server.abort();
    }

    #[tokio::test]
    async fn stat_for_read_retries_503_while_stat_does_not() {
        use axum::{http::StatusCode as AxumStatus, response::IntoResponse};
        // Write-deciding `stat` must never retry HTTP 503.
        let (endpoint, seen, server) = status_b2_stub(|_, nth| {
            if nth == 1 {
                AxumStatus::SERVICE_UNAVAILABLE.into_response()
            } else {
                (
                    AxumStatus::OK,
                    [
                        ("x-amz-version-id", "v1"),
                        ("content-length", "4"),
                        ("content-type", "image/jpeg"),
                    ],
                )
                    .into_response()
            }
        })
        .await;
        let store = stub_store(endpoint);

        let error = store.stat("thumb.jpg").await.unwrap_err();
        assert_eq!(error.to_string(), "B2 request failed with HTTP 503");
        assert_eq!(seen.lock().unwrap().get("HEAD").copied(), Some(1));
        server.abort();

        // Read-only `stat_for_read` retries 503 and reports that it retried.
        let (endpoint, seen, server) = status_b2_stub(|_, nth| {
            if nth == 1 {
                AxumStatus::SERVICE_UNAVAILABLE.into_response()
            } else {
                (
                    AxumStatus::OK,
                    [
                        ("x-amz-version-id", "v1"),
                        ("content-length", "4"),
                        ("content-type", "image/jpeg"),
                    ],
                )
                    .into_response()
            }
        })
        .await;
        let store = stub_store(endpoint);

        let (stored, retried) = store.stat_for_read("thumb.jpg").await.unwrap();
        assert!(stored.is_some());
        assert!(retried);
        assert_eq!(seen.lock().unwrap().get("HEAD").copied(), Some(2));
        server.abort();
    }

    #[tokio::test]
    async fn put_is_never_retried_on_503() {
        use axum::{http::StatusCode as AxumStatus, response::IntoResponse};
        let (endpoint, seen, server) = status_b2_stub(|method, _| {
            if method == "PUT" {
                AxumStatus::SERVICE_UNAVAILABLE.into_response()
            } else {
                AxumStatus::NOT_FOUND.into_response()
            }
        })
        .await;
        let store = stub_store(endpoint);

        let error = store
            .put("thumb.jpg", Bytes::from_static(b"jpeg"), "image/jpeg", None)
            .await
            .unwrap_err();

        assert_eq!(error.to_string(), "B2 request failed with HTTP 503");
        assert_eq!(seen.lock().unwrap().get("PUT").copied(), Some(1));
        server.abort();
    }

    #[test]
    fn aws_published_s3_get_signature_matches() {
        // AWS's published GET Object known-answer vector, using its public example key:
        // https://docs.aws.amazon.com/AmazonS3/latest/developerguide/sig-v4-header-based-auth.html#example-signature-calculations
        let payload = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        let headers = BTreeMap::from([
            ("host", "examplebucket.s3.amazonaws.com".to_string()),
            ("range", "bytes=0-9".to_string()),
            ("x-amz-content-sha256", payload.to_string()),
            ("x-amz-date", "20130524T000000Z".to_string()),
        ]);
        let (canonical, signed) = canonical_request("GET", "/test.txt", "", &headers, payload);
        assert_eq!(signed, "host;range;x-amz-content-sha256;x-amz-date");
        assert_eq!(
            hex::encode(Sha256::digest(canonical.as_bytes())),
            "7344ae5b7ee6c3e7e6b0fe0640412a37625d1fbfff95c48bbb2dc43964946972"
        );
        assert_eq!(
            s3_signature(
                "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
                "us-east-1",
                "20130524",
                "20130524T000000Z",
                &canonical
            ),
            "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
        assert_eq!(encode("a b/+"), "a%20b%2F%2B");
    }
}
