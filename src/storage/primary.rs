//! Narrow B2-primary admission and receipts in the existing GCS state bucket.
//! An issued effect without a verified receipt remains pending. Only an upload of
//! the same bytes settles a B2 write: at once when the attempt itself ended with
//! a refusal or a failed readback, otherwise after [`ABANDONED_AFTER`]. An issued
//! GCS backup is never taken over. These records do not grant policy or erasure
//! authority.
use super::*;
use google_cloud_storage::http::objects::upload::Media;
use rand::RngCore;
use time::OffsetDateTime;
use tokio::sync::Mutex;

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
enum Slot {
    NotIssued,
    Issued,
    Acknowledged { object: ObjectRef },
    Verified { object: ObjectRef },
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    schema_version: u8,
    mode: WriteMode,
    key: String,
    gcs_bucket: String,
    b2_bucket: String,
    size: u64,
    sha256: String,
    content_type: String,
    owner: Option<String>,
    attempt: String,
    multipart_upload_id: Option<String>,
    b2: Slot,
    gcs: Slot,
}
// Keep the v1 JSON shape readable by old strict Record/Slot deserializers.
// `attempt` remains an opaque fence token with 128 bits of fresh nonce entropy.
// Only this exact grammar records a verified B2-only completion; old hex tokens
// and malformed markers conservatively remain incomplete.
const B2_ONLY_COMPLETE: &str = "b2-only-complete-v1:";
/// Marks the fence token of an attempt that ended without verifying the B2 copy
/// it recorded, so that a retry need not wait for the record to look abandoned.
const READBACK_FAILED: &str = "b2-readback-failed-v1:";
impl Record {
    fn b2_only_completed(&self) -> bool {
        self.attempt
            .strip_prefix(B2_ONLY_COMPLETE)
            .is_some_and(|nonce| {
                nonce.len() == 32
                    && nonce
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
    }
}
/// Backoff base for control-record write retries; tests keep the schedule shape
/// without spending wall-clock seconds.
const CONTROL_RETRY_BASE_MS: u64 = if cfg!(test) { 1 } else { 1000 };
const CONTROL_RETRY_JITTER_MS: u64 = if cfg!(test) { 2 } else { 250 };
/// Age at which a record counts as abandoned while its B2 write or readback has
/// no outcome. B2 write requests are cut off after 120 seconds, and a multipart
/// upload renews the record every [`RENEW_AFTER`] between them. A readback does
/// not renew it; one that takes longer can lose its record to another upload.
const ABANDONED_AFTER: time::Duration = time::Duration::minutes(5);
const RENEW_AFTER: std::time::Duration =
    std::time::Duration::from_secs(if cfg!(test) { 0 } else { 60 });
struct Versioned {
    generation: i64,
    /// When GCS stored the record as it was read; not refreshed by `persist`.
    updated: Option<OffsetDateTime>,
    /// When this process last read or wrote the record.
    touched: std::time::Instant,
    record: Record,
}
impl Versioned {
    /// Whether no other attempt can still be working on the B2 copy, so that a
    /// retry may go on from here.
    fn b2_is_idle(&self) -> bool {
        let abandoned = self
            .updated
            .is_some_and(|updated| OffsetDateTime::now_utc() - updated >= ABANDONED_AFTER);
        matches!(self.record.gcs, Slot::NotIssued)
            && match self.record.b2 {
                Slot::NotIssued | Slot::Verified { .. } => true,
                Slot::Acknowledged { .. } => {
                    abandoned || self.record.attempt.starts_with(READBACK_FAILED)
                }
                Slot::Issued => abandoned,
            }
    }
}
pub(super) struct Admission {
    client: GcsClient,
    bucket: String,
    key: String,
    state: Mutex<Versioned>,
}
fn record_key(key: &str) -> String {
    format!(
        "__resumable/b2-primary-writes/v1/{}.json",
        hex::encode(Sha256::digest(key.as_bytes()))
    )
}
async fn read_record(storage: &MediaStorage, key: &str) -> Result<Option<Versioned>> {
    let Some(client) = storage.gcs.as_ref() else {
        return Ok(None);
    };
    let name = record_key(key);
    let Some((generation, updated)) =
        record_generation(client, storage.gcs_bucket(), &name).await?
    else {
        return Ok(None);
    };
    let bytes = download_record(client, storage.gcs_bucket(), &name, generation).await?;
    let old: Record = serde_json::from_slice(&bytes)
        .map_err(|_| anyhow!("Invalid B2-primary admission record"))?;
    if old.schema_version != 1
        || old.mode != WriteMode::B2Primary
        || old.key != key
        || old.gcs_bucket != storage.gcs_bucket()
        || Some(old.b2_bucket.as_str()) != storage.b2_bucket()
    {
        bail!("B2-primary admission identity or provider mapping changed");
    }
    if old.b2_only_completed() && !matches!(old.b2, Slot::Verified { .. }) {
        bail!("Completed B2-only admission has no verified primary");
    }
    for (provider, slot, bucket) in [
        (StorageProvider::B2, &old.b2, &old.b2_bucket),
        (StorageProvider::Gcs, &old.gcs, &old.gcs_bucket),
    ] {
        if let Slot::Acknowledged { object } | Slot::Verified { object } = slot {
            if object.provider != provider
                || object.bucket != *bucket
                || object.key != old.key
                || object
                    .version
                    .as_deref()
                    .is_none_or(|v| v.is_empty() || v == "null")
                || (provider == StorageProvider::Gcs
                    && object
                        .version
                        .as_ref()
                        .and_then(|v| v.parse::<i64>().ok())
                        .is_none_or(|v| v <= 0))
            {
                bail!("Invalid B2-primary recorded provider receipt");
            }
        }
    }
    Ok(Some(Versioned {
        generation,
        updated,
        touched: std::time::Instant::now(),
        record: old,
    }))
}

async fn record_generation(
    client: &GcsClient,
    bucket: &str,
    name: &str,
) -> Result<Option<(i64, Option<OffsetDateTime>)>> {
    let metadata = match client
        .get_object(&GetObjectRequest {
            bucket: bucket.into(),
            object: name.into(),
            ..Default::default()
        })
        .await
    {
        Ok(value) => value,
        Err(error) if is_gcs_missing(&error) => return Ok(None),
        Err(_) => bail!("B2-primary admission lookup failed"),
    };
    if metadata.generation <= 0 || !(0..=16384).contains(&metadata.size) {
        bail!("Invalid B2-primary admission record");
    }
    Ok(Some((metadata.generation, metadata.updated)))
}
async fn download_record(
    client: &GcsClient,
    bucket: &str,
    name: &str,
    generation: i64,
) -> Result<Vec<u8>> {
    client
        .download_object(
            &GetObjectRequest {
                bucket: bucket.into(),
                object: name.into(),
                generation: Some(generation),
                ..Default::default()
            },
            &Range::default(),
        )
        .await
        .map_err(|_| anyhow!("B2-primary admission read failed"))
}
/// Resolve the upload policy even for unfinished admissions. Only a completed
/// original can also supply evidence for a partial thumbnail read.
impl MediaStorage {
    pub(crate) async fn thumbnail_primary(
        &self,
        hash: &str,
    ) -> Result<Option<(Self, Option<VerifiedOriginal>)>> {
        let Some(state) = read_record(self, hash).await? else {
            return Ok(None);
        };
        let r = state.record;
        let complete = matches!(r.gcs, Slot::Verified { .. })
            || (matches!(r.gcs, Slot::NotIssued) && r.b2_only_completed());
        let verified = match r.b2 {
            Slot::Verified { object } if complete && r.sha256 == hash => {
                Some(VerifiedOriginal(StoredObject {
                    reference: object,
                    size: r.size,
                    content_type: r.content_type,
                    owner: r.owner,
                }))
            }
            _ => None,
        };
        Ok(Some((self.with_mode(WriteMode::B2Primary)?, verified)))
    }
}

pub(super) async fn exists(storage: &MediaStorage, key: &str) -> Result<bool> {
    Ok(read_record(storage, key).await?.is_some())
}
impl Admission {
    async fn persist(&self, state: &mut Versioned, record: Record) -> Result<()> {
        let payload = serde_json::to_vec(&record)?;
        let mut media = Media::new(self.key.clone());
        media.content_type = "application/json".into();
        media.content_length = Some(payload.len() as u64);
        let request = UploadObjectRequest {
            bucket: self.bucket.clone(),
            if_generation_match: Some(state.generation),
            ..Default::default()
        };
        let upload = UploadType::Simple(media);
        let mut retries = 0;
        let generation = loop {
            let result = self
                .client
                .upload_object(&request, payload.clone(), &upload)
                .await;
            let status = result.as_ref().err().and_then(gcs_status);
            if let Ok(object) = result {
                if object.generation > 0 {
                    break object.generation;
                }
            }

            // The control write may have committed before its response was lost.
            // Only the exact proposed bytes can establish this actor's transition.
            // An unchanged generation shows it has not committed as of this readback,
            // so the body is downloaded only when the generation moved.
            if let Ok(Some((generation, _))) =
                record_generation(&self.client, &self.bucket, &self.key).await
            {
                if generation != state.generation {
                    if let Ok(stored) =
                        download_record(&self.client, &self.bucket, &self.key, generation).await
                    {
                        if stored == payload {
                            break generation;
                        }
                        bail!("B2-primary admission changed during update; retain pending state");
                    }
                }
            }

            tracing::warn!(
                provider_http_status = ?status,
                retry = retries,
                "B2-primary admission control update failed"
            );
            if status != Some(429) {
                bail!("B2-primary admission update unresolved; retain pending state");
            }
            if retries == 2 {
                // A 429 rejects the request, so this update is known not to have landed.
                bail!("B2-primary admission update throttled after retries; retain pending state");
            }
            let delay = std::time::Duration::from_millis(
                CONTROL_RETRY_BASE_MS * 2u64.pow(retries)
                    + rand::random::<u64>() % CONTROL_RETRY_JITTER_MS,
            );
            tokio::time::sleep(delay).await;
            retries += 1;
        };
        state.generation = generation;
        state.touched = std::time::Instant::now();
        state.record = record;
        Ok(())
    }
    async fn open(
        storage: &MediaStorage,
        key: &str,
        size: u64,
        sha256: String,
        mime: &str,
        owner: Option<&str>,
        completed_only: bool,
    ) -> Result<Self> {
        let name = record_key(key);
        let client = storage.gcs()?.clone();
        let mut nonce = [0u8; 16];
        rand::rngs::OsRng.fill_bytes(&mut nonce);
        let attempt = hex::encode(nonce);
        let record = Record {
            schema_version: 1,
            mode: WriteMode::B2Primary,
            key: key.into(),
            gcs_bucket: storage.gcs_bucket().into(),
            b2_bucket: storage.b2()?.bucket().into(),
            size,
            sha256,
            content_type: mime.into(),
            owner: owner.map(str::to_owned),
            attempt: attempt.clone(),
            multipart_upload_id: None,
            b2: Slot::NotIssued,
            gcs: Slot::NotIssued,
        };
        let stored = match read_record(storage, key).await? {
            Some(value) => {
                if value.record.size != size || value.record.sha256 != record.sha256 {
                    bail!("B2-primary admission byte identity changed");
                }
                value
            }
            None => {
                if completed_only {
                    bail!("Primary session receipts missing");
                }
                Versioned {
                    generation: 0,
                    updated: None,
                    touched: std::time::Instant::now(),
                    record,
                }
            }
        };
        let admission = Self {
            client,
            bucket: storage.gcs_bucket().into(),
            key: name,
            state: Mutex::new(stored),
        };
        {
            let backup_required = storage.requires_second_copy();
            let mut state = admission.state.lock().await;
            let gcs_settled = matches!(state.record.gcs, Slot::Verified { .. })
                || (!backup_required
                    && matches!(state.record.gcs, Slot::NotIssued)
                    && state.record.b2_only_completed());
            if completed_only {
                if !matches!(state.record.b2, Slot::Verified { .. }) || !gcs_settled {
                    bail!("Primary session receipts are not complete");
                }
            } else if state.generation == 0 {
                let record = state.record.clone();
                admission.persist(&mut state, record).await?;
            } else if matches!(state.record.b2, Slot::Verified { .. }) && gcs_settled {
                // Completed receipts are read-only replays, independently verified below.
            } else if state.b2_is_idle()
                || (matches!(state.record.b2, Slot::Verified { .. })
                    && matches!(state.record.gcs, Slot::Acknowledged { .. }))
            {
                // Exactly one retry can acquire an unissued slot or finish an
                // acknowledged one. An older actor's generation fails before it can
                // issue that effect, and its readback cannot match this attempt's
                // final receipt.
                admission.fence(&mut state, attempt).await?;
                if matches!(state.record.b2, Slot::Issued) {
                    admission
                        .end_abandoned_b2_write(storage.b2()?, key, &mut state)
                        .await?;
                }
            } else if matches!(state.record.gcs, Slot::NotIssued) {
                bail!("B2-primary write outcome pending; retry in a few minutes");
            } else {
                bail!("B2-primary write outcome pending; explicit reconciliation required");
            }
        }
        Ok(admission)
    }
    /// Take over the record. Older actors hold a stale generation from here on.
    async fn fence(&self, state: &mut Versioned, attempt: String) -> Result<()> {
        let mut next = state.record.clone();
        next.attempt = if next.b2_only_completed() {
            format!("{B2_ONLY_COMPLETE}{attempt}")
        } else {
            attempt
        };
        self.persist(state, next).await
    }
    /// Settle an issued write that this attempt has just fenced off.
    async fn end_abandoned_b2_write(
        &self,
        b2: &B2Store,
        key: &str,
        state: &mut Versioned,
    ) -> Result<()> {
        if let Some(upload_id) = &state.record.multipart_upload_id {
            b2.abort_multipart(key, upload_id).await?;
        }
        tracing::warn!("Taking over an abandoned B2 write");
        self.release_b2(state).await
    }
    /// Let a retry write to B2 again. That retry looks the key up first and
    /// verifies every byte of a copy it finds, so a write that landed after all
    /// is kept instead of repeated.
    async fn release_b2(&self, state: &mut Versioned) -> Result<()> {
        let mut next = state.record.clone();
        next.b2 = Slot::NotIssued;
        next.multipart_upload_id = None;
        self.persist(state, next).await
    }
    /// Release this attempt's issued B2 write, because B2 refused it or its
    /// multipart upload ended without an object. The caller already reports a
    /// failure, so an error here only leaves the record pending.
    pub(super) async fn b2_not_stored(&self) {
        let mut state = self.state.lock().await;
        if matches!(state.record.b2, Slot::Issued) {
            if let Err(error) = self.release_b2(&mut state).await {
                tracing::warn!(%error, "Failed B2 write stays pending");
            }
        }
    }
    /// Hand a recorded but unverified B2 copy to the next retry, because this
    /// attempt is over. As above, an error only leaves the record pending.
    async fn b2_readback_failed(&self) {
        let mut state = self.state.lock().await;
        if matches!(state.record.b2, Slot::Acknowledged { .. }) {
            let mut next = state.record.clone();
            next.attempt = format!("{READBACK_FAILED}{}", next.attempt);
            if let Err(error) = self.persist(&mut state, next).await {
                tracing::warn!(%error, "Unverified B2 copy stays pending");
            }
        }
    }
    /// Keep a running multipart upload from looking abandoned.
    pub(super) async fn renew(&self) {
        let mut state = self.state.lock().await;
        if state.touched.elapsed() < RENEW_AFTER {
            return;
        }
        let unchanged = state.record.clone();
        if let Err(error) = self.persist(&mut state, unchanged).await {
            // The upload goes on. If another attempt took over, its next request
            // or its receipt fails.
            tracing::warn!(%error, "Could not renew the record of a running upload");
        }
    }
    async fn complete_b2_only(&self) -> Result<bool> {
        let mut state = self.state.lock().await;
        if state.record.b2_only_completed() {
            return Ok(false);
        }
        if !matches!(state.record.b2, Slot::Verified { .. })
            || !matches!(state.record.gcs, Slot::NotIssued)
        {
            bail!("B2-only completion requires verified primary and unissued backup");
        }
        let mut next = state.record.clone();
        next.attempt = format!("{B2_ONLY_COMPLETE}{}", next.attempt);
        self.persist(&mut state, next).await?;
        Ok(true)
    }
    pub(super) async fn issued(&self, provider: StorageProvider) -> Result<()> {
        let mut state = self.state.lock().await;
        let mut next = state.record.clone();
        let slot = match provider {
            StorageProvider::B2 => &mut next.b2,
            StorageProvider::Gcs => &mut next.gcs,
        };
        if !matches!(slot, Slot::NotIssued) {
            bail!("Provider write already issued; retain pending outcome");
        }
        *slot = Slot::Issued;
        self.persist(&mut state, next).await
    }
    pub(super) async fn multipart(&self, id: &str) -> Result<()> {
        let mut state = self.state.lock().await;
        let mut next = state.record.clone();
        if !matches!(next.b2, Slot::Issued)
            || next.multipart_upload_id.is_some()
            || id.is_empty()
            || id.len() > 4096
        {
            bail!("Invalid multipart admission");
        }
        next.multipart_upload_id = Some(id.into());
        self.persist(&mut state, next).await
    }
    pub(super) async fn acknowledged(&self, object: &ObjectRef) -> Result<()> {
        let mut state = self.state.lock().await;
        let mut next = state.record.clone();
        let bucket = match object.provider {
            StorageProvider::B2 => &next.b2_bucket,
            StorageProvider::Gcs => &next.gcs_bucket,
        };
        if object.bucket != *bucket
            || object.key != next.key
            || (object.provider == StorageProvider::Gcs
                && object
                    .version
                    .as_ref()
                    .and_then(|v| v.parse::<i64>().ok())
                    .is_none_or(|v| v <= 0))
            || object
                .version
                .as_deref()
                .is_none_or(|v| v.is_empty() || v == "null")
        {
            bail!("Invalid acknowledged provider reference");
        }
        let slot = match object.provider {
            StorageProvider::B2 => &mut next.b2,
            StorageProvider::Gcs => &mut next.gcs,
        };
        if !matches!(slot, Slot::NotIssued | Slot::Issued) {
            bail!("Provider receipt already recorded");
        }
        *slot = Slot::Acknowledged {
            object: object.clone(),
        };
        self.persist(&mut state, next).await
    }
    pub(super) async fn verified(&self, object: &ObjectRef) -> Result<()> {
        let mut state = self.state.lock().await;
        let mut next = state.record.clone();
        let slot = match object.provider {
            StorageProvider::B2 => &mut next.b2,
            StorageProvider::Gcs => &mut next.gcs,
        };
        if !matches!(slot,Slot::Acknowledged{object:old} if old==object) {
            bail!("Provider verification does not match acknowledgement");
        }
        *slot = Slot::Verified {
            object: object.clone(),
        };
        self.persist(&mut state, next).await
    }
    async fn slot(&self, provider: StorageProvider) -> Slot {
        let state = self.state.lock().await;
        match provider {
            StorageProvider::B2 => state.record.b2.clone(),
            StorageProvider::Gcs => state.record.gcs.clone(),
        }
    }
}
fn is_gcs_missing(error: &google_cloud_storage::http::Error) -> bool {
    matches!(error,google_cloud_storage::http::Error::Response(response) if response.code==404)
}
/// HTTP status of a failed GCS call, including responses whose error body did not
/// parse. Absence checks deliberately keep using parsed 404s only.
fn gcs_status(error: &google_cloud_storage::http::Error) -> Option<u16> {
    match error {
        google_cloud_storage::http::Error::Response(response) => Some(response.code),
        google_cloud_storage::http::Error::HttpClient(error) => {
            error.status().map(|status| status.as_u16())
        }
        _ => None,
    }
}

/// Every stored copy must carry the admitted size, content type and owner.
fn matches_provenance(object: &StoredObject, size: u64, mime: &str, owner: Option<&str>) -> bool {
    object.size == size && object.content_type == mime && object.owner.as_deref() == owner
}

pub(super) async fn receipts(
    storage: &MediaStorage,
    key: &str,
    size: u64,
) -> Result<Vec<ObjectRef>> {
    let admission = Admission::open(
        storage,
        key,
        size,
        key.into(),
        "application/octet-stream",
        None,
        true,
    )
    .await?;
    let state = admission.state.lock().await;
    match (&state.record.b2, &state.record.gcs) {
        (Slot::Verified { object: primary }, Slot::NotIssued | Slot::Verified { .. })
            if !storage.requires_second_copy() =>
        {
            Ok(vec![primary.clone()])
        }
        (Slot::Verified { object: primary }, Slot::Verified { object: backup }) => {
            Ok(vec![primary.clone(), backup.clone()])
        }
        _ => bail!("Primary session receipts are not complete"),
    }
}

/// Existing admissions never fall through to latest-version cache reads. A
/// completion pins the primary, and any required backup, to recorded versions.
/// The historical B2-only cache exception does not relax session/outbox receipts.
/// Derivative keys are not content hashes, so use the admitted digest.
pub(super) async fn read_completed_cache(
    storage: &MediaStorage,
    key: &str,
) -> Result<Option<Bytes>> {
    let Some(state) = read_record(storage, key).await? else {
        return Ok(None);
    };
    let Slot::Verified { object } = &state.record.b2 else {
        bail!("Primary cache admission is not complete");
    };
    let backup = match &state.record.gcs {
        Slot::Verified { object } => Some(object),
        Slot::NotIssued if state.record.b2_only_completed() => None,
        _ => bail!("Primary cache admission is not complete"),
    };
    let stored = storage
        .stat_ref(object)
        .await?
        .ok_or_else(|| anyhow!("Recorded B2 cache version missing"))?;
    if !matches_provenance(
        &stored,
        state.record.size,
        &state.record.content_type,
        state.record.owner.as_deref(),
    ) {
        bail!("Recorded B2 cache provenance mismatch");
    }
    let bytes = storage.read_ref(object).await?;
    if bytes.len() as u64 != state.record.size
        || hex::encode(Sha256::digest(&bytes)) != state.record.sha256
    {
        bail!("Recorded B2 cache integrity mismatch");
    }
    if storage.requires_second_copy() {
        if let Some(backup) = backup {
            let stored = storage
                .stat_ref(backup)
                .await?
                .ok_or_else(|| anyhow!("Recorded GCS cache version missing"))?;
            if !matches_provenance(
                &stored,
                state.record.size,
                &state.record.content_type,
                state.record.owner.as_deref(),
            ) {
                bail!("Recorded GCS cache provenance mismatch");
            }
            storage
                .verify_ref_identity(backup, &state.record.sha256, state.record.size)
                .await?;
        }
    }
    Ok(Some(bytes))
}

/// Store or verify the B2 copy. The flag says whether it is new to the caller.
async fn store_primary(
    storage: &MediaStorage,
    key: &str,
    path: &std::path::Path,
    mime: &str,
    owner: Option<&str>,
    admission: &Admission,
) -> Result<(ObjectRef, bool)> {
    match admission.slot(StorageProvider::B2).await {
        Slot::Verified { object } => {
            verify_stream(storage.stream_ref(&object).await?, path).await?;
            Ok((object, false))
        }
        Slot::Acknowledged { object } => {
            // An earlier attempt stored this version but never finished reading it
            // back, so hooks gated on a new store have not run for this upload.
            verify_stream(storage.stream_ref(&object).await?, path).await?;
            admission.verified(&object).await?;
            Ok((object, true))
        }
        _ => {
            storage
                .b2()?
                .put_file_admitted(key, path, mime, owner, admission)
                .await
        }
    }
}
pub(super) async fn put_file(
    storage: &MediaStorage,
    key: &str,
    path: &std::path::Path,
    mime: &str,
    owner: Option<&str>,
) -> Result<WriteResult> {
    use tokio::io::AsyncReadExt;
    let mut file = tokio::fs::File::open(path).await?;
    let mut hash = Sha256::new();
    let mut size = 0u64;
    let mut buffer = vec![0u8; 1024 * 1024];
    loop {
        let count = file.read(&mut buffer).await?;
        if count == 0 {
            break;
        }
        size = size
            .checked_add(count as u64)
            .ok_or_else(|| anyhow!("Upload size overflow"))?;
        crate::resources::check_size(size)?;
        hash.update(&buffer[..count]);
    }
    let (mime, owner) = storage.inherited_metadata(key, mime, owner).await?;
    let admission = Admission::open(
        storage,
        key,
        size,
        hex::encode(hash.finalize()),
        &mime,
        owner.as_deref(),
        false,
    )
    .await?;
    let (mime, owner, previously_completed) = {
        let state = admission.state.lock().await;
        (
            state.record.content_type.clone(),
            state.record.owner.clone(),
            state.record.b2_only_completed(),
        )
    };
    let stored = store_primary(storage, key, path, &mime, owner.as_deref(), &admission).await;
    if stored.is_err() {
        admission.b2_readback_failed().await;
    }
    let (primary, mut newly_stored) = stored?;
    let winner = storage
        .b2()?
        .stat_reference(&primary)
        .await?
        .ok_or_else(|| anyhow!("B2 canonical winner disappeared"))?;
    if !matches_provenance(&winner, size, &mime, owner.as_deref()) {
        bail!("B2 pinned canonical metadata does not match admitted provenance");
    }
    let slot = admission.slot(StorageProvider::Gcs).await;
    if !storage.requires_second_copy() && matches!(slot, Slot::NotIssued | Slot::Verified { .. }) {
        if matches!(slot, Slot::NotIssued) {
            // A failure before this fenced transition remains retryable as new.
            // Hooks still run after storage returns and remain best-effort.
            newly_stored |= admission.complete_b2_only().await?;
        }
        return Ok(WriteResult {
            objects: vec![primary],
            newly_stored,
        });
    }
    let backup = if let Slot::Verified { object: reference } = slot {
        verify_stream(storage.stream_ref(&reference).await?, path).await?;
        reference
    } else {
        let reference = if let Slot::Acknowledged { object: reference } = slot {
            let existing = storage
                .stat_ref(&reference)
                .await?
                .ok_or_else(|| anyhow!("Recorded GCS backup generation is missing"))?;
            if !matches_provenance(&existing, size, &mime, owner.as_deref()) {
                bail!("Recorded GCS backup provenance does not match admitted primary");
            }
            // An earlier attempt recorded this backup but never returned, so hooks
            // gated on a new store have not run for this upload. The fence in
            // `open` lets only one request finish it. A backup adopted from an
            // earlier storage mode looks the same here, so this is at-least-once:
            // that rare retry repeats a best-effort hook rather than skipping one.
            newly_stored |= !previously_completed;
            reference
        } else if let Some(existing) = storage.gcs_stat(key).await? {
            if !matches_provenance(&existing, size, &mime, owner.as_deref()) {
                bail!("Existing GCS backup provenance does not match admitted primary");
            }
            admission.acknowledged(&existing.reference).await?;
            existing.reference
        } else {
            admission.issued(StorageProvider::Gcs).await?;
            let mut metadata = HashMap::new();
            if let Some(owner) = &owner {
                metadata.insert("owner".into(), owner.clone());
            }
            let upload = UploadType::Multipart(Box::new(Object {
                name: key.into(),
                content_type: Some(mime),
                metadata: Some(metadata),
                ..Default::default()
            }));
            let file = tokio::fs::File::open(path).await?;
            let stream = tokio_util::io::ReaderStream::with_capacity(file, 1024 * 1024);
            let object = storage
                .gcs()?
                .upload_streamed_object(
                    &UploadObjectRequest {
                        bucket: storage.gcs_bucket().into(),
                        if_generation_match: Some(0),
                        ..Default::default()
                    },
                    stream,
                    &upload,
                )
                .await
                .map_err(|_| {
                    anyhow!("GCS backup write outcome unresolved; retain pending admission")
                })?;
            let reference = ObjectRef {
                provider: StorageProvider::Gcs,
                bucket: storage.gcs_bucket().into(),
                key: key.into(),
                version: Some(object.generation.to_string()),
            };
            admission.acknowledged(&reference).await?;
            newly_stored |= !previously_completed;
            reference
        };
        verify_stream(storage.stream_ref(&reference).await?, path).await?;
        admission.verified(&reference).await?;
        reference
    };
    let mut objects = vec![primary];
    if storage.requires_second_copy() {
        objects.push(backup);
    }
    Ok(WriteResult {
        objects,
        newly_stored,
    })
}
