//! Input selection for on-demand thumbnails only. Upload verification, cache
//! reads and finalization keep their own complete-object contracts.
use crate::{
    media_source_candidates,
    outbox::ProcessingOutbox,
    resources, run_blocking_with_permit,
    storage::{
        is_transient_storage_error, MediaStorage, ObjectRef, StoredObject, VerifiedOriginal,
    },
    thumbnail,
};
use anyhow::{anyhow, bail, Result};
use futures::StreamExt;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tokio::sync::OwnedSemaphorePermit;

const PREFIX: usize = 1024 * 1024;

pub(super) enum Input {
    Full(Vec<u8>),
    Extracted(thumbnail::ThumbnailResult),
}

#[derive(Debug)]
pub(super) enum DownloadError {
    NotFound(anyhow::Error),
    TransientStorage(anyhow::Error),
}

impl std::fmt::Display for DownloadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound(error) | Self::TransientStorage(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for DownloadError {}

/// Only try decoding a self-contained movie index followed by a single
/// media box extending to EOF. In particular, a late moov, fragmented file
/// or an unknown/extended box layout needs the rest of the original.
fn fast_start(mut data: &[u8], mut remaining: usize) -> bool {
    let mut movie = false;
    if data.get(4..8) != Some(b"ftyp") {
        return false;
    }
    while data.len() >= 8 {
        let len = u32::from_be_bytes(data[..4].try_into().unwrap()) as usize;
        if len < 8 || len > remaining {
            return false;
        }
        match &data[4..8] {
            b"mdat" => return movie && len == remaining,
            b"moov" if !movie => movie = true,
            b"ftyp" | b"free" | b"skip" | b"wide" => {}
            _ => return false,
        }
        let Some(tail) = data.get(len..) else {
            return false;
        };
        data = tail;
        remaining -= len;
    }
    false
}

pub(super) async fn read_derivative_input(
    client: &MediaStorage,
    reference: &ObjectRef,
) -> Result<Vec<u8>> {
    let mut stream = client.stream_ref(reference).await?;
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if bytes.len().saturating_add(chunk.len()) > thumbnail::MAX_SYNC_VIDEO_BYTES {
            bail!("Media requires asynchronous derivative processing");
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

async fn read_current(
    client: &MediaStorage,
    stored: &StoredObject,
    verified: Option<&VerifiedOriginal>,
    permit: &Arc<OwnedSemaphorePermit>,
) -> Result<Input> {
    let size = usize::try_from(stored.size)?;
    if size > thumbnail::MAX_SYNC_VIDEO_BYTES {
        bail!("Media requires asynchronous derivative processing");
    }
    let bytes = if let Some(original) = verified.filter(|v| {
        size >= 2 * PREFIX
            && v.matches(stored)
            && crate::media_type::normalize(&stored.content_type) == "video/mp4"
    }) {
        let mut bytes = Vec::with_capacity(PREFIX);
        client
            .append_thumbnail_range(original, &mut bytes, PREFIX)
            .await?;
        if bytes.len() < size {
            if fast_start(&bytes, size) {
                // Retain the slot even if the handler is cancelled mid-decode.
                let ((result, prefix), _) = run_blocking_with_permit(permit.clone(), move || {
                    Ok((thumbnail::extract_prefix(&bytes), bytes))
                })
                .await?;
                if let Ok(frame) = result {
                    return Ok(Input::Extracted(frame));
                }
                bytes = prefix;
            }
            client
                .append_thumbnail_range(original, &mut bytes, size)
                .await?;
        }
        bytes
    } else {
        read_derivative_input(client, &stored.reference).await?
    };
    if bytes.len() != size {
        bail!("Thumbnail source length mismatch");
    }
    Ok(Input::Full(bytes))
}

// Hashing a complete input can consume a whole core for the duration of
// the read. Keep that work off the async worker and inside admission.
async fn check_digest(
    bytes: Vec<u8>,
    expected: &str,
    permit: &Arc<OwnedSemaphorePermit>,
) -> Result<Input> {
    let expected = expected.to_owned();
    let (input, _) = run_blocking_with_permit(permit.clone(), move || {
        if hex::encode(Sha256::digest(&bytes)) != expected {
            bail!("Thumbnail source digest mismatch");
        }
        Ok(Input::Full(bytes))
    })
    .await?;
    Ok(input)
}

pub(super) async fn download(
    client: &MediaStorage,
    outbox: Option<&ProcessingOutbox>,
    hash: &str,
    verified: Option<&VerifiedOriginal>,
    permit: &Arc<OwnedSemaphorePermit>,
) -> std::result::Result<Input, DownloadError> {
    let recorded = match outbox {
        Some(outbox) => outbox
            .source_objects(hash)
            .await
            .map_err(DownloadError::TransientStorage)?,
        None => Vec::new(),
    };
    let mut saw_transient = false;
    let mut failures = Vec::new();
    for reference in &recorded {
        match read_derivative_input(client, reference).await {
            Ok(bytes) => {
                resources::check_size(bytes.len() as u64).map_err(DownloadError::NotFound)?;
                if let Ok(input) = check_digest(bytes, hash, permit).await {
                    return Ok(input);
                }
            }
            Err(e) => {
                if is_transient_storage_error(&e) {
                    saw_transient = true;
                }
                failures.push(format!("recorded:{}: {}", reference.key, e));
            }
        }
    }

    for object in media_source_candidates(hash) {
        let result = async {
            let stored = client
                .stat_for_read(&object)
                .await?
                .0
                .ok_or_else(|| anyhow!("Media source missing"))?;
            // The current version may already have failed its digest check.
            if recorded.contains(&stored.reference) {
                bail!("Already tried recorded media source");
            }
            let original = object == hash;
            let proof = if original && outbox.is_none() {
                verified
            } else {
                None
            };
            let input = read_current(client, &stored, proof, permit).await?;
            match input {
                Input::Full(bytes) if original && (outbox.is_some() || verified.is_some()) => {
                    // Existing uncatalogued originals are subject to the synchronous
                    // thumbnail cap, independent of today's upload limit.
                    check_digest(bytes, hash, permit).await
                }
                other => Ok(other),
            }
        }
        .await;
        match result {
            Ok(input) => {
                if object != hash {
                    tracing::warn!(
                        "Generating thumbnail for {} from fallback source {}",
                        hash,
                        object
                    );
                }
                return Ok(input);
            }
            Err(e) => {
                if is_transient_storage_error(&e) {
                    saw_transient = true;
                }
                failures.push(format!("{}: {}", object, e));
            }
        }
    }
    let error = anyhow!(
        "No recoverable media source found for {} ({})",
        hash,
        failures.join(" | ")
    );
    if saw_transient {
        Err(DownloadError::TransientStorage(error))
    } else {
        Err(DownloadError::NotFound(error))
    }
}
