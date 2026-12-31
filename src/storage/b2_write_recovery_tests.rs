//! A failed B2 write must not make the same bytes impossible to upload.
use super::*;
use std::time::Duration;

const OWNER: Option<&str> = Some("first-owner");
const MINUTE: Duration = Duration::from_secs(60);

fn original() -> Bytes {
    Bytes::from_static(b"original")
}
/// Large enough for a multipart upload with two parts.
fn large_original() -> Bytes {
    Bytes::from(vec![7; 9 * 1024 * 1024])
}
async fn put(f: &Fixture, bytes: &Bytes) -> Result<WriteResult> {
    f.storage
        .put("media", bytes.clone(), "video/mp4", OWNER)
        .await
}
async fn assert_pending(f: &Fixture, bytes: &Bytes) {
    let before = admission_record(&f.objects.lock().unwrap()).clone();
    let error = tokio::time::timeout(Duration::from_secs(10), put(f, bytes))
        .await
        .expect("a pending upload is turned away without waiting")
        .unwrap_err()
        .to_string();
    assert!(error.contains("write outcome pending"), "{error}");
    assert_eq!(admission_record(&f.objects.lock().unwrap()), &before);
}
fn set(f: &Fixture, change: impl FnOnce(&mut Objects)) {
    change(&mut f.objects.lock().unwrap());
}
fn record(f: &Fixture) -> serde_json::Value {
    serde_json::from_slice(&admission_record(&f.objects.lock().unwrap()).1).unwrap()
}
fn has_upload_id(record: &serde_json::Value) -> bool {
    record["multipart_upload_id"].is_string()
}
fn assert_stored(f: &Fixture, bytes: &Bytes) {
    let objects = f.objects.lock().unwrap();
    assert_eq!(objects.writes, ["b2", "gcs"]);
    assert_eq!(&objects.b2.as_ref().unwrap().bytes, bytes);
    assert_eq!(&objects.gcs.as_ref().unwrap().bytes, bytes);
}
/// Start an upload and return once B2 holds the object but does not answer the
/// read that verifies it.
async fn put_until_readback(f: &Fixture) -> tokio::task::JoinHandle<Result<WriteResult>> {
    let storage = f.storage.clone();
    let upload =
        tokio::spawn(async move { storage.put("media", original(), "video/mp4", OWNER).await });
    tokio::time::timeout(Duration::from_secs(10), async {
        while f.objects.lock().unwrap().records.is_empty()
            || record(f)["b2"]["state"] != "acknowledged"
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    upload
}

#[tokio::test]
async fn write_refused_by_b2_can_be_retried_at_once() {
    for (request, status, bytes) in [
        (B2Request::Put, 503, original()),
        (B2Request::Put, 429, original()),
        (B2Request::Put, 403, original()),
        (B2Request::Initiate, 503, large_original()),
        (B2Request::Part, 503, large_original()),
        (B2Request::Complete, 503, large_original()),
    ] {
        let f = Fixture::new().await;
        set(&f, |o| o.b2_error_once = Some((request, status)));

        let error = put(&f, &bytes).await.unwrap_err().to_string();
        assert_eq!(error, format!("B2 request failed with HTTP {status}"));
        assert_eq!(record(&f)["b2"]["state"], "not_issued", "{request:?}");

        let stored = put(&f, &bytes).await.unwrap();
        assert!(stored.newly_stored, "{request:?}/{status}");
        assert_stored(&f, &bytes);
    }
}

#[tokio::test]
async fn write_that_landed_despite_a_refusal_is_verified_and_kept() {
    let f = Fixture::new().await;
    set(&f, |o| o.b2_error_once = Some((B2Request::Put, 503)));
    put(&f, &original()).await.unwrap_err();
    set(&f, |o| {
        o.b2 = Some(Copy {
            bytes: original(),
            owner: OWNER.map(Into::into),
            mime: "video/mp4".into(),
        })
    });

    let stored = put(&f, &original()).await.unwrap();

    assert_eq!(stored.objects[0].version.as_deref(), Some("b2-version-1"));
    let objects = f.objects.lock().unwrap();
    assert_eq!(objects.writes, ["gcs"], "the B2 copy is not written again");
    assert_eq!(objects.read_versions, ["b2-version-1"]);
}

#[tokio::test]
async fn unanswered_write_is_taken_over_only_once_it_is_abandoned() {
    for (request, status, bytes) in [
        (B2Request::Put, 500, original()),
        (B2Request::Put, 408, original()),
        (B2Request::Complete, 500, large_original()),
    ] {
        let f = Fixture::new().await;
        set(&f, |o| o.b2_error_once = Some((request, status)));
        put(&f, &bytes).await.unwrap_err();
        assert_eq!(record(&f)["b2"]["state"], "issued", "{request:?}/{status}");

        // The first request may still be running.
        set(&f, |o| o.pass_time(4 * MINUTE));
        assert_pending(&f, &bytes).await;
        assert!(f.objects.lock().unwrap().writes.is_empty());

        set(&f, |o| o.pass_time(2 * MINUTE));
        assert!(put(&f, &bytes).await.unwrap().newly_stored);
        assert_stored(&f, &bytes);
    }
}

#[tokio::test]
async fn abandoned_write_that_landed_is_verified_and_kept() {
    // B2 may answer the abort of an upload that already ended in either way.
    for (bytes, abort_status) in [
        (original(), None),
        (large_original(), None),
        (large_original(), Some(400)),
    ] {
        let f = Fixture::new().await;
        set(&f, |o| {
            o.lose_b2_put_ack = true;
            o.b2_abort_status = abort_status;
        });
        put(&f, &bytes).await.unwrap_err();
        assert_eq!(record(&f)["b2"]["state"], "issued");

        set(&f, |o| {
            o.lose_b2_put_ack = false;
            o.pass_time(6 * MINUTE);
            o.corrupt_b2 = true;
        });
        put(&f, &bytes)
            .await
            .expect_err("different bytes under the key are never accepted");
        set(&f, |o| o.corrupt_b2 = false);
        put(&f, &bytes).await.unwrap();

        assert_stored(&f, &bytes);
    }
}

#[tokio::test]
async fn takeover_ends_the_abandoned_multipart_upload_first() {
    let f = Fixture::new().await;
    let bytes = large_original();
    set(&f, |o| {
        o.b2_error_once = Some((B2Request::Part, 503));
        o.b2_abort_status = Some(503);
    });
    put(&f, &bytes).await.unwrap_err();
    assert_eq!(record(&f)["b2"]["state"], "issued", "parts may be left");

    set(&f, |o| o.pass_time(6 * MINUTE));
    put(&f, &bytes)
        .await
        .expect_err("the old upload could still be completed");
    assert!(has_upload_id(&record(&f)));
    assert_pending(&f, &bytes).await;
    assert!(f.objects.lock().unwrap().writes.is_empty());

    set(&f, |o| {
        o.b2_abort_status = None;
        o.pass_time(6 * MINUTE);
    });
    put(&f, &bytes).await.unwrap();
    assert_stored(&f, &bytes);
    assert_eq!(f.objects.lock().unwrap().aborted_uploads, 1);
}

#[tokio::test]
async fn takeover_goes_on_when_the_multipart_upload_is_already_gone() {
    let bytes = large_original();
    // The fixture answers 404 by itself.
    for abort_status in [None, Some(400)] {
        let f = Fixture::new().await;
        set(&f, |o| {
            o.b2_error_once = Some((B2Request::Part, 503));
            o.b2_abort_status = Some(503);
        });
        put(&f, &bytes).await.unwrap_err();
        set(&f, |o| {
            o.b2_abort_status = abort_status;
            o.upload_active = false;
            o.parts.clear();
            o.pass_time(6 * MINUTE);
        });

        put(&f, &bytes).await.unwrap();
        assert_stored(&f, &bytes);
    }
}

#[tokio::test]
async fn takeover_claims_the_record_before_it_ends_the_upload() {
    let f = Fixture::new().await;
    let bytes = large_original();
    set(&f, |o| {
        o.b2_error_once = Some((B2Request::Part, 503));
        o.b2_abort_status = Some(503);
    });
    put(&f, &bytes).await.unwrap_err();
    let abandoned = record(&f)["attempt"].clone();
    set(&f, |o| {
        o.b2_abort_status = None;
        o.pass_time(6 * MINUTE);
        o.record_error_once = Some(has_upload_id);
    });

    put(&f, &bytes).await.unwrap_err();
    assert_eq!(f.objects.lock().unwrap().aborted_uploads, 0);

    set(&f, |o| o.b2_abort_status = Some(503));
    put(&f, &bytes).await.unwrap_err();
    assert_ne!(record(&f)["attempt"], abandoned);
}

#[tokio::test]
async fn takeover_goes_to_one_of_two_retries() {
    let f = Fixture::new().await;
    set(&f, |o| o.b2_error_once = Some((B2Request::Put, 500)));
    put(&f, &original()).await.unwrap_err();
    set(&f, |o| o.pass_time(6 * MINUTE));

    let bytes = original();
    let (one, two) = tokio::join!(put(&f, &bytes), put(&f, &bytes));

    assert!(one.is_ok() || two.is_ok());
    assert_stored(&f, &original());
}

#[tokio::test]
async fn takeover_needs_the_same_bytes() {
    let f = Fixture::new().await;
    set(&f, |o| o.b2_error_once = Some((B2Request::Put, 500)));
    put(&f, &original()).await.unwrap_err();
    set(&f, |o| o.pass_time(6 * MINUTE));

    let error = put(&f, &Bytes::from_static(b"tampered")).await.unwrap_err();

    assert!(error.to_string().contains("byte identity changed"));
    assert_eq!(record(&f)["b2"]["state"], "issued");
    assert!(f.objects.lock().unwrap().writes.is_empty());
}

#[tokio::test]
async fn slow_multipart_upload_never_looks_abandoned() {
    let f = Fixture::new().await;
    set(&f, |o| o.part_takes = 2 * MINUTE);

    // Four parts, so the whole upload takes eight minutes.
    put(&f, &Bytes::from(vec![7; 25 * 1024 * 1024]))
        .await
        .unwrap();

    assert!(f.objects.lock().unwrap().record_age_at_complete < MINUTE);
    let oldest = f.objects.lock().unwrap().oldest_record;
    assert!(
        oldest >= 2 * MINUTE,
        "the fixture must have aged the record"
    );
    assert!(oldest < 3 * MINUTE, "{oldest}");
}

#[tokio::test]
async fn multipart_upload_whose_id_was_not_recorded_is_ended() {
    let f = Fixture::new().await;
    set(&f, |o| o.record_error_once = Some(has_upload_id));

    put(&f, &large_original()).await.unwrap_err();
    assert_eq!(f.objects.lock().unwrap().aborted_uploads, 1);
    assert_eq!(record(&f)["b2"]["state"], "not_issued");

    put(&f, &large_original()).await.unwrap();
    assert_stored(&f, &large_original());
}

#[tokio::test]
async fn stored_copy_whose_readback_failed_is_verified_by_the_next_upload() {
    let f = Fixture::new().await;
    let storage = f.storage.clone().with_gcs_backup_enabled(false);
    let put = || storage.put("media", original(), "video/mp4", OWNER);
    for _ in 0..2 {
        set(&f, |o| o.b2_error_once = Some((B2Request::Read, 503)));
        put().await.unwrap_err();
        assert_eq!(record(&f)["b2"]["state"], "acknowledged");
    }

    assert!(put().await.unwrap().newly_stored);
    assert!(!put().await.unwrap().newly_stored);

    let objects = f.objects.lock().unwrap();
    assert_eq!(objects.writes, ["b2"]);
    assert_eq!(objects.read_versions, ["b2-version-1", "b2-version-1"]);
}

#[tokio::test]
async fn failed_read_of_a_completed_copy_leaves_its_record_alone() {
    let f = Fixture::new().await;
    let storage = f.storage.clone().with_gcs_backup_enabled(false);
    let put = || storage.put("media", original(), "video/mp4", OWNER);
    put().await.unwrap();
    let completed = record(&f);

    set(&f, |o| o.b2_error_once = Some((B2Request::Read, 503)));
    put().await.unwrap_err();

    assert_eq!(record(&f), completed);
    assert_eq!(storage.read_verified("media").await.unwrap(), "original");
}

#[tokio::test]
async fn second_upload_cannot_interrupt_a_running_readback() {
    let f = Fixture::new().await;
    let hold = f.b2_reads.clone().write_owned().await;
    let first = put_until_readback(&f).await;

    assert_pending(&f, &original()).await;

    drop(hold);
    assert!(first.await.unwrap().unwrap().newly_stored);
    assert_stored(&f, &original());
}

#[tokio::test]
async fn readback_cut_off_by_a_cancelled_request_is_finished_later() {
    let f = Fixture::new().await;
    let hold = f.b2_reads.clone().write_owned().await;
    let first = put_until_readback(&f).await;
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    drop(hold);

    set(&f, |o| o.pass_time(4 * MINUTE));
    assert_pending(&f, &original()).await;

    set(&f, |o| o.pass_time(2 * MINUTE));
    assert!(put(&f, &original()).await.unwrap().newly_stored);
    assert_stored(&f, &original());
}

#[tokio::test]
async fn reading_an_unfinished_write_never_settles_it() {
    let f = Fixture::new().await;
    set(&f, |o| o.lose_b2_put_ack = true);
    put(&f, &original()).await.unwrap_err();
    set(&f, |o| o.pass_time(6 * MINUTE));
    let before = admission_record(&f.objects.lock().unwrap()).clone();

    f.storage.read_verified("media").await.unwrap_err();
    f.storage.primary_receipts("media", 8).await.unwrap_err();

    assert_eq!(admission_record(&f.objects.lock().unwrap()), &before);
}
