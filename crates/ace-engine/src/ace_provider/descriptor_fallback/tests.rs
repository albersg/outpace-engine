use super::*;
use crate::test_dir::TestDir;

pub(crate) fn temp_dir() -> TestDir {
    TestDir::absent("descriptor-fallback")
}

/// A synthetic public live descriptor; `marker` varies the infohash.
pub(crate) fn info(marker: u8) -> StreamInfo {
    StreamInfo {
        protection: Some(Protection::Public),
        infohash: [marker; 20],
        piece_length: 1_048_576,
        chunk_length: 16_384,
        trackers: vec!["udp://tracker.invalid:80".into()],
        metadata: StreamMetadata {
            title: Some("Synthetic Live".into()),
            bitrate: Some(1_000_000),
            categories: vec!["fixture".into()],
        },
        sig_len: 0,
        source_pubkey: Vec::new(),
    }
}

const KEY: [u8; 20] = [0x01; 20];

fn signed_info() -> StreamInfo {
    let (bytes, _) = crate::ace_provider::test_support::synthetic_live_transport(1_048_576);
    ace_swarm::resolve::stream_info_from_transport(&bytes).unwrap()
}

fn row(stored_at: u64) -> String {
    encode_row(
        &KEY,
        &Stored {
            at: stored_at,
            info: info(7),
            transport: None,
        },
    )
}

fn file(rows: &[String]) -> Vec<u8> {
    let mut bytes = HEADER.as_bytes().to_vec();
    for row in rows {
        bytes.extend_from_slice(row.as_bytes());
        bytes.push(b'\n');
    }
    bytes
}

#[cfg(unix)]
fn private_file(path: &Path, bytes: &[u8]) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::write(path, bytes).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
}

#[test]
fn rows_round_trip_including_a_real_source_key() {
    let time = unix_now();
    for info in [info(7), signed_info()] {
        let stored = Stored {
            at: time,
            info,
            transport: None,
        };
        let row = encode_row(&KEY, &stored);
        assert!(row.len() < 2048, "typical rows stay small: {}", row.len());
        let (key, restored) = parse_row(&row, time).unwrap().unwrap();
        assert_eq!(key, KEY);
        assert_eq!(restored.info, stored.info);
    }
}

#[test]
fn bounded_parser_rejects_corrupt_hostile_and_oversized_files() {
    let time = unix_now();
    assert_eq!(parse(&file(&[row(time)]), time).unwrap().len(), 1);
    let mut cases: Vec<(&str, Vec<u8>)> = vec![
        ("missing header", row(time).into_bytes()),
        ("wrong header", b"OUTPACE-DESCRIPTORS-2\n".to_vec()),
        ("duplicate id", file(&[row(time), row(time)])),
        (
            "duplicate id behind an expired row",
            file(&[row(time - MAX_AGE_SECS - 1), row(time)]),
        ),
        (
            "non-hex eleventh field",
            file(&[format!("{} x", row(time))]),
        ),
        ("twelfth field", file(&[format!("{} 00 00", row(time))])),
        (
            "missing field",
            file(&[row(time).rsplit_once(' ').unwrap().0.into()]),
        ),
        ("bad id hex", file(&[format!("zz{}", &row(time)[2..])])),
        (
            "bad geometry",
            file(&[row(time).replace(" 16384 ", " 16000 ")]),
        ),
        (
            "bad pubkey",
            file(&[row(time).replace(" 1000000 - ", " 1000000 abcd ")]),
        ),
        (
            "zero bitrate",
            file(&[row(time).replace(" 1000000 ", " 0 ")]),
        ),
        ("long line", file(&["a".repeat(MAX_READ_ENTRY_BYTES + 1)])),
        (
            "long descriptor part before a transport",
            file(&[{
                let mut stored = Stored {
                    at: time,
                    info: info(7),
                    transport: None,
                };
                stored.info.metadata.title = Some("t".repeat(200));
                stored.info.trackers = vec!["u".repeat(MAX_ITEM_BYTES); MAX_LIST_ITEMS];
                format!("{} 00ff", encode_row(&KEY, &stored))
            }]),
        ),
        (
            "too many trackers",
            file(&[{
                let mut stored = Stored {
                    at: time,
                    info: info(7),
                    transport: None,
                };
                stored.info.trackers = vec!["u".into(); MAX_LIST_ITEMS + 1];
                encode_row(&KEY, &stored)
            }]),
        ),
    ];
    let mut too_many = Vec::new();
    for index in 0..=MAX_ENTRIES {
        let mut key = [0; 20];
        key[..8].copy_from_slice(&(index as u64).to_be_bytes());
        too_many.push(encode_row(
            &key,
            &Stored {
                at: time,
                info: info(7),
                transport: None,
            },
        ));
    }
    cases.push(("too many rows", file(&too_many)));
    let mut oversized = HEADER.as_bytes().to_vec();
    oversized.resize(MAX_READ_FILE_BYTES + 1, b'\n');
    cases.push(("oversized file", oversized));
    let mut non_utf8 = file(&[row(time)]);
    non_utf8.extend_from_slice(b"\xff\n");
    cases.push(("non-utf8 row", non_utf8));
    for (name, bytes) in cases {
        assert!(parse(&bytes, time).is_err(), "{name} must be rejected");
    }
    // An expired row is skipped, not a reason to distrust the file.
    let expired = parse(&file(&[row(time - MAX_AGE_SECS - 1)]), time).unwrap();
    assert!(expired.is_empty());
    // The clock stepped back: a row from the future is kept and counts as stored now.
    let future = parse(&file(&[row(time + 7 * 24 * 60 * 60)]), time).unwrap();
    assert_eq!(future[&KEY].at, time);
    assert_eq!(future[&KEY].info, info(7));
}

#[test]
fn trim_keeps_the_most_recently_stored_entries() {
    let mut entries = HashMap::new();
    for (marker, at) in [(1u8, 30), (2, 10), (3, 20)] {
        entries.insert(
            [marker; 20],
            Stored {
                at,
                info: info(marker),
                transport: None,
            },
        );
    }
    trim(&mut entries, 2);
    assert!(entries.contains_key(&[1; 20]) && entries.contains_key(&[3; 20]));
    assert!(!entries.contains_key(&[2; 20]));
}

#[test]
fn disabled_store_is_inert() {
    let dir = temp_dir();
    for store in [
        DescriptorFallback::new(&dir, 0),
        DescriptorFallback::new(Path::new(""), 8),
        DescriptorFallback::default(),
    ] {
        assert!(!store.is_enabled());
        store.record(KEY, &info(7));
        store.note_catalog_outage(store.outage_epoch());
        assert_eq!(store.catalog_outage(), Remembered::No);
        assert_eq!(store.len_for_test(), 0);
    }
    assert!(!dir.exists(), "a disabled store touches no disk");
}

#[cfg(unix)]
#[tokio::test]
async fn record_persists_across_restart_and_fresh_results_replace_stored_ones() {
    let dir = temp_dir();
    let store = DescriptorFallback::new(&dir, 8);
    assert!(store.lookup(KEY).await.is_none());
    store.record(KEY, &info(7));
    store.settled().await;
    drop(store);

    let store = DescriptorFallback::new(&dir, 8);
    let (restored, age) = store.lookup(KEY).await.unwrap();
    assert_eq!(restored, info(7));
    assert!(age < Duration::from_secs(60));
    // The catalog rotated the infohash: the fresh descriptor overwrites the stored one.
    store.record(KEY, &info(8));
    store.settled().await;
    assert_eq!(store.lookup(KEY).await.unwrap().0, info(8));
    drop(store);

    let store = DescriptorFallback::new(&dir, 8);
    assert_eq!(store.lookup(KEY).await.unwrap().0, info(8));
    store.forget(KEY);
    store.settled().await;
    assert!(store.lookup(KEY).await.is_none());
    drop(store);
    let store = DescriptorFallback::new(&dir, 8);
    assert!(
        store.lookup(KEY).await.is_none(),
        "a forgotten entry stays gone"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&dir), 0o700);
        assert_eq!(mode(&dir.join(FILE)), 0o600);
    }
    drop(store);
}

#[cfg(unix)]
#[tokio::test]
async fn store_is_bounded_by_entry_count_on_disk_and_in_memory() {
    let dir = temp_dir();
    let store = DescriptorFallback::new(&dir, 2);
    for marker in 1..=3u8 {
        store.record([marker; 20], &info(marker));
    }
    store.settled().await;
    assert_eq!(store.len_for_test(), 2);
    drop(store);
    // A larger file is trimmed to a smaller configured budget on load.
    let store = DescriptorFallback::new(&dir, 1);
    store.lookup(KEY).await;
    assert_eq!(store.len_for_test(), 1);
    drop(store);
    let bytes = std::fs::read(dir.join(FILE)).unwrap();
    assert_eq!(
        parse(&bytes, unix_now()).unwrap().len(),
        2,
        "load alone never rewrites"
    );
}

/// `discovery.descriptor_fallback_entries` is live (#794): a resize bounds the next write,
/// `0` disables the store without touching the disk, and a later resize enables it again.
#[cfg(unix)]
#[tokio::test]
async fn a_resize_applies_at_once_and_zero_disables() {
    let dir = temp_dir();
    let store = DescriptorFallback::new(&dir, 0);
    assert!(!store.is_enabled());
    store.record(KEY, &info(7));
    store.settled().await;
    assert!(!dir.exists(), "a store disabled at start touches no disk");

    store.set_capacity(3);
    assert!(store.is_enabled());
    for marker in 1..=3u8 {
        store.record([marker; 20], &info(marker));
    }
    store.settled().await;
    assert_eq!(store.len_for_test(), 3);

    // A smaller bound prunes at once, in memory and on disk, and holds for the next record.
    store.set_capacity(2);
    assert_eq!(store.len_for_test(), 2, "pruned before any record");
    let mut served = 0;
    for marker in 1..=3u8 {
        served += usize::from(store.lookup([marker; 20]).await.is_some());
    }
    assert_eq!(served, 2);
    store.settled().await;
    let bytes = std::fs::read(dir.join(FILE)).unwrap();
    assert_eq!(parse(&bytes, unix_now()).unwrap().len(), 2);
    store.set_capacity(1);
    store.record([4; 20], &info(4));
    store.settled().await;
    assert_eq!(store.len_for_test(), 1);
    assert_eq!(store.lookup([4; 20]).await.unwrap().0, info(4));
    let bytes = std::fs::read(dir.join(FILE)).unwrap();
    assert_eq!(parse(&bytes, unix_now()).unwrap().len(), 1);

    // Disabled: nothing is served or written, and the held entry waits for a resize.
    store.set_capacity(0);
    assert!(!store.is_enabled());
    assert!(store.lookup([4; 20]).await.is_none());
    store.note_catalog_outage(store.outage_epoch());
    assert_eq!(store.catalog_outage(), Remembered::No);
    store.set_capacity(MAX_ENTRIES + 1);
    assert!(store.is_enabled());
    assert_eq!(store.lookup([4; 20]).await.unwrap().0, info(4));

    // A fresh result while disabled evicts the held one: it can never be served later.
    store.set_capacity(0);
    store.record([4; 20], &info(5));
    store.set_capacity(1);
    assert!(store.lookup([4; 20]).await.is_none());
    store.settled().await;
}

/// A bound lowered before the first use also covers the rows already on disk.
#[cfg(unix)]
#[tokio::test]
async fn a_lower_bound_prunes_a_file_not_loaded_yet() {
    let dir = temp_dir();
    let store = DescriptorFallback::new(&dir, 3);
    for marker in 1..=3u8 {
        store.record([marker; 20], &info(marker));
    }
    store.settled().await;
    drop(store);
    let saved = || {
        parse(&std::fs::read(dir.join(FILE)).unwrap(), unix_now())
            .unwrap()
            .len()
    };
    assert_eq!(saved(), 3);

    let store = DescriptorFallback::new(&dir, 3);
    store.set_capacity(1);
    store.settled().await;
    assert_eq!((store.len_for_test(), saved()), (1, 1));
}

/// Disabling keeps what the store holds, even with a write still to run, and forgets the
/// catalog outage; enabling it with a lower bound prunes to that bound.
#[cfg(unix)]
#[tokio::test]
async fn disabling_keeps_the_entries_and_forgets_the_outage() {
    let dir = temp_dir();
    let store = DescriptorFallback::new(&dir, 4);
    for marker in 1..=3u8 {
        store.record([marker; 20], &info(marker));
    }
    let stale = store.outage_epoch();
    store.note_catalog_outage(store.outage_epoch());
    assert_eq!(store.catalog_outage(), Remembered::Outage);
    store.set_capacity(0);
    store.settled().await;
    assert_eq!(store.len_for_test(), 3);

    store.set_capacity(2);
    assert_eq!(store.len_for_test(), 2);
    assert_eq!(store.catalog_outage(), Remembered::No);
    store.note_catalog_outage(stale);
    assert_eq!(
        store.catalog_outage(),
        Remembered::No,
        "a lookup from before the store was disabled cannot bring the outage back"
    );
    store.settled().await;
    let bytes = std::fs::read(dir.join(FILE)).unwrap();
    assert_eq!(parse(&bytes, unix_now()).unwrap().len(), 2);
}

/// An eviction deferred while the store was disabled reaches the disk when it is enabled again,
/// even at the same size: a restart never brings the evicted row back.
#[cfg(unix)]
#[tokio::test]
async fn enabling_writes_the_evictions_a_disabled_store_deferred() {
    let dir = temp_dir();
    let store = DescriptorFallback::new(&dir, 4);
    for marker in 1..=2u8 {
        store.record([marker; 20], &info(marker));
    }
    store.settled().await;
    let saved = || parse(&std::fs::read(dir.join(FILE)).unwrap(), unix_now()).unwrap();

    store.set_capacity(0);
    store.forget([1; 20]);
    store.settled().await;
    assert_eq!(saved().len(), 2, "a disabled store writes nothing");
    store.set_capacity(4);
    store.settled().await;
    assert_eq!(saved().into_keys().collect::<Vec<_>>(), [[2; 20]]);

    // Also one deferred before the file was ever loaded.
    drop(store);
    let store = DescriptorFallback::new(&dir, 0);
    store.forget([2; 20]);
    store.set_capacity(4);
    store.settled().await;
    assert!(saved().is_empty());
}

/// A store disabled while a lookup loads the file serves nothing to that lookup, and keeps what
/// the load found for a later resize.
#[cfg(unix)]
#[tokio::test]
async fn disabling_during_the_first_load_serves_nothing() {
    use futures::FutureExt;
    let dir = temp_dir();
    let store = DescriptorFallback::new(&dir, 4);
    store.record(KEY, &info(1));
    store.settled().await;
    drop(store);

    let store = DescriptorFallback::new(&dir, 4);
    let mut lookup = Box::pin(store.lookup(KEY));
    {
        // The load waits for this lock.
        let _io = store.0.as_ref().unwrap().io.lock().unwrap();
        assert!((&mut lookup).now_or_never().is_none());
        store.set_capacity(0);
    }
    assert!(lookup.await.is_none());
    store.settled().await;
    assert_eq!(store.len_for_test(), 1);
    store.set_capacity(4);
    assert!(store.lookup(KEY).await.is_some());
}

/// A store disabled while a lookup reopens the file keeps the write it owes until it is enabled
/// again.
#[cfg(unix)]
#[tokio::test]
async fn disabling_during_a_load_defers_the_write_it_owes() {
    use futures::FutureExt;
    let dir = temp_dir();
    let store = DescriptorFallback::new(&dir, 4);
    for marker in 1..=2u8 {
        store.record([marker; 20], &info(marker));
    }
    store.settled().await;
    drop(store);
    let saved = || parse(&std::fs::read(dir.join(FILE)).unwrap(), unix_now()).unwrap();

    // The eviction is owed before the file is loaded; nothing writes it while disabled.
    let store = DescriptorFallback::new(&dir, 0);
    store.forget([1; 20]);
    let inner = store.0.as_ref().unwrap();
    inner.capacity.store(4, Ordering::Relaxed);
    let mut lookup = Box::pin(store.lookup([2; 20]));
    {
        // The load waits for this lock.
        let _io = inner.io.lock().unwrap();
        assert!((&mut lookup).now_or_never().is_none());
        store.set_capacity(0);
    }
    assert!(lookup.await.is_none());
    store.settled().await;
    assert_eq!(saved().len(), 2, "a disabled store writes nothing");
    store.set_capacity(4);
    store.settled().await;
    assert_eq!(saved().into_keys().collect::<Vec<_>>(), [[2; 20]]);
}

/// A task handed to a store that was just disabled still runs: a start waits for its answer.
#[tokio::test]
async fn a_disabled_store_still_runs_a_task() {
    let store = DescriptorFallback::new(&temp_dir(), 4);
    store.set_capacity(0);
    let (reply, received) = tokio::sync::oneshot::channel();
    store.spawn_task(Box::pin(async move {
        let _ = reply.send(());
    }));
    received.await.expect("the task ran");
    store.settled().await;
}

#[tokio::test]
async fn unrestorable_descriptors_are_never_stored() {
    let dir = temp_dir();
    let store = DescriptorFallback::new(&dir, 8);
    let mut unpublished = info(7);
    unpublished.protection = None;
    let mut protected = info(7);
    protected.protection = Some(Protection::Protected);
    let mut geometry = info(7);
    geometry.chunk_length = 2;
    let mut oversized = info(7);
    oversized.trackers = vec!["udp://tracker.invalid:80".repeat(10); MAX_LIST_ITEMS];
    let mut empty_title = info(7);
    empty_title.metadata.title = Some(String::new());
    for info in [unpublished, protected, geometry, oversized, empty_title] {
        store.record(KEY, &info);
    }
    store.settled().await;
    assert_eq!(store.len_for_test(), 0);
    // Each one evicts whatever the disk held for the id, so the file may exist, but empty.
    if let Ok(bytes) = std::fs::read(dir.join(FILE)) {
        assert!(parse(&bytes, unix_now()).unwrap().is_empty());
    }
    drop(store);
}

#[cfg(unix)]
#[tokio::test]
async fn corrupt_or_unsafe_files_are_ignored_and_corrupt_ones_replaced() {
    let dir = temp_dir();
    let store = DescriptorFallback::new(&dir, 8);
    store.lookup(KEY).await; // creates the private directory
    drop(store);
    private_file(&dir.join(FILE), b"OUTPACE-DESCRIPTORS-1\nnot a row\n");
    let store = DescriptorFallback::new(&dir, 8);
    assert!(store.lookup(KEY).await.is_none());
    store.record(KEY, &info(7));
    store.settled().await;
    drop(store);
    let bytes = std::fs::read(dir.join(FILE)).unwrap();
    assert_eq!(parse(&bytes, unix_now()).unwrap().len(), 1);

    // A world-readable file, or a symlink in its place, is never trusted or replaced.
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(dir.join(FILE), std::fs::Permissions::from_mode(0o644)).unwrap();
    let store = DescriptorFallback::new(&dir, 8);
    assert!(store.lookup(KEY).await.is_none());
    store.record([2; 20], &info(2));
    store.settled().await;
    drop(store);
    assert_eq!(std::fs::read(dir.join(FILE)).unwrap(), bytes);

    let outside = dir.with_extension("outside");
    private_file(&outside, &bytes);
    std::fs::remove_file(dir.join(FILE)).unwrap();
    std::os::unix::fs::symlink(&outside, dir.join(FILE)).unwrap();
    let store = DescriptorFallback::new(&dir, 8);
    assert!(store.lookup(KEY).await.is_none());
    store.record([2; 20], &info(2));
    store.settled().await;
    drop(store);
    assert_eq!(std::fs::read(&outside).unwrap(), bytes);
    let _ = std::fs::remove_file(outside);
}

#[tokio::test]
async fn catalog_outage_is_shared_by_every_id_and_cleared_by_an_answer() {
    let dir = temp_dir();
    let store = DescriptorFallback::new(&dir, 8);
    assert_eq!(store.catalog_outage(), Remembered::No);
    store.note_catalog_outage(store.outage_epoch());
    // Not tied to an id: a clone (another start) sees it too.
    assert_eq!(store.clone().catalog_outage(), Remembered::Outage);
    // Recording a descriptor is not itself a catalog answer.
    store.record(KEY, &info(7));
    assert_eq!(store.catalog_outage(), Remembered::Outage);
    store.note_catalog_answer();
    assert_eq!(store.catalog_outage(), Remembered::No);
    store.settled().await;
    drop(store);
}

#[cfg(unix)]
#[tokio::test]
async fn a_forget_before_load_never_erases_a_later_record() {
    let dir = temp_dir();
    let store = DescriptorFallback::new(&dir, 8);
    store.record(KEY, &info(7));
    store.settled().await;
    drop(store);
    let store = DescriptorFallback::new(&dir, 8);
    store.forget(KEY);
    store.record(KEY, &info(8));
    store.settled().await;
    assert_eq!(store.lookup(KEY).await.unwrap().0, info(8));
    drop(store);
    let store = DescriptorFallback::new(&dir, 8);
    assert_eq!(store.lookup(KEY).await.unwrap().0, info(8));
    drop(store);
}

#[cfg(unix)]
#[tokio::test]
async fn a_store_locked_by_another_process_is_reopened_and_merged_later() {
    let dir = temp_dir();
    let holder = DescriptorFallback::new(&dir, 8);
    holder.record([2; 20], &info(2));
    holder.settled().await;
    let blocked = DescriptorFallback::new(&dir, 8);
    blocked.record(KEY, &info(7));
    blocked.settled().await;
    // Kept in memory while the lock is held elsewhere.
    assert_eq!(blocked.lookup(KEY).await.unwrap().0, info(7));
    drop(holder);
    blocked.record([3; 20], &info(3));
    blocked.settled().await;
    drop(blocked);
    let store = DescriptorFallback::new(&dir, 8);
    for key in [KEY, [2; 20], [3; 20]] {
        assert!(store.lookup(key).await.is_some(), "{key:?} persisted");
    }
    drop(store);
}

#[cfg(unix)]
#[tokio::test]
async fn a_fresh_result_that_cannot_be_stored_evicts_the_superseded_one() {
    let dir = temp_dir();
    let store = DescriptorFallback::new(&dir, 8);
    store.record(KEY, &info(7));
    store.settled().await;
    let mut rotated = info(8);
    rotated.trackers = vec!["udp://tracker.invalid:80".repeat(10); MAX_LIST_ITEMS];
    store.record(KEY, &rotated);
    store.settled().await;
    assert!(store.lookup(KEY).await.is_none());
    drop(store);
    let store = DescriptorFallback::new(&dir, 8);
    assert!(store.lookup(KEY).await.is_none(), "evicted on disk too");
    drop(store);
}

#[cfg(unix)]
#[tokio::test]
async fn an_unchanged_result_retries_a_write_the_lock_blocked() {
    let dir = temp_dir();
    let holder = DescriptorFallback::new(&dir, 8);
    holder.lookup(KEY).await; // takes the lock
    let blocked = DescriptorFallback::new(&dir, 8);
    blocked.record(KEY, &info(7));
    blocked.settled().await;
    drop(holder);
    // Same descriptor again: nothing changed in memory, but the disk never saw it.
    blocked.record(KEY, &info(7));
    blocked.settled().await;
    drop(blocked);
    let store = DescriptorFallback::new(&dir, 8);
    assert_eq!(store.lookup(KEY).await.unwrap().0, info(7));
    drop(store);
}

#[cfg(unix)]
#[tokio::test]
async fn a_forget_survives_a_lock_miss_until_the_disk_reflects_it() {
    for looked_up_first in [false, true] {
        let dir = temp_dir();
        let store = DescriptorFallback::new(&dir, 8);
        store.record(KEY, &info(7));
        store.settled().await;
        drop(store);
        let holder = DescriptorFallback::new(&dir, 8);
        holder.lookup([9; 20]).await; // takes the lock
        let blocked = DescriptorFallback::new(&dir, 8);
        if looked_up_first {
            assert!(
                blocked.lookup(KEY).await.is_none(),
                "the file was not readable"
            );
        }
        blocked.forget(KEY);
        blocked.settled().await;
        drop(holder);
        blocked.record([2; 20], &info(2));
        blocked.settled().await;
        assert!(
            blocked.lookup(KEY).await.is_none(),
            "reopen must not resurrect it"
        );
        drop(blocked);
        let store = DescriptorFallback::new(&dir, 8);
        assert!(
            store.lookup(KEY).await.is_none(),
            "{looked_up_first}: evicted on disk"
        );
        assert!(store.lookup([2; 20]).await.is_some());
        drop(store);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_lookup_retries_a_store_the_lock_blocked_on_first_load() {
    let dir = temp_dir();
    let store = DescriptorFallback::new(&dir, 8);
    store.record(KEY, &info(7));
    store.settled().await;
    drop(store);
    let holder = DescriptorFallback::new(&dir, 8);
    holder.lookup([9; 20]).await; // takes the lock
    let blocked = DescriptorFallback::new(&dir, 8);
    assert!(
        blocked.lookup(KEY).await.is_none(),
        "locked out on first load"
    );
    drop(holder);
    // No record or forget in between: the lookup alone reopens the store.
    assert_eq!(blocked.lookup(KEY).await.unwrap().0, info(7));
    drop(blocked);
}

#[cfg(unix)]
#[tokio::test]
async fn a_repeated_forget_retries_the_eviction_write_it_still_owes() {
    let dir = temp_dir();
    let store = DescriptorFallback::new(&dir, 8);
    store.record(KEY, &info(7));
    store.settled().await;
    drop(store);
    let holder = DescriptorFallback::new(&dir, 8);
    holder.lookup([9; 20]).await; // takes the lock
    let blocked = DescriptorFallback::new(&dir, 8);
    blocked.forget(KEY);
    blocked.settled().await;
    drop(holder);
    // Already pending, but the disk never saw the eviction: this forget must write it.
    blocked.forget(KEY);
    blocked.settled().await;
    drop(blocked);
    let store = DescriptorFallback::new(&dir, 8);
    assert!(store.lookup(KEY).await.is_none(), "evicted on disk");
    drop(store);
}

#[cfg(unix)]
#[tokio::test]
async fn an_overflowing_eviction_set_never_restores_a_forgotten_row() {
    let dir = temp_dir();
    let store = DescriptorFallback::new(&dir, 8);
    store.record(KEY, &info(7));
    store.settled().await;
    drop(store);
    let holder = DescriptorFallback::new(&dir, 8);
    holder.lookup([9; 20]).await; // takes the lock
    let blocked = DescriptorFallback::new(&dir, 8);
    for index in 0..MAX_ENTRIES as u64 {
        let mut other = [0xee; 20];
        other[..8].copy_from_slice(&index.to_be_bytes());
        blocked.forget(other);
    }
    blocked.forget(KEY); // past the pending-eviction bound
    blocked.settled().await;
    drop(holder);
    blocked.record([2; 20], &info(2));
    blocked.settled().await;
    assert!(
        blocked.lookup(KEY).await.is_none(),
        "reopen must not resurrect it"
    );
    assert!(blocked.lookup([2; 20]).await.is_some());
    drop(blocked);
    let store = DescriptorFallback::new(&dir, 8);
    assert!(store.lookup(KEY).await.is_none(), "evicted on disk");
    drop(store);
}

#[cfg(unix)]
#[tokio::test]
async fn a_lookup_that_reopens_the_store_writes_what_it_still_owes() {
    let dir = temp_dir();
    let store = DescriptorFallback::new(&dir, 8);
    store.record(KEY, &info(7));
    store.settled().await;
    drop(store);
    let holder = DescriptorFallback::new(&dir, 8);
    holder.lookup([9; 20]).await; // takes the lock
    let blocked = DescriptorFallback::new(&dir, 8);
    blocked.forget(KEY);
    blocked.record([2; 20], &info(2));
    blocked.settled().await;
    drop(holder);
    // An outage lookup reopens the store: the eviction and the record must reach the disk.
    assert!(blocked.lookup(KEY).await.is_none());
    blocked.settled().await;
    drop(blocked);
    let store = DescriptorFallback::new(&dir, 8);
    assert!(store.lookup(KEY).await.is_none(), "evicted on disk");
    assert!(store.lookup([2; 20]).await.is_some(), "recorded on disk");
    drop(store);
}

#[tokio::test]
async fn a_cancelled_cold_lookup_still_settles() {
    let dir = temp_dir();
    let store = DescriptorFallback::new(&dir, 8);
    // Polled once, which starts the blocking load, then dropped.
    let _ = tokio::time::timeout(Duration::ZERO, store.lookup(KEY)).await;
    store.settled().await;
    drop(store);
}

#[cfg(unix)]
#[tokio::test]
// Deliberate: the I/O lock stalls the blocking loader, not this task, so the lookup can be
// cancelled mid-load deterministically.
#[allow(clippy::await_holding_lock)]
async fn a_cancelled_reopening_lookup_still_writes_what_it_owes() {
    let dir = temp_dir();
    let store = DescriptorFallback::new(&dir, 8);
    store.record(KEY, &info(7));
    store.settled().await;
    drop(store);
    let holder = DescriptorFallback::new(&dir, 8);
    holder.lookup([9; 20]).await; // takes the lock
    let blocked = DescriptorFallback::new(&dir, 8);
    blocked.forget(KEY);
    blocked.settled().await;
    drop(holder);
    // The reopening lookup is dropped while its load waits on the store's I/O lock; the load
    // then runs to the end without it.
    {
        let io = blocked.0.as_ref().unwrap().io.lock().unwrap();
        let cancelled = tokio::time::timeout(Duration::from_millis(50), blocked.lookup(KEY)).await;
        assert!(cancelled.is_err(), "the lookup must be cancelled mid-load");
        drop(io);
    }
    blocked.settled().await;
    drop(blocked);
    let store = DescriptorFallback::new(&dir, 8);
    assert!(store.lookup(KEY).await.is_none(), "evicted on disk");
    drop(store);
}

#[test]
fn kept_transports_live_in_their_own_file_and_leave_the_descriptors_file_unchanged() {
    let (transport, _) = crate::ace_provider::test_support::synthetic_live_transport(1_048_576);
    let signed = ace_swarm::resolve::stream_info_from_transport(&transport).unwrap();
    let time = unix_now();
    let with = Stored {
        at: time,
        info: signed.clone(),
        transport: Some(transport.clone().into()),
    };
    let without = Stored {
        transport: None,
        ..with.clone()
    };
    // Byte-compatible with versions that predate kept transports: the same ten-field rows
    // under the same header, which those versions parse as a whole.
    let entries = HashMap::from([(KEY, with.clone())]);
    let plain = HashMap::from([(KEY, without)]);
    assert_eq!(encode(&entries), encode(&plain));
    assert_eq!(encode_row(&KEY, &with).split(' ').count(), 10);
    let mut restored = parse(&encode(&entries), time).unwrap();
    assert!(restored[&KEY].transport.is_none());
    // The transports file round-trips and attaches by id; one without a row is dropped.
    let mut transports = parse_transports(&encode_transports(&entries)).unwrap();
    transports.insert([0x02; 20], Arc::from(&b"orphan"[..]));
    attach_transports(&mut restored, transports);
    assert_eq!(restored.len(), 1);
    assert_eq!(
        restored[&KEY].transport.as_deref(),
        Some(transport.as_slice())
    );
    assert_eq!(restored[&KEY].info, signed);
    assert_eq!(
        encode_transports(&plain),
        TRANSPORT_HEADER.as_bytes(),
        "no transport, no rows"
    );
}

#[test]
fn rows_with_a_pre_release_transport_field_are_still_read() {
    let (transport, _) = crate::ace_provider::test_support::synthetic_live_transport(1_048_576);
    let signed = ace_swarm::resolve::stream_info_from_transport(&transport).unwrap();
    // Loads keep it unchecked; padded so the legacy row is longer than a ten-field line may be.
    let mut transport = transport;
    transport.resize(MAX_ENTRY_BYTES / 2 + 1, 0);
    let time = unix_now();
    let other = [0x02; 20];
    let plain = encode_row(
        &other,
        &Stored {
            at: time,
            info: info(7),
            transport: None,
        },
    );
    let stored = Stored {
        at: time,
        info: signed.clone(),
        transport: None,
    };
    // Written by an earlier #630 build: the transport as an eleventh field, next to ten-field
    // rows, in a file larger than the ten-field limits allow per line.
    let legacy = format!("{} {}", encode_row(&KEY, &stored), hex::encode(&transport));
    assert!(legacy.len() > MAX_ENTRY_BYTES);
    let entries = parse(&file(&[legacy, plain]), time).unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[&KEY].info, signed);
    assert_eq!(
        entries[&KEY].transport.as_deref(),
        Some(transport.as_slice())
    );
    assert!(entries[&other].transport.is_none());
    // The next write is ten-field rows plus the transports file.
    let rewritten = encode(&entries);
    assert!(String::from_utf8(rewritten.clone())
        .unwrap()
        .lines()
        .skip(1)
        .all(|row| row.split(' ').count() == 10));
    let mut reread = parse(&rewritten, time).unwrap();
    attach_transports(
        &mut reread,
        parse_transports(&encode_transports(&entries)).unwrap(),
    );
    assert_eq!(
        reread[&KEY].transport.as_deref(),
        Some(transport.as_slice())
    );
}

#[test]
fn a_malformed_transports_file_is_rejected_as_a_whole() {
    let header = TRANSPORT_HEADER.as_bytes();
    let file = |rows: &[&str]| {
        let mut bytes = header.to_vec();
        for row in rows {
            bytes.extend_from_slice(row.as_bytes());
            bytes.push(b'\n');
        }
        bytes
    };
    let id = hex::encode(KEY);
    assert_eq!(
        parse_transports(&file(&[&format!("{id} 00ff")]))
            .unwrap()
            .len(),
        1
    );
    let huge = format!("{id} {}", "00".repeat(MAX_TRANSPORT_BYTES + 1));
    for bad in [
        b"OUTPACE-DESCRIPTORS-1\n".to_vec(),
        file(&[&format!("{id} 00ff"), &format!("{id} 00ff")]),
        file(&[&format!("{id} -")]),
        file(&[&format!("{id} ")]),
        file(&[&format!("{id}00ff")]),
        file(&[&format!("{id} 0g")]),
        file(&[&huge]),
    ] {
        assert!(parse_transports(&bad).is_err());
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_saved_transport_survives_a_restart_and_a_downgrade_keeps_the_descriptors() {
    let (transport, _) = crate::ace_provider::test_support::synthetic_live_transport(1_048_576);
    let signed = ace_swarm::resolve::stream_info_from_transport(&transport).unwrap();
    let key = [0x5d; 20];
    let dir = temp_dir();
    let store = DescriptorFallback::new(&dir, 8);
    note_catalog_transport(key, &transport);
    store.record(key, &signed);
    store.settled().await;
    drop(store);
    let exported = read_for_export(&dir).unwrap();
    assert_eq!(exported.rows.len(), 1);
    assert_eq!(&*exported.rows[0].transport, transport.as_slice());
    // An older version reads only the descriptors file; it holds no transport bytes.
    let descriptors = std::fs::read(dir.join(FILE)).unwrap();
    assert!(parse(&descriptors, unix_now()).unwrap().contains_key(&key));
    assert!(!String::from_utf8(descriptors)
        .unwrap()
        .contains(&hex::encode(&transport[..32])));
    // A corrupt transports file costs only the transports.
    private_file(&dir.join(TRANSPORT_FILE), b"junk");
    let store = DescriptorFallback::new(&dir, 8);
    assert_eq!(store.lookup(key).await.unwrap().0, signed);
    drop(store);
    let exported = read_for_export(&dir).unwrap();
    assert_eq!((exported.rows.len(), exported.without_transport), (0, 1));
}

#[test]
fn only_a_noted_transport_that_decodes_to_the_recorded_descriptor_is_kept() {
    let (transport, _) = crate::ace_provider::test_support::synthetic_live_transport(1_048_576);
    let key = [0x5a; 20];
    let signed = ace_swarm::resolve::stream_info_from_transport(&transport).unwrap();
    note_catalog_transport(key, &transport);
    assert!(catalog_transport(&key, &signed).is_some());
    assert!(
        catalog_transport(&key, &info(7)).is_none(),
        "another descriptor"
    );
    assert!(
        catalog_transport(&[0x5b; 20], &signed).is_none(),
        "another id"
    );
    note_catalog_transport([0x5c; 20], &vec![0; MAX_TRANSPORT_BYTES + 1]);
    assert!(RECENT_TRANSPORTS
        .lock()
        .unwrap()
        .iter()
        .all(|(seen, _)| *seen != [0x5c; 20]));
}

/// The healthy-path cost of keeping the catalog transport: `record()` of a fresh catalog answer
/// with and without a noted transport, and bytes per row. Bounded, local, release mode:
/// `cargo test --release -p ace-engine --lib record_transport_measurement -- --ignored --nocapture`
#[test]
#[ignore]
fn record_transport_measurement() {
    const RUNS: u32 = 2000;
    let (transport, _) = crate::ace_provider::test_support::synthetic_live_transport(1_048_576);
    let signed = ace_swarm::resolve::stream_info_from_transport(&transport).unwrap();
    // In memory only (an empty directory disables disk), so only `record()` itself is timed.
    let measure = |note: bool| {
        let mut total = Duration::ZERO;
        for run in 0..RUNS {
            let store = DescriptorFallback(Some(Arc::new(Inner {
                path: PathBuf::from("/nonexistent/outpace-measure"),
                capacity: AtomicUsize::new(8),
                state: Mutex::default(),
                io: Mutex::new(Io::Unavailable(Instant::now())),
                outage: DownMemory::default(),
                tasks: Arc::default(),
            })));
            let key = (run as u64).to_be_bytes().repeat(3)[..20]
                .try_into()
                .unwrap();
            if note {
                note_catalog_transport(key, &transport);
            }
            let began = Instant::now();
            store.record(key, &signed);
            total += began.elapsed();
        }
        total / RUNS
    };
    let without = measure(false);
    let with = measure(true);
    eprintln!(
        "record(): without transport {without:?}, with transport {with:?}; transports file +{} B per entry; in memory +{} B per entry",
        40 + 1 + 2 * transport.len() + 1,
        transport.len()
    );
}
