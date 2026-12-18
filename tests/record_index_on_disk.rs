//! An open skips the part of the log that `records.idx` covers. Whatever
//! happens to that file, a store answers as it would without it, and damage
//! to an old record is an error where the record is read.

use chronicle::{RecordId, RecordInput, Sequence, StateOperation, StateRegistration, StateStrategy, Store, StoreConfig, StoreError};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::fs;
use std::path::Path;
use tempfile::TempDir;

thread_local! {
    /// The largest piece of memory this thread has asked for at once.
    static LARGEST: Cell<usize> = const { Cell::new(0) };
}

struct Measured;

unsafe impl GlobalAlloc for Measured {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LARGEST.with(|largest| largest.set(largest.get().max(layout.size())));
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        unsafe { System.dealloc(at, layout) }
    }
}

#[global_allocator]
static MEASURED: Measured = Measured;

fn config(path: &Path) -> StoreConfig {
    StoreConfig { path: path.to_path_buf(), blob_cache_size: 10, create_if_missing: true }
}

fn open(path: &Path) -> Store {
    Store::open_or_create(config(path)).unwrap()
}

/// More log than a closing store leaves to the next open's scan.
fn fill(store: &Store, records: usize) {
    if store.current_branch().head == Sequence(0) {
        store
            .register_state(StateRegistration {
                id: "items".into(),
                strategy: StateStrategy::AppendLog { delta_snapshot_every: 10, full_snapshot_every: 5 },
                initial_value: None,
            })
            .unwrap();
    }
    for n in 0..records {
        store.append(RecordInput::raw("message", format!("message {n} {}", "x".repeat(20_000)).into_bytes())).unwrap();
        store.update_state("items", StateOperation::Append(format!("{n}").into_bytes())).unwrap();
    }
}

/// What a store answers through the record index.
fn answers(store: &Store) -> (u64, Vec<RecordId>, Vec<(RecordId, Sequence)>, Option<Vec<u8>>) {
    let range = store.query_range(Some(Sequence(5)), None, 1000, true, None).unwrap();
    (
        store.stats().unwrap().record_count,
        store.get_records_by_type("message"),
        range.into_iter().map(|record| (record.id, record.sequence)).collect(),
        store.get_state("items").unwrap(),
    )
}

fn copy(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() && entry.file_name() != "LOCK" {
            fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
        }
    }
}

#[test]
fn a_store_answers_the_same_with_without_or_with_a_damaged_index() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("store");
    fill(&open(&path), 100);
    let index = path.join("records.idx");
    let saved = fs::read(&index).expect("a closed store of this size has saved its index");
    let store = open(&path);
    let expected = answers(&store);
    assert_eq!(store.stats().unwrap().index_size_bytes, saved.len() as u64);
    drop(store);

    fs::remove_file(&index).unwrap();
    let store = open(&path);
    assert_eq!((answers(&store), store.stats().unwrap().log_checked_from), (expected.clone(), 0));
    drop(store);
    assert!(index.exists(), "a store without the file writes it again");

    for damaged in [Vec::new(), b"not an index".to_vec(), saved[..saved.len() / 2].to_vec(), {
        let mut flipped = saved.clone();
        flipped[saved.len() / 2] ^= 1;
        flipped
    }] {
        fs::write(&index, damaged).unwrap();
        assert_eq!(answers(&open(&path)), expected);
    }
}

#[test]
fn a_crash_after_the_index_was_saved_loses_nothing() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("store");
    fill(&open(&path), 100);

    // Records past the index and past the last checkpoint, then no close.
    let store = open(&path);
    fill(&store, 7);
    let expected = answers(&store);
    let crashed = dir.path().join("crashed");
    copy(&path, &crashed);
    drop(store);
    assert_eq!(answers(&open(&crashed)), expected);

    // The same with a torn last record.
    let torn = dir.path().join("torn");
    copy(&crashed, &torn);
    let log = torn.join("records.log");
    let whole = open(&torn).append(RecordInput::raw("message", vec![1; 500])).unwrap().id;
    let len = fs::metadata(&log).unwrap().len();
    fs::OpenOptions::new().write(true).open(&log).unwrap().set_len(len - 9).unwrap();
    let store = open(&torn);
    assert_eq!(store.recovery().expect("the open cuts the torn record").valid_records, expected.0);
    assert_eq!(answers(&store), expected);
    assert_eq!(store.append(RecordInput::raw("message", vec![2])).unwrap().id, whole);
}

#[test]
fn an_index_beside_an_older_copy_of_the_log_is_not_believed() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("store");
    fill(&open(&path), 60);
    let older = dir.path().join("older");
    copy(&path, &older);
    let expected = answers(&open(&older));
    fill(&open(&path), 60);
    // Restoring the older files leaves the newer index in place.
    let newer_index = fs::read(path.join("records.idx")).unwrap();
    fs::write(older.join("records.idx"), newer_index).unwrap();
    assert_eq!(answers(&open(&older)), expected);
}

/// A read takes in no more than the longest record, which can be a new one.
#[test]
fn a_record_longer_than_all_the_saved_ones_can_be_read() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("store");
    fill(&open(&path), 100);
    let saved = fs::metadata(path.join("records.log")).unwrap().len();

    let long = vec![7; 100_000];
    let store = open(&path);
    let id = store.append(RecordInput::raw("message", long.clone())).unwrap().id;
    // Until the sync, a read takes the record from memory.
    store.sync().unwrap();
    assert_eq!(store.get_record(id).unwrap().unwrap().payload, long);
    drop(store);

    // It is too short for a save at close, so this open finds it in the log.
    let store = open(&path);
    assert!((1..=saved).contains(&store.stats().unwrap().log_checked_from));
    assert_eq!(store.get_record(id).unwrap().unwrap().payload, long);
}

#[test]
fn damage_to_an_old_record_is_an_error_where_it_is_read() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("store");
    let store = open(&path);
    fill(&store, 100);
    let ids = store.get_records_by_type("message");
    drop(store);

    let log = path.join("records.log");
    let whole = fs::read(&log).unwrap();
    let payload = whole.windows(10).position(|window| window == b"message 5 ").unwrap();
    let open_with_flipped = |at: usize| {
        let mut bytes = whole.clone();
        bytes[at] ^= 1;
        fs::write(&log, bytes).unwrap();
        open(&path)
    };

    let store = open_with_flipped(payload + 50);
    assert!(matches!(store.get_record(ids[5]), Err(StoreError::ChecksumMismatch { offset: Some(_), .. })));
    assert!(store.get_records(&ids).is_err());
    assert!(store.query_range(None, None, 1000, false, None).is_err());
    assert_eq!(store.get_record(ids[6]).unwrap().unwrap().id, ids[6]);
    drop(store);

    // 65,536 more in its length, which ends just before the payload.
    let store = open_with_flipped(payload - 2);
    let refused = store.get_record(ids[5]);
    assert!(matches!(&refused, Err(StoreError::InvalidFormat(text)) if text.contains("at offset")), "{refused:?}");
    drop(store);

    // The checksum covers the payload only. The record starts 52 bytes
    // before it, with its ID at byte 6, its sequence at 14, its branch at 22.
    let store = open_with_flipped(payload - 52 + 6);
    assert!(matches!(store.get_record(ids[5]), Err(StoreError::Corruption(_))));
    assert!(matches!(store.get_records(&ids), Err(StoreError::Corruption(_))));
    drop(store);
    for field in [14, 22] {
        let store = open_with_flipped(payload - 52 + field);
        let range = store.query_range(None, None, 1000, false, None);
        assert!(matches!(range, Err(StoreError::Corruption(_))), "byte {field}");
    }

    // Without the index an open reads that record, and refuses the store.
    drop(open_with_flipped(payload + 50));
    fs::remove_file(path.join("records.idx")).unwrap();
    assert!(matches!(Store::open(config(&path)), Err(StoreError::Corruption(_))));
}

/// The open reads the last record its saved index covers, whose length may be
/// damaged like any other.
#[test]
fn an_open_takes_no_memory_for_a_damaged_length() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("store");
    let store = open(&path);
    fill(&store, 100);
    store.append(RecordInput::raw("message", b"the last one".to_vec())).unwrap();
    drop(store);

    let log = path.join("records.log");
    let mut bytes = fs::read(&log).unwrap();
    let payload = bytes.windows(12).position(|window| window == b"the last one").unwrap();
    // 64 MiB more in its length, and as much log after it.
    bytes[payload - 1] ^= 4;
    fs::write(&log, &bytes).unwrap();
    fs::OpenOptions::new().write(true).open(&log).unwrap().set_len(80 << 20).unwrap();

    LARGEST.set(0);
    let recovered = open(&path).recovery().map(|recovery| recovery.truncated_at);
    assert_eq!(recovered, Some(payload as u64 - 52), "the damaged record is the log's torn tail");
    assert!(LARGEST.get() < 32 << 20, "the open asked for {} bytes at once", LARGEST.get());
}
