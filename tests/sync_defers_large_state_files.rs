//! A sync of a store whose state files are large leaves them until the log
//! has grown by about their size. A resident's host rewrote 147 MB of them
//! every few seconds, for a few KB of new messages.
//!
//! These tests pin what that may never cost: an update a sync returned for,
//! or an index entry of it, missing after a crash.

use chronicle::{
    FieldIndexKind, RecordInput, StateOperation, StateRegistration, StateStrategy, Store,
    StoreConfig,
};
use serde_json::json;
use std::fs;
use std::path::Path;
use tempfile::TempDir;

/// Enough indexed items that the state files pass 1 MiB together.
const ITEMS: usize = 40_000;

fn config(path: &Path) -> StoreConfig {
    StoreConfig {
        path: path.to_path_buf(),
        blob_cache_size: 100,
        create_if_missing: true,
    }
}

fn item(i: usize, channel: &str) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "timestamp": i as f64,
        "metadata": {"channelId": channel},
    }))
    .unwrap()
}

/// A store with large state files, saved by a first sync.
fn large_store(path: &Path) -> Store {
    let store = Store::create(config(path)).unwrap();
    store
        .register_state(StateRegistration {
            id: "messages".to_string(),
            strategy: StateStrategy::AppendLog {
                delta_snapshot_every: 50,
                full_snapshot_every: 1000,
            },
            initial_value: None,
        })
        .unwrap();
    store
        .append_many_to_state(
            "messages",
            (0..ITEMS).map(|i| item(i, &format!("channel-{}", i % 7))).collect(),
        )
        .unwrap();
    store
        .register_state_field_index("messages", "/timestamp", FieldIndexKind::Number)
        .unwrap();
    store
        .register_state_field_index("messages", "/metadata/channelId", FieldIndexKind::String)
        .unwrap();
    store.sync().unwrap();
    let size = state_files(path).iter().map(Vec::len).sum::<usize>();
    assert!(size >= 1 << 20, "the state files hold {size} bytes, too few to defer");
    store
}

fn append(store: &Store, i: usize) {
    store
        .update_state("messages", StateOperation::Append(item(i, "late")))
        .unwrap();
}

fn state_files(path: &Path) -> [Vec<u8>; 2] {
    ["state.bin", "state-indexes.bin"].map(|file| fs::read(path.join(file)).unwrap())
}

/// The store's files as a crash now would leave them.
fn crash(from: &Path, to: &Path) -> Store {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
        }
    }
    Store::open(config(to)).unwrap()
}

fn late(store: &Store) -> Vec<u32> {
    store
        .query_state_index_eq("messages", "/metadata/channelId", "late", None, None)
        .expect("the index is there without registering it again")
}

#[test]
fn syncs_after_small_appends_leave_large_state_files_and_a_crash_loses_nothing() {
    let dir = TempDir::new().unwrap();
    let live = dir.path().join("store");
    let store = large_store(&live);
    let saved = state_files(&live);
    let encodes = store.checkpoint_encode_count();

    for k in 0..30 {
        append(&store, ITEMS + k);
        store.sync().unwrap();
    }
    store
        .update_state("messages", StateOperation::Redact { start: 0, end: 1 })
        .unwrap();
    store.sync().unwrap();
    assert_eq!(store.checkpoint_encode_count(), encodes);
    assert_eq!(state_files(&live), saved);

    let crashed = crash(&live, &dir.path().join("crashed"));
    assert_eq!(crashed.get_state_len("messages").unwrap(), Some(ITEMS + 29));
    assert_eq!(crashed.get_state("messages").unwrap(), store.get_state("messages").unwrap());
    assert_eq!(late(&crashed), late(&store));
    assert_eq!(late(&crashed).len(), 30);
}

#[test]
fn a_sync_saves_large_state_files_once_the_log_has_grown_by_their_size() {
    let dir = TempDir::new().unwrap();
    let live = dir.path().join("store");
    let store = large_store(&live);
    let encodes = store.checkpoint_encode_count();
    append(&store, ITEMS);
    store.sync().unwrap();
    assert_eq!(store.checkpoint_encode_count(), encodes);

    let size = state_files(&live).iter().map(Vec::len).sum::<usize>();
    store.append(RecordInput::raw("filler", vec![7u8; size])).unwrap();
    store.sync().unwrap();
    assert!(store.checkpoint_encode_count() > encodes);

    // The next small append waits again.
    let encodes = store.checkpoint_encode_count();
    append(&store, ITEMS + 1);
    store.sync().unwrap();
    assert_eq!(store.checkpoint_encode_count(), encodes);
}

#[test]
fn a_checkpoint_and_a_close_save_large_state_files() {
    let dir = TempDir::new().unwrap();
    let live = dir.path().join("store");
    let store = large_store(&live);
    let first = state_files(&live);
    append(&store, ITEMS);
    store.checkpoint().unwrap();
    let second = state_files(&live);
    assert_ne!(first[0], second[0]);
    assert_ne!(first[1], second[1]);

    append(&store, ITEMS + 1);
    store.sync().unwrap();
    assert_eq!(state_files(&live), second);
    drop(store);
    assert_ne!(state_files(&live)[0], second[0]);
    assert_eq!(late(&Store::open(config(&live)).unwrap()).len(), 2);
}

#[test]
fn a_new_field_index_or_branch_is_saved_with_large_state_files_waiting() {
    let dir = TempDir::new().unwrap();
    let live = dir.path().join("store");
    let store = large_store(&live);
    append(&store, ITEMS);
    store.sync().unwrap();

    store
        .register_state_field_index("messages", "/missing", FieldIndexKind::String)
        .unwrap();
    store.sync().unwrap();
    let crashed = crash(&live, &dir.path().join("after-index"));
    assert!(crashed
        .query_state_index_eq("messages", "/missing", "none", None, None)
        .is_some());

    append(&store, ITEMS + 1);
    store.sync().unwrap();
    let side = store.create_branch("side", None).unwrap();
    append(&store, ITEMS + 2);
    store.sync().unwrap();
    let crashed = crash(&live, &dir.path().join("after-branch"));
    let side = crashed.get_branch("side").map(|branch| branch.id).unwrap_or(side.id);
    let on_side: Vec<serde_json::Value> =
        serde_json::from_slice(&crashed.get_state_on(side, "messages").unwrap().unwrap()).unwrap();
    assert_eq!(on_side.len(), ITEMS + 2);
    assert_eq!(crashed.get_state_len("messages").unwrap(), Some(ITEMS + 3));
}
