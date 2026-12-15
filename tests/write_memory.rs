//! What a write holds in memory beyond the value it is given: the encoded
//! record, in a buffer up to twice its size, and the log's copy of the bytes
//! it hasn't synced yet. So up to three times the value, and not a fourth.

use chronicle::{
    RecordInput, StateOperation, StateRegistration, StateStrategy, Store, StoreConfig,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use tempfile::TempDir;

struct Counting;

thread_local! {
    static LIVE: Cell<isize> = const { Cell::new(0) };
    static PEAK: Cell<isize> = const { Cell::new(0) };
}

fn count(change: isize) {
    let _ = LIVE.try_with(|live| {
        live.set(live.get() + change);
        let _ = PEAK.try_with(|peak| peak.set(peak.get().max(live.get())));
    });
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(layout.size() as isize);
        System.alloc(layout)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        count(-(layout.size() as isize));
        System.dealloc(ptr, layout)
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count(new_size as isize - layout.size() as isize);
        System.realloc(ptr, layout, new_size)
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// The most this thread held during `op` beyond what it held before.
fn peak_of<T>(op: impl FnOnce() -> T) -> (T, usize) {
    LIVE.with(|live| live.set(0));
    PEAK.with(|peak| peak.set(0));
    let result = op();
    (result, PEAK.with(|peak| peak.get()) as usize)
}

fn store_with(strategy: StateStrategy) -> (TempDir, Store) {
    let dir = TempDir::new().unwrap();
    let store = Store::create(StoreConfig {
        path: dir.path().join("store"),
        blob_cache_size: 10,
        create_if_missing: true,
    })
    .unwrap();
    store
        .register_state(StateRegistration {
            id: "items".to_string(),
            strategy,
            initial_value: None,
        })
        .unwrap();
    store.sync().unwrap();
    (dir, store)
}

fn array_of(items: usize) -> Vec<u8> {
    serde_json::to_vec(&vec![serde_json::json!({ "a": 1 }); items]).unwrap()
}

#[test]
fn a_whole_value_is_not_copied_for_subscribers_nobody_has() {
    let (_dir, store) = store_with(StateStrategy::Snapshot);
    let value = array_of(200_000);
    let size = value.len();
    let (record, peak) = peak_of(|| store.update_state("items", StateOperation::Set(value)));
    record.unwrap();
    println!("set of {size} bytes: peak {peak} bytes");
    assert!(peak < size * 7 / 2, "a set of {size} bytes held {peak} more");
}

#[test]
fn a_snapshot_is_counted_without_a_tree_of_its_values() {
    let (_dir, store) = store_with(StateStrategy::AppendLog {
        delta_snapshot_every: 50,
        full_snapshot_every: 10,
    });
    let value = array_of(200_000);
    let size = value.len();
    let (record, peak) = peak_of(|| store.update_state("items", StateOperation::Snapshot(value)));
    record.unwrap();
    println!("snapshot of {size} bytes: peak {peak} bytes");
    assert_eq!(store.get_state_len("items").unwrap(), Some(200_000));
    assert!(peak < size * 7 / 2, "a snapshot of {size} bytes held {peak} more");
}

#[test]
fn an_appended_record_is_not_parsed_for_subscribers_nobody_has() {
    let (_dir, store) = store_with(StateStrategy::Snapshot);
    let payload = serde_json::to_vec(&vec![serde_json::json!([]); 1_300]).unwrap();
    let size = payload.len();
    let (record, peak) = peak_of(|| store.append(RecordInput::raw("note", payload)));
    record.unwrap();
    println!("record of {size} bytes: peak {peak} bytes");
    assert!(peak < size * 4, "a record of {size} bytes held {peak} more");
}
