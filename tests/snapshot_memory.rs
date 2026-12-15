//! Writing a whole value takes a few times its size in memory, however many
//! items it holds.

use chronicle::{StateOperation, StateRegistration, StateStrategy, Store, StoreConfig};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use tempfile::TempDir;

struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every call goes to the system allocator unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        PEAK.fetch_max(LIVE.fetch_add(layout.size(), Relaxed) + layout.size(), Relaxed);
        System.alloc(layout)
    }
    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        System.dealloc(at, layout)
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

#[test]
fn a_full_snapshot_is_written_without_building_its_items() {
    const ITEMS: usize = 1_000_000;
    let dir = TempDir::new().unwrap();
    let config = StoreConfig { path: dir.path().join("store"), blob_cache_size: 10, create_if_missing: true };
    let store = Store::create(config).unwrap();
    store
        .register_state(StateRegistration {
            id: "s".into(),
            strategy: StateStrategy::AppendLog { delta_snapshot_every: 100, full_snapshot_every: 10 },
            initial_value: None,
        })
        .unwrap();
    let value = format!("[{}7]", "7,".repeat(ITEMS - 1)).into_bytes();
    let size = value.len();
    let before = LIVE.load(Relaxed);
    PEAK.store(before, Relaxed);
    store.update_state("s", StateOperation::Snapshot(value)).unwrap();
    let peak = PEAK.load(Relaxed) - before;
    assert!(peak < 6 * size, "a peak of {peak} bytes to write {size}");
    assert_eq!(store.get_state_len("s").unwrap(), Some(ITEMS));
}
