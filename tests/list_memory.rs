//! A list that was read costs a store memory by its length, not by its size.

use chronicle::{FieldIndexKind, StateRegistration, StateStrategy, Store, StoreConfig};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use tempfile::TempDir;

struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every call goes to the system allocator unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE.fetch_add(layout.size(), Relaxed);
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
fn reading_a_large_list_keeps_no_copy_of_it() {
    const ITEMS: usize = 4000;
    const BODY: usize = 8 << 10;
    let dir = TempDir::new().unwrap();
    let config = StoreConfig { path: dir.path().join("store"), blob_cache_size: 10, create_if_missing: true };
    {
        let store = Store::create(config.clone()).unwrap();
        store.set_auto_snapshot(false);
        store
            .register_state(StateRegistration {
                id: "messages".into(),
                strategy: StateStrategy::AppendLog { delta_snapshot_every: 1000, full_snapshot_every: 1000 },
                initial_value: None,
            })
            .unwrap();
        for from in (0..ITEMS).step_by(500) {
            let items = (from..from + 500).map(|i| format!("{{\"t\":{i},\"body\":\"{}\"}}", "x".repeat(BODY)).into_bytes());
            store.append_many_to_state("messages", items.collect()).unwrap();
        }
        store.sync().unwrap();
    }

    let store = Store::open(config).unwrap();
    let before = LIVE.load(Relaxed);
    assert!(store.get_state("messages").unwrap().unwrap().len() > ITEMS * BODY);
    let item = store.get_state_item("messages", 17).unwrap().unwrap();
    assert!(item.starts_with(b"{\"t\":17,"));
    assert!(store.get_state_slice("messages", 100, 50).unwrap().unwrap().len() > 50 * BODY);
    assert!(store.get_state("messages").unwrap().unwrap().len() > ITEMS * BODY);
    assert_eq!(store.state_reconstruction_count(), 1, "the list was read from the log again");
    // With a snapshot of the whole list as its newest record.
    store.compact_state("messages").unwrap();
    store.sync().unwrap();
    store.clear_state_caches();
    assert!(store.get_state("messages").unwrap().unwrap().len() > ITEMS * BODY);
    store.register_state_field_index("messages", "/t", FieldIndexKind::Number).unwrap();
    let kept = LIVE.load(Relaxed).saturating_sub(before);
    assert!(kept < ITEMS * BODY / 20, "{kept} bytes kept for a list of {}", ITEMS * BODY);
}
