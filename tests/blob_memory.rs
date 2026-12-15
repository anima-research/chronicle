//! The blobs a store has read take a bounded amount of memory.

use chronicle::{Store, StoreConfig};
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
fn reading_many_large_blobs_keeps_at_most_64_mib() {
    const SIZE: usize = 6 << 20;
    let dir = TempDir::new().unwrap();
    let store = Store::create(StoreConfig { path: dir.path().join("store"), ..Default::default() }).unwrap();
    let blobs: Vec<_> = (0..24u8).map(|i| store.store_blob(&vec![i; SIZE], "image/png").unwrap()).collect();
    let before = LIVE.load(Relaxed);
    for (i, hash) in blobs.iter().enumerate() {
        let blob = store.get_blob(hash).unwrap().unwrap();
        assert!(blob.content.len() == SIZE && blob.content.iter().all(|&byte| byte == i as u8));
    }
    let kept = LIVE.load(Relaxed).saturating_sub(before);
    assert!(kept < 65 << 20, "{kept} bytes kept of {}", blobs.len() * SIZE);
}
