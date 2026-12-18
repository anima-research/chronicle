//! A registered field costs a store its name. Its values are not saved, so
//! `state-indexes.bin` doesn't grow with the list, an append doesn't write it
//! again, and registering a field reads no list.

use chronicle::{
    FieldIndexKind, StateOperation, StateRegistration, StateStrategy, Store, StoreConfig, StoreError,
};
use same_file::Handle;
use std::fs;
use tempfile::TempDir;

fn indexed_store(dir: &TempDir) -> Store {
    let store = Store::create(StoreConfig {
        path: dir.path().join("store"),
        blob_cache_size: 100,
        create_if_missing: true,
    })
    .unwrap();
    store
        .register_state(StateRegistration {
            id: "messages".into(),
            strategy: StateStrategy::AppendLog { delta_snapshot_every: 100, full_snapshot_every: 10 },
            initial_value: None,
        })
        .unwrap();
    let items = (0..2000).map(|i| format!("{{\"timestamp\":{i},\"channel\":\"c{}\"}}", i % 7).into_bytes());
    store.append_many_to_state("messages", items.collect()).unwrap();
    store.register_state_field_index("messages", "/timestamp", FieldIndexKind::Number).unwrap();
    store.register_state_field_index("messages", "/channel", FieldIndexKind::String).unwrap();
    store
}

#[test]
fn registering_a_field_reads_no_list() {
    let dir = TempDir::new().unwrap();
    let store = indexed_store(&dir);
    store.clear_state_caches();
    let rebuilds = store.state_reconstruction_count();
    store.register_state_field_index("messages", "/text", FieldIndexKind::String).unwrap();
    assert_eq!(store.state_reconstruction_count(), rebuilds);
}

#[test]
fn an_append_does_not_write_the_registered_fields_again() {
    let dir = TempDir::new().unwrap();
    let store = indexed_store(&dir);
    store.sync().unwrap();
    let file = dir.path().join("store").join("state-indexes.bin");
    let size = fs::metadata(&file).unwrap().len();
    assert!(size < 200, "{size} bytes for two registered fields");
    let saved = Handle::from_path(&file).unwrap();
    let encodes = store.checkpoint_encode_count();
    for i in 0..3 {
        let item = format!("{{\"timestamp\":{i},\"channel\":\"late\"}}");
        store.update_state("messages", StateOperation::Append(item.into_bytes())).unwrap();
        store.sync().unwrap();
    }
    assert_eq!(store.checkpoint_encode_count(), encodes + 3, "a sync encoded more than state.bin");
    assert_eq!(Handle::from_path(&file).unwrap(), saved);
}

/// A bad date parsed to NaN neither finds everything nor nothing.
#[test]
fn a_range_with_a_nan_bound_is_refused() {
    let dir = TempDir::new().unwrap();
    let store = indexed_store(&dir);
    for (gte, lte) in [(Some(f64::NAN), None), (None, Some(-f64::NAN)), (Some(1.0), Some(f64::NAN))] {
        let found = store.query_state_index_range("messages", "/timestamp", gte, lte, None, None, false);
        assert!(matches!(found, Err(StoreError::InvalidOperation(_))), "{gte:?} to {lte:?}: {found:?}");
    }
}
