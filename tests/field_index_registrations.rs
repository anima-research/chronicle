//! A registered field costs a store its name. Its values are not saved, so
//! `state-indexes.bin` doesn't grow with the list, an append doesn't write it
//! again, and registering a field reads no list.

use chronicle::{FieldIndexKind, StateOperation, StateRegistration, StateStrategy, Store, StoreConfig};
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

#[test]
fn a_kill_after_a_deletion_leaves_no_field_of_the_branch_past_the_next_open() {
    let dir = TempDir::new().unwrap();
    let store = indexed_store(&dir);
    store.sync().unwrap();
    let live = dir.path().join("store");
    let size = |store: &std::path::Path| fs::metadata(store.join("state-indexes.bin")).unwrap().len();
    let registered = size(&live);
    let child = store.create_branch("child", None).unwrap().id;
    store.register_state_field_index_on(child, "messages", "/channel", FieldIndexKind::String).unwrap();
    store.delete_branch("child").unwrap();

    // What a kill here leaves: the deletion's own save still names the field.
    let killed = dir.path().join("killed");
    fs::create_dir(&killed).unwrap();
    for entry in fs::read_dir(&live).unwrap().map(|entry| entry.unwrap()) {
        if entry.file_type().unwrap().is_file() {
            fs::copy(entry.path(), killed.join(entry.file_name())).unwrap();
        }
    }
    assert!(size(&killed) > registered);
    let config = StoreConfig { path: killed.clone(), blob_cache_size: 100, create_if_missing: false };
    Store::open(config).unwrap().sync().unwrap();
    assert_eq!(size(&killed), registered);
}
