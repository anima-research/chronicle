//! `JSON.stringify` writes half of a surrogate pair as an escape, and the raw
//! writes store it as given. The list tests write the same thing to two
//! stores, one with the escape and one with U+FFFD, and expect the first to
//! read as the second.

use chronicle::{
    FieldIndexKind, StateIndex, StateOperation, StateRegistration, StateStrategy, Store, StoreConfig, StoreEvent,
    SubscriptionConfig, SubscriptionFilter, TreeEntry,
};
use serde_json::{json, Value};
use std::fs;
use std::path::Path;
use tempfile::TempDir;

const HIGH: &str = r"\ud800";
const LOW: &str = r"\udc00";
const REPLACEMENT: &str = r"\ufffd";

fn config(path: &Path) -> StoreConfig {
    StoreConfig { path: path.to_path_buf(), blob_cache_size: 16, create_if_missing: true }
}

fn create(path: &Path, strategy: StateStrategy) -> Store {
    let store = Store::create(config(path)).unwrap();
    store
        .register_state(StateRegistration { id: "s".to_string(), strategy, initial_value: None })
        .unwrap();
    store
}

fn list(delta_snapshot_every: u64, full_snapshot_every: u64) -> StateStrategy {
    StateStrategy::AppendLog { delta_snapshot_every, full_snapshot_every }
}

/// `text` as stored bytes, with `half` in place of each `~`.
fn bytes(text: &str, half: &str) -> Vec<u8> {
    text.replace('~', half).into_bytes()
}

fn update(store: &Store, operation: StateOperation) {
    store.update_state("s", operation).unwrap();
}

fn parsed(value: Option<Vec<u8>>) -> Value {
    serde_json::from_slice(&value.unwrap()).unwrap()
}

/// What each read of the list gives, from cold caches and from warm ones.
fn list_reads(store: &Store) -> Vec<(String, Value)> {
    let len = store.get_state_len("s").unwrap().unwrap();
    // The last item can come as it was written, from its own record.
    let item = |bytes: Option<Vec<u8>>| {
        let text = String::from_utf8(bytes.unwrap()).unwrap();
        parsed(Some(text.replace(HIGH, REPLACEMENT).replace(LOW, REPLACEMENT).into_bytes()))
    };
    let mut reads = Vec::new();
    let mut read = |name: String, cold: bool, value: &dyn Fn() -> Value| {
        if cold {
            store.clear_state_caches();
        }
        reads.push((format!("{name}, cold: {cold}"), value()));
    };
    for cold in [true, false] {
        read("length".into(), cold, &|| json!(store.get_state_len("s").unwrap()));
        for i in 0..len {
            read(format!("item {i}"), cold, &|| item(store.get_state_item("s", i).unwrap()));
        }
        read("items by index".into(), cold, &|| {
            let ordinals: Vec<usize> = (0..len).collect();
            store.get_state_items_by_ordinal("s", &ordinals).unwrap().into_iter().map(item).collect()
        });
        read("value".into(), cold, &|| parsed(store.get_state("s").unwrap()));
        read("slice".into(), cold, &|| parsed(store.get_state_slice("s", 0, len).unwrap()));
        read("items".into(), cold, &|| {
            store.iter_state_items("s").unwrap().unwrap().map(|item| item.unwrap()).collect()
        });
        let head = store.current_branch().head;
        read("at the head".into(), cold, &|| parsed(store.get_state_at("s", head).unwrap()));
        for n in 1..=len {
            read(format!("tail of {n}"), cold, &|| parsed(store.get_state_tail("s", n).unwrap()));
        }
    }
    reads
}

/// Runs `write` on a store given the escape and on one given U+FFFD, and
/// expects every read of the two to agree, before and after a reopen.
fn reads_as_replaced(strategy: StateStrategy, write: impl Fn(&Store, &str), expected: Value) {
    for half in [HIGH, LOW] {
        let dir = TempDir::new().unwrap();
        let (escaped, replaced) = (dir.path().join("escaped"), dir.path().join("replaced"));
        let stores = [(&escaped, half), (&replaced, REPLACEMENT)].map(|(path, half)| {
            let store = create(path, strategy.clone());
            write(&store, half);
            store
        });
        let [got, want] = stores.each_ref().map(list_reads);
        assert_eq!(got, want, "{half}");
        assert_eq!(parsed(stores[0].get_state("s").unwrap()), expected, "{half}");
        for store in stores {
            store.sync().unwrap();
        }
        let store = Store::open(config(&escaped)).unwrap();
        assert_eq!(list_reads(&store), want, "{half}, reopened");
    }
}

#[test]
fn a_list_reads_through_an_edit_that_holds_a_half() {
    let write = |store: &Store, half: &str| {
        update(store, StateOperation::Append(bytes(r#"{"t":"first"}"#, half)));
        update(store, StateOperation::Append(bytes(r#"{"t":"second"}"#, half)));
        // With the items cached, and then without.
        store.get_state_item("s", 0).unwrap();
        update(store, StateOperation::Edit { index: 1, new_value: bytes(r#"{"t":"a~b"}"#, half) });
        assert_eq!(parsed(store.get_state("s").unwrap())[1], json!({ "t": "a\u{fffd}b" }));
        store.clear_state_caches();
        update(store, StateOperation::Edit { index: 0, new_value: bytes(r#"{"t~":"\\ud800 \ud83d\ude00"}"#, half) });
    };
    let expected = json!([{ "t\u{fffd}": "\\ud800 \u{1f600}" }, { "t": "a\u{fffd}b" }]);
    reads_as_replaced(list(1000, 1000), write, expected);
}

#[test]
fn a_later_edit_of_the_item_replaces_the_half() {
    let write = |store: &Store, half: &str| {
        update(store, StateOperation::Append(bytes(r#""a""#, half)));
        update(store, StateOperation::Edit { index: 0, new_value: bytes(r#""~""#, half) });
        update(store, StateOperation::Edit { index: 0, new_value: bytes(r#""mended""#, half) });
    };
    reads_as_replaced(list(1000, 1000), write, json!(["mended"]));
}

#[test]
fn a_list_reads_through_a_set_and_appends_that_hold_a_half() {
    let write = |store: &Store, half: &str| {
        update(store, StateOperation::Set(bytes(r#"["set ~", {"~":0}]"#, half)));
        // The appends then derive the cached items from the value as given.
        store.get_state_item("s", 0).unwrap();
        update(store, StateOperation::Append(bytes(r#""append ~""#, half)));
        update(store, StateOperation::AppendMany(vec![bytes(r#""many ~""#, half), bytes("2", half)]));
    };
    let expected = json!(["set \u{fffd}", { "\u{fffd}": 0 }, "append \u{fffd}", "many \u{fffd}", 2]);
    reads_as_replaced(list(1000, 1000), write, expected);
}

#[test]
fn a_list_reads_through_snapshots_that_hold_a_half() {
    let write = |store: &Store, half: &str| {
        update(store, StateOperation::Snapshot(bytes(r#"["snapshot ~"]"#, half)));
        update(store, StateOperation::DeltaSnapshot(bytes(r#"["delta ~"]"#, half)));
        update(store, StateOperation::Append(bytes(r#""append ~""#, half)));
    };
    let expected = json!(["snapshot \u{fffd}", "delta \u{fffd}", "append \u{fffd}"]);
    reads_as_replaced(list(1000, 1000), write, expected);
}

#[test]
fn the_stores_own_snapshots_take_items_that_hold_a_half() {
    let write = |store: &Store, half: &str| {
        for _ in 0..7 {
            update(store, StateOperation::Append(bytes(r#""~""#, half)));
        }
        update(store, StateOperation::AppendMany(vec![bytes(r#""~""#, half); 2]));
        let stats = store.get_compaction_stats("s").unwrap();
        assert_eq!(stats.delta_snapshots_since_full, 4, "each was written, the last over the batch");
        update(store, StateOperation::Redact { start: 5, end: 9 });
        store.compact_state("s").unwrap().unwrap();
    };
    reads_as_replaced(list(2, 10), write, json!(["\u{fffd}", "\u{fffd}", "\u{fffd}", "\u{fffd}", "\u{fffd}"]));
}

/// The items a list keeps in memory follow a write, so the next read rebuilds
/// nothing, also where the list or the write holds a half.
#[test]
fn a_write_keeps_the_cached_items_of_a_list_with_a_half() {
    let append = || StateOperation::Append(b"0".to_vec());
    let edit = || StateOperation::Edit { index: 0, new_value: bytes(r#""~""#, HIGH) };
    for (list_text, write) in [(r#"["~"]"#, append()), (r#"["a"]"#, edit())] {
        let dir = TempDir::new().unwrap();
        let store = create(&dir.path().join("store"), list(1000, 1000));
        update(&store, StateOperation::Set(bytes(list_text, HIGH)));
        store.get_state_item("s", 0).unwrap();
        let rebuilds = store.state_reconstruction_count();
        update(&store, write);
        assert_eq!(parsed(store.get_state_item("s", 0).unwrap()), json!("\u{fffd}"), "{list_text}");
        assert_eq!(store.state_reconstruction_count(), rebuilds, "{list_text}");
    }
}

/// As any value that isn't a list; one that isn't JSON is still an error, and
/// so is a number out of range.
#[test]
fn a_string_that_holds_a_half_has_no_items() {
    let dir = TempDir::new().unwrap();
    let store = create(&dir.path().join("store"), StateStrategy::Snapshot);
    for half in [HIGH, LOW] {
        update(&store, StateOperation::Set(bytes(r#""a~b""#, half)));
        assert_eq!(store.get_state_item("s", 0).unwrap(), None);
        assert_eq!(store.get_state_items_by_ordinal("s", &[0, 1]).unwrap(), [None, None]);
        assert!(store.get_state_slice("s", 0, 1).is_err());
        for malformed in [r#""~" x"#, r#""~\x""#, r#""~"#, r#"["~",]"#, "1e400"] {
            update(&store, StateOperation::Set(bytes(malformed, half)));
            assert!(store.get_state_item("s", 0).is_err(), "{malformed}");
            assert!(store.get_state_items_by_ordinal("s", &[0, 1]).is_err(), "{malformed}");
        }
    }
}

#[test]
fn a_branch_made_in_the_past_of_an_edit_with_a_half_reads_it() {
    let dir = TempDir::new().unwrap();
    let store = create(&dir.path().join("store"), list(1000, 1000));
    update(&store, StateOperation::Append(b"0".to_vec()));
    update(&store, StateOperation::Edit { index: 0, new_value: bytes(r#""~""#, HIGH) });
    let at = store.current_branch().head;
    update(&store, StateOperation::Append(b"1".to_vec()));
    store.create_branch_at("past", "main", at).unwrap();
    store.switch_branch("past").unwrap();
    assert_eq!(parsed(store.get_state("s").unwrap()), json!(["\u{fffd}"]));
    assert_eq!(store.get_state_len("s").unwrap(), Some(1));
}

#[test]
fn a_field_query_finds_the_items_that_hold_a_half() {
    let dir = TempDir::new().unwrap();
    let store = create(&dir.path().join("store"), list(1000, 1000));
    // A Set is searched as it was given.
    update(&store, StateOperation::Set(bytes(r#"[{"id":"~","at":1},{"id":"x","at":2,"~":0},{"id":"\\ud800","at":3}]"#, HIGH)));
    store.register_state_field_index("s", "/id", FieldIndexKind::String).unwrap();
    store.register_state_field_index("s", "/at", FieldIndexKind::Number).unwrap();
    let with_id = |id: &str| store.query_state_index_eq("s", "/id", id, None, None).unwrap().unwrap();
    assert_eq!((with_id("\u{fffd}"), with_id("x"), with_id("\\ud800")), (vec![0], vec![1], vec![2]));
    let in_range = store.query_state_index_range("s", "/at", Some(1.0), Some(3.0), None, None, false);
    assert_eq!(in_range.unwrap().unwrap(), [0, 1, 2]);
}

#[test]
fn a_tree_reads_through_a_path_that_holds_a_half() {
    let dir = TempDir::new().unwrap();
    let store = create(&dir.path().join("store"), StateStrategy::Tree { delta_snapshot_every: 1000, full_snapshot_every: 1000 });
    let entry = TreeEntry { blob_hash: "h".to_string(), size: 1, mode: 0o644 };
    let empty = store.current_branch().head;
    update(&store, StateOperation::Snapshot(bytes(r#"{"a~":{"blob_hash":"h","size":1,"mode":420}}"#, HIGH)));
    let before = store.current_branch().head;
    assert_eq!(store.get_state_len("s").unwrap(), Some(1));
    assert_eq!(store.tree_get("s", "a\u{fffd}").unwrap(), Some(entry.clone()));
    store.tree_set("s", "b", &entry).unwrap();
    let after = store.current_branch().head;
    let paths: Vec<String> = store.tree_list("s", None).unwrap().into_iter().map(|(path, _)| path).collect();
    assert_eq!(paths, ["a\u{fffd}", "b"]);
    assert_eq!(store.tree_diff("s", empty, before).unwrap().len(), 1);
    assert_eq!(store.tree_diff("s", before, after).unwrap().len(), 1);
    store.create_branch_at("past", "main", before).unwrap();
    store.switch_branch("past").unwrap();
    assert_eq!(store.get_state_len("s").unwrap(), Some(1));
}

#[test]
fn a_subscription_catches_up_on_a_value_that_holds_a_half() {
    let dir = TempDir::new().unwrap();
    let store = create(&dir.path().join("store"), list(1000, 1000));
    update(&store, StateOperation::Set(bytes(r#"["a long first item","~"]"#, HIGH)));
    let snapshot = |max_snapshot_bytes| {
        let handle = store.subscribe(SubscriptionConfig {
            max_snapshot_bytes,
            from_sequence: Some(store.current_branch().head),
            filter: SubscriptionFilter { include_state_changes: true, ..Default::default() },
            ..Default::default()
        });
        store.catch_up_subscription(handle.id).unwrap();
        match handle.receiver.try_recv().unwrap() {
            StoreEvent::StateSnapshot { data, truncated, .. } => (data, truncated),
            other => panic!("not a state snapshot: {other:?}"),
        }
    };
    assert_eq!(snapshot(1000), (json!(["a long first item", "\u{fffd}"]), false));
    assert_eq!(snapshot(10), (json!(["\u{fffd}"]), true));
}

/// Up to 0.9.0 a list with such an edit didn't read, so its count was kept
/// as stored, right or not, and saved in `state.bin` as checked.
#[test]
fn a_list_an_earlier_release_could_not_count_is_counted_again() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("store");
    let store = create(&path, list(1000, 1000));
    for _ in 0..3 {
        update(&store, StateOperation::Append(b"0".to_vec()));
    }
    update(&store, StateOperation::Edit { index: 1, new_value: bytes(r#""~""#, HIGH) });
    let (branch, at) = (store.current_branch().id, store.state_head_offset("s").unwrap().unwrap());
    store.sync().unwrap();
    drop(store);

    let state_bin = path.join("state.bin");
    let saved = fs::read(&state_bin).unwrap();
    let mut index: StateIndex = rmp_serde::from_slice(&saved[13..]).unwrap();
    index.heads.get_mut(branch, "s").unwrap().item_count = 7;
    let index = rmp_serde::to_vec(&index).unwrap();
    let checks = rmp_serde::to_vec(&[(branch, "s", at, 7, false)]).unwrap();
    let len = |part: &[u8]| (part.len() as u64).to_le_bytes();
    let parts: [&[u8]; 6] = [b"STI\0\x02", &len(&index), &index, b"SCC\0\x01", &len(&checks), &checks];
    fs::write(&state_bin, parts.concat()).unwrap();

    let store = Store::open(config(&path)).unwrap();
    assert_eq!(store.get_state_len("s").unwrap(), Some(3));
}
