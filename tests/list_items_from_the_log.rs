//! The items of a list are read from the log when they are asked for. They
//! must be the ones the whole value holds, byte for byte, and damage to the
//! log after the list was read must give an error, not other bytes.

use chronicle::{StateOperation, StateRegistration, StateStrategy, Store, StoreConfig, StoreError};
use serde_json::value::RawValue;
use std::io::{Read, Seek, SeekFrom, Write};
use tempfile::TempDir;

fn config(dir: &TempDir) -> StoreConfig {
    StoreConfig { path: dir.path().join("store"), blob_cache_size: 10, create_if_missing: true }
}

fn list_store(dir: &TempDir) -> Store {
    let store = Store::create(config(dir)).unwrap();
    store
        .register_state(StateRegistration {
            id: "s".into(),
            strategy: StateStrategy::AppendLog { delta_snapshot_every: 5, full_snapshot_every: 3 },
            initial_value: None,
        })
        .unwrap();
    store
}

/// The items of the value that a historical read, which uses no cache, gives.
fn expected(store: &Store) -> Vec<Vec<u8>> {
    let value = store.get_state_at("s", store.current_branch().head).unwrap().unwrap();
    if value.is_empty() {
        return Vec::new();
    }
    let items: Vec<&RawValue> = serde_json::from_slice(&value).unwrap();
    items.iter().map(|item| item.get().as_bytes().to_vec()).collect()
}

/// Every kind of write, with items spelled as serde_json does and in other
/// ways, from cold and warm caches and after a reopen.
#[test]
fn items_are_the_ones_the_whole_value_holds() {
    let spelled = [r#"{"a":1,"b":[true,null]}"#, r#"{ "a" : 1 }"#, "1e2", r#""\u0041\n""#, "-0.0", " 7 ", "[]"];
    for seed in 1..=12u64 {
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut next = |bound: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % bound as u64) as usize
        };
        let dir = TempDir::new().unwrap();
        let mut store = list_store(&dir);
        store.update_state("s", StateOperation::Append(b"0".to_vec())).unwrap();
        for step in 0..120 {
            let item = |k: usize| spelled[k % spelled.len()].as_bytes().to_vec();
            let len = store.get_state_len("s").unwrap().unwrap();
            let operation = match next(12) {
                0 => StateOperation::Set(format!("[ {} ,\n{}]", spelled[next(7)], spelled[next(7)]).into_bytes()),
                1 => StateOperation::Snapshot(if next(2) == 0 { Vec::new() } else { b"[1, {\"x\" :2}]".to_vec() }),
                2 | 3 if len > 0 => StateOperation::Edit { index: next(len), new_value: item(next(7)) },
                4 => StateOperation::Redact { start: next(len + 2), end: next(len + 4) },
                5..=7 => StateOperation::AppendMany((0..=next(4)).map(|k| item(k + step)).collect()),
                _ => StateOperation::Append(item(next(7))),
            };
            store.update_state("s", operation).unwrap();
            match next(9) {
                0 => {
                    drop(store);
                    store = Store::open(config(&dir)).unwrap();
                }
                1..=4 => store.clear_state_caches(),
                _ => {}
            }
            let what = format!("seed {seed}, step {step}");
            let expected = expected(&store);
            let joined = [b"[".to_vec(), expected.join(&b','), b"]".to_vec()].concat();
            assert_eq!(store.get_state_slice("s", 0, usize::MAX).unwrap().unwrap(), joined, "{what}");
            let one = next(expected.len() + 1);
            assert_eq!(store.get_state_items_by_ordinal("s", &[one, 0]).unwrap(), [expected.get(one).cloned(), expected.first().cloned()], "{what}");
            assert_eq!(store.get_state("s").unwrap(), store.get_state_at("s", store.current_branch().head).unwrap(), "{what}");
        }
    }
}

/// The byte cache doesn't keep a value this large, so the items must.
#[test]
fn a_list_too_large_for_the_byte_cache_is_decoded_once() {
    let dir = TempDir::new().unwrap();
    let store = list_store(&dir);
    for i in 0..4 {
        let items = (0..17).map(|_| format!("\"{}\"", i.to_string().repeat(1 << 20)).into_bytes());
        store.append_many_to_state("s", items.collect()).unwrap();
    }
    store.clear_state_caches();
    let before = store.state_reconstruction_count();
    let value = store.get_state("s").unwrap().unwrap();
    assert!(value.len() > 64 << 20);
    assert!(store.get_state("s").unwrap().unwrap() == value);
    assert_eq!(store.state_reconstruction_count(), before + 1);
}

/// Items on both sides of what is synced, with another state's records
/// between them.
#[test]
fn one_read_takes_items_across_records_and_the_synced_end() {
    let dir = TempDir::new().unwrap();
    let store = list_store(&dir);
    store.set_auto_snapshot(false);
    store
        .register_state(StateRegistration { id: "other".into(), strategy: StateStrategy::Snapshot, initial_value: None })
        .unwrap();
    for i in 0..40 {
        store.update_state("s", StateOperation::Append(format!("\"item {i}\"").into_bytes())).unwrap();
        store.update_state("other", StateOperation::Set(vec![b'7'; 1 + i * 997])).unwrap();
        if i == 20 {
            store.sync().unwrap();
        }
    }
    let expected = format!("[{}]", (0..40).map(|i| format!("\"item {i}\"")).collect::<Vec<_>>().join(","));
    store.clear_state_caches();
    assert_eq!(store.get_state("s").unwrap().unwrap(), expected.as_bytes());
    assert_eq!(store.get_state_slice("s", 19, 3).unwrap().unwrap(), b"[\"item 19\",\"item 20\",\"item 21\"]");
    store.sync().unwrap();
    assert_eq!(store.get_state_slice("s", 0, 40).unwrap().unwrap(), expected.as_bytes());
}

#[test]
fn an_item_damaged_after_the_list_was_read_is_an_error() {
    let dir = TempDir::new().unwrap();
    let store = list_store(&dir);
    let items = (0..40).map(|i| format!("\"needle-{i:02}\"").into_bytes()).collect();
    store.append_many_to_state("s", items).unwrap();
    store.sync().unwrap();
    store.clear_state_caches();
    assert_eq!(store.get_state_item("s", 3).unwrap().unwrap(), b"\"needle-03\"");

    let path = dir.path().join("store").join("records.log");
    let mut log = std::fs::OpenOptions::new().read(true).write(true).open(path).unwrap();
    let mut bytes = Vec::new();
    log.read_to_end(&mut bytes).unwrap();
    let at = bytes.windows(9).position(|window| window == b"needle-17").unwrap();
    log.seek(SeekFrom::Start(at as u64)).unwrap();
    log.write_all(b"n").unwrap();
    assert!(store.get_state_item("s", 17).is_ok(), "the same byte again is no damage");
    log.seek(SeekFrom::Start(at as u64)).unwrap();
    log.write_all(b"N").unwrap();

    let damaged = |result: Result<(), StoreError>| assert!(matches!(result, Err(StoreError::ChecksumMismatch { .. })), "{result:?}");
    damaged(store.get_state_item("s", 17).map(drop));
    damaged(store.get_state_slice("s", 10, 20).map(drop));
    assert_eq!(store.get_state_item("s", 18).unwrap().unwrap(), b"\"needle-18\"");
    assert_eq!(store.get_state_slice("s", 18, 2).unwrap().unwrap(), b"[\"needle-18\",\"needle-19\"]");
}
