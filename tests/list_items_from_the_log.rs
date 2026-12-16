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
        // More items than one chunk of the list holds.
        let items = (0..1100).map(|i| spelled[i % spelled.len()].as_bytes().to_vec());
        store.update_state("s", StateOperation::AppendMany(items.collect())).unwrap();
        for step in 0..120 {
            let item = |k: usize| spelled[k % spelled.len()].as_bytes().to_vec();
            let len = store.get_state_len("s").unwrap().unwrap();
            let operation = match next(12) {
                0 => StateOperation::Set(format!("[ {} ,\n{}]", spelled[next(7)], spelled[next(7)]).into_bytes()),
                1 => StateOperation::Snapshot(if next(2) == 0 { Vec::new() } else { b"[1, {\"x\" :2}]".to_vec() }),
                2 | 3 if len > 0 => StateOperation::Edit { index: next(len), new_value: item(next(7)) },
                4 => StateOperation::Redact { start: next(len + 2), end: next(len + 4) },
                5..=7 => StateOperation::AppendMany((0..=next(20)).map(|k| item(k + step)).collect()),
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
    let list = |from: usize, to: usize| format!("[{}]", (from..to).map(|i| format!("\"item {i}\"")).collect::<Vec<_>>().join(","));
    for i in 0..40 {
        let items = (i * 16..(i + 1) * 16).map(|k| format!("\"item {k}\"").into_bytes()).collect();
        store.append_many_to_state("s", items).unwrap();
        store.update_state("other", StateOperation::Set(vec![b'7'; 1 + i * 997])).unwrap();
        // Near enough to the next items that one read takes both.
        if i == 10 {
            store.sync().unwrap();
        }
    }
    store.clear_state_caches();
    assert_eq!(store.get_state("s").unwrap().unwrap(), list(0, 640).as_bytes());
    assert_eq!(store.get_state_slice("s", 175, 2).unwrap().unwrap(), list(175, 177).as_bytes());
    store.sync().unwrap();
    assert_eq!(store.get_state_slice("s", 0, 640).unwrap().unwrap(), list(0, 640).as_bytes());
}

#[test]
fn an_item_damaged_after_the_list_was_read_is_an_error() {
    let dir = TempDir::new().unwrap();
    let store = list_store(&dir);
    let items = (0..40).map(|i| format!("\"needle-{i:02}\"").into_bytes()).collect();
    store.append_many_to_state("s", items).unwrap();
    store.update_state("s", StateOperation::Append(b"\"needle-40\"".to_vec())).unwrap();
    store.sync().unwrap();
    store.clear_state_caches();
    assert_eq!(store.get_state_item("s", 3).unwrap().unwrap(), b"\"needle-03\"");

    let path = dir.path().join("store").join("records.log");
    let mut log = std::fs::OpenOptions::new().read(true).write(true).open(path).unwrap();
    let mut bytes = Vec::new();
    log.read_to_end(&mut bytes).unwrap();
    let mut write = |item: &[u8], byte: &[u8]| {
        let at = bytes.windows(9).position(|window| window == item).unwrap();
        log.seek(SeekFrom::Start(at as u64)).unwrap();
        log.write_all(byte).unwrap();
    };
    write(b"needle-17", b"n");
    assert!(store.get_state_item("s", 17).is_ok(), "the same byte again is no damage");
    write(b"needle-17", b"N");
    write(b"needle-40", b"N");

    let damaged = |result: Result<(), StoreError>| assert!(matches!(result, Err(StoreError::ChecksumMismatch { .. })), "{result:?}");
    damaged(store.get_state_item("s", 17).map(drop));
    damaged(store.get_state_slice("s", 10, 20).map(drop));
    assert_eq!(store.get_state_item("s", 18).unwrap().unwrap(), b"\"needle-18\"");
    assert_eq!(store.get_state_slice("s", 18, 2).unwrap().unwrap(), b"[\"needle-18\",\"needle-19\"]");
    // It lies alone in the log, so the list holds its bytes.
    assert_eq!(store.get_state_item("s", 40).unwrap().unwrap(), b"\"needle-40\"");
}
