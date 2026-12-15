//! A whole value (`Set` or full `Snapshot`) that shares most of its bytes with
//! the state's last one costs the log what changed, and reads back as written.

use chronicle::{Sequence, StateOperation, StateRegistration, StateStrategy, Store, StoreConfig};
use std::fs;
use std::path::Path;
use tempfile::TempDir;

fn config(dir: &TempDir) -> StoreConfig {
    StoreConfig { path: dir.path().join("store"), blob_cache_size: 10, create_if_missing: true }
}

fn register(store: &Store, id: &str, strategy: StateStrategy) {
    store
        .register_state(StateRegistration { id: id.into(), strategy, initial_value: None })
        .unwrap();
}

fn log_len(path: &Path) -> u64 {
    fs::metadata(path.join("records.log")).unwrap().len()
}

/// A JSON array of `rows` rows, as a caller that writes its table whole holds it.
struct Table(Vec<String>);

impl Table {
    fn new(rows: usize) -> Self {
        Table((0..rows).map(|i| format!(r#"{{"id":"row-{i}","text":"{:032x}","done":false}}"#, i * 7919)).collect())
    }
    fn change(&mut self, n: usize) {
        let at = n * 7919 % self.0.len();
        match n % 3 {
            0 => self.0[at] = self.0[at].replace("false", "true"),
            1 => self.0.push(format!(r#"{{"id":"new-{n}","text":"{:032x}","done":false}}"#, n * 104_729)),
            _ => drop(self.0.remove(at)),
        }
    }
    fn json(&self) -> Vec<u8> {
        format!("[{}]", self.0.join(",")).into_bytes()
    }
}

#[test]
fn a_large_state_set_whole_for_each_small_change_grows_the_log_by_the_changes() {
    const WRITES: usize = 400;
    let dir = TempDir::new().unwrap();
    let store = Store::create(config(&dir)).unwrap();
    register(&store, "table", StateStrategy::Snapshot);
    let mut table = Table::new(5_000);
    let mut written: Vec<(Sequence, Vec<u8>)> = Vec::new();
    for n in 0..WRITES {
        table.change(n);
        let value = table.json();
        let record = store.update_state("table", StateOperation::Set(value.clone())).unwrap();
        written.push((record.sequence, value));
    }
    store.sync().unwrap();
    let whole = written.last().unwrap().1.len() as u64;
    let grew = log_len(&config(&dir).path);
    println!("{WRITES} writes of about {whole} bytes: the log holds {grew} bytes");
    assert!(grew < 10 * whole, "{grew} bytes for {WRITES} small changes to {whole} bytes");

    // Every earlier value reads back, live and after a reopen, and by record.
    drop(store);
    let store = Store::open(config(&dir)).unwrap();
    for (sequence, value) in &written {
        assert!(store.get_state_at("table", *sequence).unwrap().as_ref() == Some(value), "{sequence:?}");
    }
    assert!(store.get_state("table").unwrap().unwrap() == table.json());
}

#[test]
fn branches_take_pieces_from_the_value_they_share_and_keep_their_own() {
    let dir = TempDir::new().unwrap();
    let store = Store::create(config(&dir)).unwrap();
    register(&store, "table", StateStrategy::Snapshot);
    let mut main = Table::new(2_000);
    store.update_state("table", StateOperation::Set(main.json())).unwrap();
    main.change(1);
    store.update_state("table", StateOperation::Set(main.json())).unwrap();
    let before = log_len(&config(&dir).path);

    let fork = store.create_branch("fork", None).unwrap();
    let mut forked = Table(main.0.clone());
    for n in 0..20 {
        forked.change(3 * n);
        store.update_state_on(fork.id, "table", StateOperation::Set(forked.json())).unwrap();
        main.change(3 * n + 2);
        store.update_state("table", StateOperation::Set(main.json())).unwrap();
    }
    assert!(log_len(&config(&dir).path) - before < before / 4);
    assert!(store.get_state_on(fork.id, "table").unwrap().unwrap() == forked.json());
    store.delete_branch("fork").unwrap();
    assert!(store.get_state("table").unwrap().unwrap() == main.json());
    drop(store);
    assert!(Store::open(config(&dir)).unwrap().get_state("table").unwrap().unwrap() == main.json());
}

#[test]
fn an_append_log_set_whole_and_snapshotted_in_full_reads_as_its_operations_leave_it() {
    let dir = TempDir::new().unwrap();
    let store = Store::create(config(&dir)).unwrap();
    register(&store, "log", StateStrategy::AppendLog { delta_snapshot_every: 5, full_snapshot_every: 4 });
    let mut items = Table::new(500);
    store.update_state("log", StateOperation::Set(items.json())).unwrap();
    for n in 0..300 {
        if n % 40 == 39 {
            items.change(n);
            store.update_state("log", StateOperation::Set(items.json())).unwrap();
        } else if n % 10 == 9 {
            let row = items.0[n].replace("row", "edited");
            items.0[n] = row.clone();
            store.update_state("log", StateOperation::Edit { index: n, new_value: row.into_bytes() }).unwrap();
        } else {
            let row = format!(r#"{{"id":"appended-{n}"}}"#);
            items.0.push(row.clone());
            store.update_state("log", StateOperation::Append(row.into_bytes())).unwrap();
        }
        if n % 50 == 0 {
            store.compact_state("log").unwrap();
        }
    }
    let expected: serde_json::Value = serde_json::from_slice(&items.json()).unwrap();
    let read = |store: &Store| -> serde_json::Value {
        serde_json::from_slice(&store.get_state("log").unwrap().unwrap()).unwrap()
    };
    assert_eq!(read(&store), expected);
    assert!(log_len(&config(&dir).path) < 6 * items.json().len() as u64);
    drop(store);
    assert_eq!(read(&Store::open(config(&dir)).unwrap()), expected);
}

#[test]
fn a_torn_last_value_is_dropped_and_the_one_before_it_reads() {
    let dir = TempDir::new().unwrap();
    let path = config(&dir).path;
    let mut table = Table::new(1_000);
    let mut ends = Vec::new();
    {
        let store = Store::create(config(&dir)).unwrap();
        register(&store, "table", StateStrategy::Snapshot);
        for n in 0..3 {
            table.change(n);
            store.update_state("table", StateOperation::Set(table.json())).unwrap();
            store.sync().unwrap();
            ends.push((log_len(&path), table.json(), fs::read(path.join("state.bin")).unwrap()));
        }
    }
    // The log cut inside the third value, with the metadata of the second.
    let (second_end, second, second_state) = &ends[1];
    let log = fs::OpenOptions::new().write(true).open(path.join("records.log")).unwrap();
    log.set_len((second_end + ends[2].0) / 2).unwrap();
    fs::write(path.join("state.bin"), second_state).unwrap();
    let store = Store::open(config(&dir)).unwrap();
    assert_eq!(store.recovery().unwrap().truncated_at, *second_end);
    assert!(store.get_state("table").unwrap().as_ref() == Some(second));
}

#[test]
fn the_manifest_names_the_feature_before_the_first_value_in_pieces_and_again_if_it_is_lost() {
    const PIECES: u8 = 1 << 1;
    let dir = TempDir::new().unwrap();
    let manifest = config(&dir).path.join("MANIFEST");
    let store = Store::create(config(&dir)).unwrap();
    register(&store, "table", StateStrategy::Snapshot);
    let first = fs::read(&manifest).unwrap();
    let mut table = Table::new(1_000);
    store.update_state("table", StateOperation::Set(table.json())).unwrap();
    assert_eq!(fs::read(&manifest).unwrap(), first, "a value stored whole needs no feature");
    table.change(0);
    store.update_state("table", StateOperation::Set(table.json())).unwrap();
    assert_eq!(fs::read(&manifest).unwrap()[4..6], [2, PIECES]);
    drop(store);

    fs::write(&manifest, first).unwrap();
    let store = Store::open(config(&dir)).unwrap();
    assert_eq!(fs::read(&manifest).unwrap()[4..6], [2, PIECES]);
    assert!(store.get_state("table").unwrap().unwrap() == table.json());
}
