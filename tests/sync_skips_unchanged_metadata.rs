//! A sync encodes `state.bin` and `state-indexes.bin` only when they changed.
//!
//! Every sync used to encode both files and hash the bytes to find out that
//! they matched the last save. On a resident's store (a 57 MB field index and
//! a 12 MB state index) that was 27% of the host's main thread, though almost
//! every sync wrote neither file. These tests pin what a skipped encode may
//! never cost: a change that isn't saved, or a file someone else replaced or
//! removed that isn't written again. Past 1 MiB, a sync also skips changed
//! files until the log has grown enough (see the tests of that).

use chronicle::{
    FieldIndexKind, RecordInput, StateOperation, StateRegistration, StateStrategy, Store,
    StoreConfig, StoreError,
};
use serde_json::json;
use std::fs;
use std::time::Instant;
use tempfile::TempDir;

fn config(dir: &TempDir) -> StoreConfig {
    StoreConfig {
        path: dir.path().join("store"),
        blob_cache_size: 100,
        create_if_missing: true,
    }
}

fn indexed_store(dir: &TempDir, items: usize) -> Store {
    let store = Store::create(config(dir)).unwrap();
    store
        .register_state(StateRegistration {
            id: "messages".to_string(),
            strategy: StateStrategy::AppendLog {
                delta_snapshot_every: 50,
                full_snapshot_every: 100,
            },
            initial_value: None,
        })
        .unwrap();
    let batch: Vec<Vec<u8>> = (0..items)
        .map(|i| {
            serde_json::to_vec(&json!({
                "timestamp": i as f64,
                "metadata": {"channelId": format!("channel-{}", i % 7)},
                "text": "x",
            }))
            .unwrap()
        })
        .collect();
    if !batch.is_empty() {
        store.append_many_to_state("messages", batch).unwrap();
    }
    store
        .register_state_field_index("messages", "/timestamp", FieldIndexKind::Number)
        .unwrap();
    store
        .register_state_field_index("messages", "/metadata/channelId", FieldIndexKind::String)
        .unwrap();
    store
}

fn append_one(store: &Store, i: usize) {
    store
        .update_state(
            "messages",
            StateOperation::Append(
                serde_json::to_vec(&json!({
                    "timestamp": i as f64,
                    "metadata": {"channelId": "late"},
                }))
                .unwrap(),
            ),
        )
        .unwrap();
}

/// `states` more states, whose 1,000-byte names make `state.bin` large.
fn add_long_names(store: &Store, states: usize) {
    for n in 0..states {
        store.update_state(&format!("{n:01000}"), StateOperation::Set(b"1".to_vec())).unwrap();
    }
}

#[test]
fn syncs_with_nothing_changed_encode_nothing() {
    let dir = TempDir::new().unwrap();
    let store = indexed_store(&dir, 1000);
    store.sync().unwrap();
    let after_first = store.checkpoint_encode_count();
    assert!(after_first >= 2, "the first sync encodes both files, got {after_first}");

    for _ in 0..5 {
        store.sync().unwrap();
    }
    assert_eq!(store.checkpoint_encode_count(), after_first);

    // A record that touches no state leaves both files as they were.
    store
        .append(RecordInput::json("note", &json!({"n": 1})).unwrap())
        .unwrap();
    store.sync().unwrap();
    assert_eq!(store.checkpoint_encode_count(), after_first);
}

#[test]
fn a_state_append_is_saved_and_survives_reopen() {
    let dir = TempDir::new().unwrap();
    {
        let store = indexed_store(&dir, 100);
        store.sync().unwrap();
        let before = store.checkpoint_encode_count();
        append_one(&store, 100);
        store.sync().unwrap();
        assert!(store.checkpoint_encode_count() > before, "an append must be encoded");
        // A sync with nothing new since encodes nothing again.
        let after = store.checkpoint_encode_count();
        store.sync().unwrap();
        assert_eq!(store.checkpoint_encode_count(), after);
    }
    let store = Store::open(config(&dir)).unwrap();
    assert_eq!(store.get_state_len("messages").unwrap(), Some(101));
    // The field registered in state-indexes.bin finds the late item.
    let late = store
        .query_state_index_eq("messages", "/metadata/channelId", "late", None, None).unwrap()
        .unwrap();
    assert_eq!(late, vec![100]);
}

#[test]
fn a_removed_or_replaced_file_is_written_again_with_nothing_changed() {
    let dir = TempDir::new().unwrap();
    let store = indexed_store(&dir, 200);
    store.sync().unwrap();
    let state_bin = dir.path().join("store").join("state.bin");
    let indexes_bin = dir.path().join("store").join("state-indexes.bin");
    let state_bytes = fs::read(&state_bin).unwrap();
    let index_bytes = fs::read(&indexes_bin).unwrap();

    fs::remove_file(&indexes_bin).unwrap();
    store.sync().unwrap();
    assert_eq!(fs::read(&indexes_bin).unwrap(), index_bytes);

    fs::write(&state_bin, b"short").unwrap();
    store.sync().unwrap();
    assert_eq!(fs::read(&state_bin).unwrap(), state_bytes);
    drop(store);

    let store = Store::open(config(&dir)).unwrap();
    assert_eq!(store.get_state_len("messages").unwrap(), Some(200));
}

#[test]
fn a_new_field_index_alone_is_saved() {
    let dir = TempDir::new().unwrap();
    {
        let store = indexed_store(&dir, 50);
        store.sync().unwrap();
        store
            .register_state_field_index("messages", "/text", FieldIndexKind::String)
            .unwrap();
        store.sync().unwrap();
    }
    let store = Store::open(config(&dir)).unwrap();
    let all = store
        .query_state_index_eq("messages", "/text", "x", None, None).unwrap()
        .unwrap();
    assert_eq!(all.len(), 50);
}

fn copy_store(from: &std::path::Path, to: &std::path::Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
        }
    }
}

/// A process that dies after a sync that skipped its encodes, or between
/// the writes of one, leaves files a reopen reads correctly: the copy taken
/// at each point stands for the disk at a crash there.
#[test]
fn a_crash_after_skipped_or_partial_saves_reopens_correctly() {
    let dir = TempDir::new().unwrap();
    let live = dir.path().join("store");
    let store = indexed_store(&dir, 300);
    store.sync().unwrap();
    store.sync().unwrap(); // skips both encodes
    let after_skip = dir.path().join("crash-after-skip");
    copy_store(&live, &after_skip);

    // Appends with no sync since: the log holds them, the metadata doesn't.
    for k in 0..5 {
        append_one(&store, 300 + k);
    }
    let unsynced = dir.path().join("crash-unsynced");
    copy_store(&live, &unsynced);

    // A sync that saved state.bin but died before state-indexes.bin: the
    // old index file beside the new state index.
    store.sync().unwrap();
    let torn = dir.path().join("crash-between-files");
    copy_store(&live, &torn);
    fs::copy(after_skip.join("state-indexes.bin"), torn.join("state-indexes.bin")).unwrap();
    drop(store);

    for (path, len) in [(&after_skip, 300usize), (&unsynced, 305), (&torn, 305)] {
        let store = Store::open(StoreConfig {
            path: path.clone(),
            blob_cache_size: 100,
            create_if_missing: false,
        })
        .unwrap();
        let got = store.get_state_len("messages").unwrap().unwrap();
        assert!(got == len || (path == &unsynced && got == 300), "{}: {got} items", path.display());
        // Whatever the index file held, a registration leaves a query exact.
        store
            .register_state_field_index("messages", "/metadata/channelId", FieldIndexKind::String)
            .unwrap();
        let late = store
            .query_state_index_eq("messages", "/metadata/channelId", "late", None, None).unwrap()
            .unwrap();
        assert_eq!(late.len(), got - 300, "{}", path.display());
        store.sync().unwrap();
    }
}

/// Past 1 MiB of checkpoints, a sync only fsyncs the log until the log has
/// grown by their size. A crash in between loses nothing: the open replays
/// the log, and the field indexes with it.
#[test]
fn a_large_checkpoint_is_saved_as_the_log_grows_not_at_each_sync() {
    let dir = TempDir::new().unwrap();
    let live = dir.path().join("store");
    let items = 100;
    let store = indexed_store(&dir, items);
    add_long_names(&store, 1100);
    store.sync().unwrap();
    let size = |name: &str| fs::metadata(live.join(name)).unwrap().len();
    let checkpoint = size("state.bin") + size("state-indexes.bin");
    assert!(checkpoint > 1 << 20, "setup: a checkpoint of {checkpoint} bytes");
    let saved = store.checkpoint_encode_count();
    for k in 0..20 {
        append_one(&store, items + k);
        store.sync().unwrap();
    }
    assert_eq!(store.checkpoint_encode_count(), saved, "20 small appends don't rewrite the files");

    let crashed = dir.path().join("crashed");
    copy_store(&live, &crashed);
    let reopened = Store::open(StoreConfig {
        path: crashed,
        blob_cache_size: 100,
        create_if_missing: false,
    })
    .unwrap();
    assert_eq!(reopened.get_state_len("messages").unwrap(), Some(items + 20));
    let late = reopened
        .query_state_index_eq("messages", "/metadata/channelId", "late", None, None)
        .unwrap()
        .expect("the replay keeps the index, with no new registration");
    assert_eq!(late, (items as u32..items as u32 + 20).collect::<Vec<_>>());

    store.append(RecordInput::raw("note", vec![0; checkpoint as usize])).unwrap();
    store.sync().unwrap();
    let grown = store.checkpoint_encode_count();
    assert!(grown > saved, "the log grew by the checkpoint's size: the files are saved");
    append_one(&store, items + 20);
    store.checkpoint().unwrap();
    assert!(store.checkpoint_encode_count() > grown, "checkpoint() saves them at once");

    store.register_state_field_index("messages", "/n", FieldIndexKind::Number).unwrap();
    let registered = store.checkpoint_encode_count();
    store.sync().unwrap();
    assert!(store.checkpoint_encode_count() > registered, "the log holds no registration to replay");
    for name in ["state.bin", "state-indexes.bin", "branches.bin"] {
        append_one(&store, 0);
        store.sync().unwrap();
        fs::remove_file(live.join(name)).unwrap();
        store.sync().unwrap();
        assert!(live.join(name).exists(), "a sync puts {name} back");
    }

    store.create_branch("side", None).unwrap();
    store.delete_branch("side").unwrap();
    let deleted = store.checkpoint_encode_count();
    store.sync().unwrap();
    assert!(store.checkpoint_encode_count() > deleted, "a deleted branch's heads leave state.bin");
}

/// A sync that leaves `state.bin` still saves `branches.bin`, which names the
/// newest state change. So an open misses that one if the log has lost it.
#[test]
fn an_open_refuses_without_a_state_change_that_a_sync_left_to_the_log() {
    let dir = TempDir::new().unwrap();
    let live = dir.path().join("store");
    let store = indexed_store(&dir, 100);
    add_long_names(&store, 1100);
    let side = store.create_branch("side", None).unwrap().id;
    let after_index = || {
        let file = fs::read(live.join("branches.bin")).unwrap();
        file.len() - 21 - u64::from_le_bytes(file[13..21].try_into().unwrap()) as usize
    };
    let log_len = || fs::metadata(live.join("records.log")).unwrap().len();
    store.sync().unwrap();
    let (saved, before_change) = (store.checkpoint_encode_count(), log_len());
    store.update_state_on(side, "messages", StateOperation::Append(b"\"late\"".to_vec())).unwrap();
    let before_note = log_len();
    store.append(RecordInput::raw("note", b"promised".to_vec())).unwrap();
    store.sync().unwrap();
    assert_eq!(store.checkpoint_encode_count(), saved, "setup: the sync left state.bin");
    assert_eq!(after_index(), 16);

    let open = |len: u64| {
        let path = dir.path().join(len.to_string());
        copy_store(&live, &path);
        fs::OpenOptions::new().write(true).open(path.join("records.log")).unwrap().set_len(len).unwrap();
        Store::open(StoreConfig { path, blob_cache_size: 100, create_if_missing: false })
    };
    for (len, notes) in [(log_len(), 1), (before_note, 0)] {
        let opened = open(len).unwrap();
        assert_eq!(opened.get_state_len_on(side, "messages").unwrap(), Some(101));
        assert_eq!(opened.get_records_by_type("note").len(), notes);
    }
    for len in [before_note - 1, before_change] {
        let refused = open(len).err();
        assert!(matches!(refused, Some(StoreError::Corruption(_))), "{len}: {refused:?}");
    }
    drop(store);
    assert_eq!(after_index(), 0, "state.bin holds it now");
}

/// An older `branches.bin`, as a copy or a crash between two saves leaves it,
/// names a state change that the log still holds, whatever came after it. So an
/// open says the same as it does without that name.
#[test]
fn the_name_in_an_older_branches_bin_never_refuses_a_whole_log() {
    let dir = TempDir::new().unwrap();
    let live = dir.path().join("store");
    let store = indexed_store(&dir, 100);
    add_long_names(&store, 1100);
    let side = store.create_branch("side", None).unwrap().id;
    let late = |branch| {
        store.update_state_on(branch, "messages", StateOperation::Append(b"\"late\"".to_vec())).unwrap();
    };
    store.sync().unwrap();
    late(side);
    store.sync().unwrap();
    let older = fs::read(live.join("branches.bin")).unwrap();
    let steps: [(&str, &dyn Fn()); 7] = [
        ("a later change", &|| append_one(&store, 100)),
        ("a later change on the branch it names", &|| late(side)),
        ("a save of all files", &|| store.checkpoint().unwrap()),
        ("a switch", &|| { store.switch_branch("side").unwrap(); }),
        ("a switch back", &|| { store.switch_branch("main").unwrap(); }),
        ("a new branch", &|| late(store.create_branch("next", None).unwrap().id)),
        // With or without the name, the log then holds a change that state.bin can't place.
        ("a change and a deletion", &|| { late(side); store.delete_branch("side").unwrap(); }),
    ];
    for (what, step) in steps {
        step();
        store.sync().unwrap();
        let [named, unnamed] = [&older[..], &older[..older.len() - 16]].map(|branches| {
            let path = dir.path().join(format!("{what} {}", branches.len()));
            copy_store(&live, &path);
            fs::write(path.join("branches.bin"), branches).unwrap();
            let opened = Store::open(StoreConfig { path, blob_cache_size: 100, create_if_missing: false });
            opened.err().map(|error| error.to_string())
        });
        assert_eq!(named, unnamed, "{what}");
        assert_eq!(named.is_some(), what == "a change and a deletion", "{what}: {named:?}");
    }
}

/// An open replays each update, so many small ones are saved too.
#[test]
fn ten_thousand_updates_are_saved_however_little_the_log_grew() {
    let dir = TempDir::new().unwrap();
    let store = indexed_store(&dir, 0);
    add_long_names(&store, 4000);
    store.sync().unwrap();
    let saved = store.checkpoint_encode_count();
    let count = || store.update_state("count", StateOperation::Set(b"1".to_vec())).unwrap();
    for _ in 0..9_999 {
        count();
    }
    store.sync().unwrap();
    assert_eq!(store.checkpoint_encode_count(), saved, "setup: the log hasn't grown by the files' size");
    count();
    store.sync().unwrap();
    assert!(store.checkpoint_encode_count() > saved);
}

#[test]
fn a_drop_saves_what_a_sync_left() {
    let dir = TempDir::new().unwrap();
    let store = indexed_store(&dir, 100);
    add_long_names(&store, 1100);
    store.sync().unwrap();
    let state_bin = dir.path().join("store").join("state.bin");
    let before = fs::read(&state_bin).unwrap();
    append_one(&store, 100);
    store.sync().unwrap();
    assert!(fs::read(&state_bin).unwrap() == before, "setup: the sync left state.bin as it was");
    drop(store);
    assert!(fs::read(&state_bin).unwrap() != before);
}

/// Not a check: prints what a sync costs on a large indexed slot, with
/// nothing changed and after one append. `cargo test --release --test
/// sync_skips_unchanged_metadata -- --ignored --nocapture`.
#[test]
#[ignore]
fn sync_cost_on_a_large_slot() {
    let items: usize = std::env::var("SYNC_COST_ITEMS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(300_000);
    let dir = TempDir::new().unwrap();
    let store = indexed_store(&dir, items);
    store.sync().unwrap();
    let rounds = 20;
    let t = Instant::now();
    for _ in 0..rounds {
        store.sync().unwrap();
    }
    let idle = t.elapsed().as_secs_f64() * 1000.0 / rounds as f64;
    let t = Instant::now();
    for k in 0..rounds {
        append_one(&store, items + k);
        store.sync().unwrap();
    }
    let append = t.elapsed().as_secs_f64() * 1000.0 / rounds as f64;
    let indexes = fs::metadata(dir.path().join("store").join("state-indexes.bin"))
        .unwrap()
        .len();
    println!(
        "SYNC_COST items={items} state-indexes.bin={indexes} bytes: unchanged sync {idle:.2} ms, \
         append+sync {append:.2} ms"
    );
}
