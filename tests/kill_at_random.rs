//! A writer killed at any moment loses no call that returned, synced or not:
//! each write is in the log before its call returns, and an open replays it.
//!
//! A child applies a sequence of random calls that its seed determines, and
//! says when each has returned. The parent kills it, opens a copy of what it
//! left, and compares that with the same sequence, with or without the call
//! that the kill interrupted. These tests cover process death, not power loss.

use chronicle::{
    BranchId, FieldIndexKind, StateOperation, StateRegistration, StateStrategy, Store, StoreConfig,
    StoreError,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};
use tempfile::TempDir;

const SLOTS: [&str; 2] = ["items", "notes"];
const CHANNELS: usize = 4;
/// The child syncs once in this many calls.
const SYNC_EVERY: u64 = 8;
const LIMIT: Duration = Duration::from_secs(60);

/// SplitMix64.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }
}

#[derive(Debug)]
enum Op {
    Write { branch: String, slot: &'static str, operation: StateOperation },
    Fork { name: String, from: String },
    Switch(String),
    Delete(String),
    Retune(u64),
}

type Slots = BTreeMap<&'static str, Vec<Value>>;

/// What a store holds, as its callers see it.
#[derive(Clone, PartialEq)]
struct Model {
    branches: BTreeMap<String, Slots>,
    current: String,
}

impl Model {
    fn new() -> Self {
        let slots = SLOTS.iter().map(|slot| (*slot, Vec::new())).collect();
        Self {
            branches: BTreeMap::from([("main".to_string(), slots)]),
            current: "main".to_string(),
        }
    }

    /// The write number `at` of the sequence `seed` gives, for a store that
    /// holds this.
    fn op(&self, seed: u64, at: u64) -> Op {
        let mut random = Random(seed.wrapping_mul(1_000_003) ^ at.wrapping_mul(7_919));
        let names: Vec<&String> = self.branches.keys().collect();
        let idle: Vec<&String> =
            names.iter().copied().filter(|name| *name != "main" && **name != self.current).collect();
        match random.below(100) {
            0..=2 if names.len() < 5 => {
                return Op::Fork {
                    name: format!("b{at}"),
                    from: names[random.below(names.len())].clone(),
                }
            }
            3..=4 if !idle.is_empty() => return Op::Delete(idle[random.below(idle.len())].clone()),
            5..=7 => return Op::Switch(names[random.below(names.len())].clone()),
            8 => return Op::Retune(2 + random.below(6) as u64),
            _ => {}
        }
        let branch = match random.below(5) {
            0 => names[random.below(names.len())].clone(),
            _ => self.current.clone(),
        };
        let slot = SLOTS[random.below(SLOTS.len())];
        let len = self.branches[&branch][slot].len();
        let kind = random.below(20);
        // `at` makes each write's value its own, so one store matches one
        // place in the sequence.
        let mut item = || {
            json!({
                "at": at,
                "n": random.below(50),
                "channel": format!("c{}", random.below(CHANNELS)),
                "text": "x".repeat(random.below(400)),
            })
        };
        let operation = match kind {
            0 if len > 0 => StateOperation::Edit { index: at as usize % len, new_value: bytes(&item()) },
            1 if len > 4 => {
                let start = at as usize % len;
                StateOperation::Redact { start, end: (start + 3).min(len) }
            }
            2 => StateOperation::Set(bytes(&json!([item(), item(), item()]))),
            3..=5 => StateOperation::AppendMany((0..3).map(|_| bytes(&item())).collect()),
            _ => StateOperation::Append(bytes(&item())),
        };
        Op::Write { branch, slot, operation }
    }

    fn apply(&mut self, op: &Op) {
        match op {
            Op::Write { branch, slot, operation } => {
                let items = self.branches.get_mut(branch).unwrap().get_mut(slot).unwrap();
                match operation {
                    StateOperation::Append(item) => items.push(parse(item)),
                    StateOperation::AppendMany(many) => items.extend(many.iter().map(|item| parse(item))),
                    StateOperation::Edit { index, new_value } => items[*index] = parse(new_value),
                    StateOperation::Redact { start, end } => {
                        items.drain(start..end);
                    }
                    StateOperation::Set(value) => *items = serde_json::from_slice(value).unwrap(),
                    other => unreachable!("{other:?}"),
                }
            }
            Op::Fork { name, from } => {
                self.branches.insert(name.clone(), self.branches[from].clone());
            }
            Op::Switch(name) => self.current = name.clone(),
            Op::Delete(name) => {
                self.branches.remove(name);
            }
            Op::Retune(_) => {}
        }
    }
}

fn bytes(value: &Value) -> Vec<u8> {
    serde_json::to_vec(value).unwrap()
}

fn parse(item: &[u8]) -> Value {
    serde_json::from_slice(item).unwrap()
}

fn log_strategy(every: u64) -> StateStrategy {
    StateStrategy::AppendLog { delta_snapshot_every: every, full_snapshot_every: 3 }
}

fn apply(store: &Store, op: &Op) {
    match op {
        Op::Write { branch, slot, operation } => {
            let branch = store.get_branch(branch).unwrap().id;
            store.update_state_on(branch, slot, operation.clone()).unwrap();
        }
        Op::Fork { name, from } => {
            store.create_branch(name, Some(from)).unwrap();
        }
        Op::Switch(name) => {
            store.switch_branch(name).unwrap();
            register_indexes(store);
        }
        Op::Delete(name) => store.delete_branch(name).unwrap(),
        Op::Retune(every) => store.update_state_strategy("items", log_strategy(*every)).unwrap(),
    }
}

/// Registers what a host does for the branch it is on.
fn register_indexes(store: &Store) {
    let branch = store.current_branch().id;
    for slot in SLOTS {
        store.register_state_field_index_on(branch, slot, "/n", FieldIndexKind::Number).unwrap();
        store.register_state_field_index_on(branch, slot, "/channel", FieldIndexKind::String).unwrap();
    }
}

/// `large` adds a list that no write touches, whose index takes
/// state-indexes.bin past 1 MiB: a store may save larger files less often.
fn create(path: &Path, large: bool) {
    let store = Store::create(config(path)).unwrap();
    if large {
        store
            .register_state(StateRegistration {
                id: "ballast".into(),
                strategy: log_strategy(4),
                initial_value: None,
            })
            .unwrap();
        let items: Vec<Value> = (0..40_000).map(|n| json!({ "n": n })).collect();
        store.update_state("ballast", StateOperation::Set(bytes(&json!(items)))).unwrap();
        store.register_state_field_index("ballast", "/n", FieldIndexKind::Number).unwrap();
        store.sync().unwrap();
        assert!(fs::metadata(path.join("state-indexes.bin")).unwrap().len() > 1 << 20);
    }
    for slot in SLOTS {
        store
            .register_state(StateRegistration {
                id: slot.into(),
                strategy: log_strategy(4),
                initial_value: None,
            })
            .unwrap();
    }
}

fn config(path: &Path) -> StoreConfig {
    StoreConfig { path: path.to_owned(), ..Default::default() }
}

/// A child that another test spawns shares this process's open files until it
/// execs, so a store closed a moment ago can still be locked for that moment.
fn open(path: &Path) -> Store {
    let started = Instant::now();
    loop {
        match Store::open(config(path)) {
            Err(StoreError::Locked) if started.elapsed() < Duration::from_secs(5) => {
                std::thread::sleep(Duration::from_millis(5))
            }
            opened => return opened.unwrap(),
        }
    }
}

/// A search may say that it has no index (`None`), but never answer wrong.
fn check_searches(store: &Store, branch: BranchId, slot: &str, items: &[Value], registered: bool) {
    let check = |what: &str, found: Option<Vec<u32>>, expected: Vec<u32>| match found {
        Some(found) => assert_eq!(found, expected, "{what} of {slot} on {branch:?}"),
        None => assert!(!registered, "no index on {what} of {slot} on {branch:?}"),
    };
    let mut by_n: Vec<u32> = (0..items.len() as u32).collect();
    by_n.sort_by_key(|at| items[*at as usize]["n"].as_u64());
    check("/n", store.query_state_index_range_on(branch, slot, "/n", None, None, None, None, false), by_n);
    for channel in 0..CHANNELS {
        let channel = format!("c{channel}");
        let expected =
            (0..items.len() as u32).filter(|at| items[*at as usize]["channel"] == channel.as_str()).collect();
        let found = store.query_state_index_eq_on(branch, slot, "/channel", &channel, None, None);
        check("/channel", found, expected);
    }
}

/// Opens the store at `path` and reads all of it, checking the searches
/// before and after the indexes are registered as a host does at start.
fn read(path: &Path) -> Model {
    let store = open(path);
    let mut branches = BTreeMap::new();
    for branch in store.list_branches() {
        let mut slots = Slots::new();
        for slot in SLOTS {
            let items: Vec<Value> = store
                .get_state_on(branch.id, slot)
                .unwrap()
                .map(|value| serde_json::from_slice(&value).unwrap())
                .unwrap_or_default();
            let len = store.get_state_len_on(branch.id, slot).unwrap().unwrap_or(0);
            assert_eq!(len, items.len(), "length of {slot} on {}", branch.name);
            check_searches(&store, branch.id, slot, &items, false);
            slots.insert(slot, items);
        }
        branches.insert(branch.name, slots);
    }
    let current = store.current_branch();
    register_indexes(&store);
    for (slot, items) in &branches[&current.name] {
        check_searches(&store, current.id, slot, items, true);
    }
    Model { branches, current: current.name }
}

fn copy_dir(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// The child's side of `kill`. Without its environment, as in a plain run of
/// the suite, this does nothing.
#[test]
fn killed_child() {
    let Some(root) = std::env::var_os("CHRONICLE_KILL_ROOT") else {
        return;
    };
    let root = Path::new(&root);
    let number = |name: &str| std::env::var(name).unwrap().parse::<u64>().unwrap();
    let (seed, from) = (number("CHRONICLE_KILL_SEED"), number("CHRONICLE_KILL_FROM"));
    let store = root.join("store");
    let mut acks = fs::OpenOptions::new().create(true).append(true).open(root.join("acks")).unwrap();
    let mut acknowledge = |at: u64| acks.write_all(&at.to_le_bytes()).unwrap();
    let started = Instant::now();

    if std::env::var_os("CHRONICLE_KILL_REOPENING").is_some() {
        acknowledge(from);
        while started.elapsed() < LIMIT {
            register_indexes(&open(&store));
        }
        return;
    }

    let mut model = Model::new();
    for at in 0..from {
        model.apply(&model.op(seed, at));
    }
    let store = open(&store);
    register_indexes(&store);
    acknowledge(from);
    for at in from.. {
        let op = model.op(seed, at);
        apply(&store, &op);
        model.apply(&op);
        acknowledge(at + 1);
        if (at + 1) % SYNC_EVERY == 0 {
            store.sync().unwrap();
        }
        if started.elapsed() > LIMIT {
            return;
        }
    }
}

/// Runs the child until `after` it has begun, kills it, and returns how many
/// calls of the sequence had returned.
fn kill(root: &Path, seed: u64, from: u64, reopening: bool, after: Duration) -> u64 {
    let acks = root.join("acks");
    let _ = fs::remove_file(&acks);
    let errors = root.join("stderr");
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "killed_child", "--nocapture"])
        .env("CHRONICLE_KILL_ROOT", root)
        .env("CHRONICLE_KILL_SEED", seed.to_string())
        .env("CHRONICLE_KILL_FROM", from.to_string())
        .stdout(Stdio::null())
        .stderr(fs::File::create(&errors).unwrap());
    if reopening {
        command.env("CHRONICLE_KILL_REOPENING", "1");
    }
    let mut child = command.spawn().unwrap();
    let started = Instant::now();
    let mut ended = None;
    while ended.is_none() && started.elapsed() < LIMIT && fs::metadata(&acks).map_or(true, |file| file.len() < 8) {
        std::thread::sleep(Duration::from_millis(1));
        ended = child.try_wait().unwrap();
    }
    std::thread::sleep(after);
    let ended = ended.or(child.try_wait().unwrap());
    let _ = child.kill();
    child.wait().unwrap();
    assert!(
        ended.is_none(),
        "seed {seed}: the child ended by itself after write {from}: {}",
        fs::read_to_string(&errors).unwrap_or_default()
    );
    let acks = fs::read(&acks).unwrap();
    u64::from_le_bytes(*acks.chunks_exact(8).last().expect("the child began").first_chunk().unwrap())
}

#[test]
fn a_writer_killed_at_any_moment_loses_no_call_that_returned() {
    let number = |name: &str, default: u64| {
        std::env::var(name).map_or(default, |value| value.parse().unwrap())
    };
    let first = number("CHRONICLE_KILL_FIRST_SEED", 1);
    for seed in first..first + number("CHRONICLE_KILL_SEEDS", 2) {
        let root = TempDir::new().unwrap();
        let large = seed % 2 == 0;
        create(&root.path().join("store"), large);
        // The calls that save a large store's files take longer.
        let longest = if large { 500_000 } else { 60_000 };
        let mut random = Random(!seed);
        let mut model = Model::new();
        let mut at = 0;
        for round in 0..number("CHRONICLE_KILL_ROUNDS", 15) {
            let after = Duration::from_micros(random.below(longest) as u64);
            let returned = kill(root.path(), seed, at, false, after);
            for _ in 0..random.below(3) {
                let after = Duration::from_micros(random.below(30_000) as u64);
                kill(root.path(), seed, at, true, after);
            }
            // Read a copy, so the next writer opens what the kill left.
            let copy = root.path().join("copy");
            let _ = fs::remove_dir_all(&copy);
            copy_dir(&root.path().join("store"), &copy);
            let found = read(&copy);
            while at < returned || found != model {
                assert!(
                    at <= returned,
                    "seed {seed}, round {round}: the store holds neither the {returned} calls \
                     that returned nor those and the one after them"
                );
                model.apply(&model.op(seed, at));
                at += 1;
            }
        }
    }
}

/// `sync` saves state.bin, then state-indexes.bin, then branches.bin, so a
/// crash can leave the first of them new and the others old. The log is
/// always ahead of them all, by however much was written since they were saved.
#[test]
fn old_and_new_checkpoints_open_to_the_same_store() {
    for seed in 0..12 {
        let root = TempDir::new().unwrap();
        let dir = |name: &str| root.path().join(name);
        create(&dir("store"), false);
        let mut model = Model::new();

        let store = open(&dir("store"));
        register_indexes(&store);
        for at in 0..60 {
            let op = model.op(seed, at);
            apply(&store, &op);
            model.apply(&op);
        }
        drop(store);
        copy_dir(&dir("store"), &dir("old"));

        // Writes alone, which are all that the log can give back, and then
        // one call that saves before it returns, or a close.
        let store = open(&dir("store"));
        register_indexes(&store);
        for at in 60..400 {
            let op = model.op(seed, at);
            if matches!(op, Op::Write { .. }) {
                apply(&store, &op);
                model.apply(&op);
            }
        }
        let before = model.clone();
        let other = model.branches.keys().find(|name| *name != "main" && **name != model.current).cloned();
        let last = match (seed % 4, other) {
            (0, _) => Some(Op::Fork { name: "last".into(), from: model.current.clone() }),
            (1, Some(other)) => Some(Op::Switch(other)),
            (2, Some(other)) => Some(Op::Delete(other)),
            _ => None,
        };
        match &last {
            Some(op) => {
                apply(&store, op);
                model.apply(op);
                copy_dir(&dir("store"), &dir("new"));
                drop(store);
            }
            None => {
                drop(store);
                copy_dir(&dir("store"), &dir("new"));
            }
        }

        for (mix, new) in [
            ("all old", &[][..]),
            ("state.bin new", &["state.bin"][..]),
            ("branches.bin old", &["state.bin", "state-indexes.bin"][..]),
            ("all new", &["state.bin", "state-indexes.bin", "branches.bin"][..]),
            ("state-indexes.bin alone new", &["state-indexes.bin"][..]),
        ] {
            let mixed = dir("mixed");
            let _ = fs::remove_dir_all(&mixed);
            copy_dir(&dir("new"), &mixed);
            for file in ["state.bin", "state-indexes.bin", "branches.bin"] {
                // A release that keeps no such file leaves none to mix.
                let old = dir("old").join(file);
                if !new.contains(&file) && old.exists() {
                    fs::copy(old, mixed.join(file)).unwrap();
                }
            }
            let found = read(&mixed);
            assert!(
                found == model || (last.is_some() && found == before),
                "seed {seed}, {mix}: the open lost or changed a write (last call: {last:?})"
            );
        }
    }
}
