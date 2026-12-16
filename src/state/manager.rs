//! State manager with disk-based chain traversal and LRU cache.
//!
//! Chain traversal uses file offsets stored in each update record,
//! eliminating the need to keep all updates in memory. An LRU cache
//! stores recently reconstructed states for fast repeated access.

use super::cache::{reserialized, Item, SharedCache, StateBytes, StateItems};
use super::tracked::Tracked;
use super::field_index::{self, ChunkValues, FieldIndexKind, FieldIndexes};
use crate::atomic_file::Checkpoint;
use crate::error::{Result, StoreError};
use crate::records::RecordLog;
use crate::types::{
    BranchId, StateOperation, StateRegistration, StateStrategy, StateUpdateRecord, TreeOp,
    TreeState,
};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::Read;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Magic bytes for state index file.
const STATE_INDEX_MAGIC: &[u8; 4] = b"STI\0";

/// Current state index format version.
const STATE_INDEX_VERSION: u8 = 2; // Bumped for new format

/// Default cache size (number of states).
const DEFAULT_CACHE_SIZE: usize = 1000;

const COUNT_CHECKS_MAGIC: &[u8; 4] = b"SCC\0";

/// Version of the saved count checks, the section of `state.bin` after the
/// index. A saved check says how many items the value at a head offset holds
/// as this release reads it: how it rebuilds a value from its chain, and how
/// it counts a value's items (`checked_item_count`). Raise this with any
/// change to either, so that checks another reading saved are dropped whole
/// at load.
const COUNT_CHECK_VERSION: u8 = 1;

pub(crate) fn is_non_append_change(op: &StateOperation) -> bool {
    matches!(
        op,
        StateOperation::Redact { .. }
            | StateOperation::Edit { .. }
            | StateOperation::Set(_)
            | StateOperation::Delta { .. }
    )
}

fn replaced_item_count(data: &[u8]) -> Option<usize> {
    if data.is_empty() {
        Some(0)
    } else {
        super::operations::json_array_len(data)
    }
}

/// The most bytes of materialized states that the byte cache keeps. A larger
/// value is read from the log each time.
const MAX_CACHED_BYTES: usize = 64 << 20;

/// What `StateManager::lookup_state_items` found for a state.
enum ItemsLookup {
    /// The state has no value on the branch.
    NoValue,
    /// The state's value isn't a JSON array; the deserialization error.
    NotArray(String),
    /// The state's items.
    Items(Arc<StateItems>),
}

/// What `StateManager::checked_item_count` found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ItemCount {
    NoHead,
    Counted(usize),
    Moved,
}

/// What a session knows of one chain head's `item_count`. See
/// `StateManager::counts`.
#[derive(Clone, Copy, Debug)]
struct CountCheck {
    /// The head offset this holds for. A head that has moved past it is
    /// unchecked again.
    at: u64,
    /// Whether the count is the number of items the state's value holds.
    /// False where the session read the value to count it and the value
    /// didn't materialize as a JSON array (an item that isn't JSON, a value
    /// of another type, an Edit past the end): there is nothing to count,
    /// and the value isn't read for a count again while this holds.
    exact: bool,
}

#[derive(Debug, Serialize, Deserialize)]
struct SavedCountCheck {
    branch: BranchId,
    state_id: String,
    at: u64,
    count: usize,
    exact: bool,
}

/// What type of snapshot is needed for a state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnapshotNeeded {
    /// A delta snapshot (stores items since last delta/full snapshot).
    Delta,
    /// A full snapshot (stores entire state).
    Full,
}

/// Statistics about compaction potential for a state.
#[derive(Clone, Debug)]
pub struct CompactionStats {
    /// Operations since the last full snapshot.
    pub ops_since_last_full_snapshot: u64,
    /// Offset of the last full snapshot (if any).
    pub last_full_snapshot_offset: Option<u64>,
    /// Offset of the last delta snapshot (if any).
    pub last_delta_snapshot_offset: Option<u64>,
    /// Number of delta snapshots since the last full snapshot.
    pub delta_snapshots_since_full: u64,
}

/// Detailed chain statistics for compaction analysis.
#[derive(Clone, Debug)]
pub struct ChainStats {
    /// Total number of operations in the chain.
    pub total_operations: u64,
    /// Operations that are before the most recent full snapshot.
    pub operations_before_snapshot: u64,
    /// Total bytes used by all operations.
    pub total_bytes: u64,
    /// Bytes used by operations before the most recent full snapshot.
    pub bytes_before_snapshot: u64,
    /// Whether the chain has at least one full snapshot.
    pub has_full_snapshot: bool,
}

/// Tracks the chain head for a single state.
///
/// **Wire-format constraint:** heads are persisted via `rmp_serde::to_vec`
/// (compact mode), which encodes structs as *positional arrays* — field order
/// IS the on-disk format, and there are no field names to disambiguate.
/// Append new fields at the END only, with `#[serde(default)]` (serde fills
/// defaults for missing trailing elements); inserting or reordering fields
/// silently misparses every existing store's index. See
/// `test_state_chain_head_trailing_fields_default` for the compat guarantee.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StateChainHead {
    /// File offset of the most recent update record.
    pub head_offset: u64,

    /// Number of operations since last delta snapshot (for AppendLog).
    pub ops_since_delta_snapshot: u64,

    /// Number of delta snapshots since last full snapshot.
    pub delta_snapshots_since_full: u64,

    /// File offset of most recent delta snapshot.
    pub last_delta_snapshot_offset: Option<u64>,

    /// File offset of most recent full snapshot.
    pub last_full_snapshot_offset: Option<u64>,

    /// Whether a Redact, an Edit, a Set or a Delta lies in this state's chain
    /// since its last full snapshot. While true, an `append_log` state takes no delta
    /// snapshot. Any full snapshot clears it. A head an earlier release saved
    /// may hold false with such a change in its chain. When a delta snapshot
    /// comes due across such a change, the store takes a full one instead;
    /// where the change already lies behind a delta snapshot that release
    /// took, the store goes on taking delta snapshots, which keep the reading
    /// that delta gives.
    #[serde(default)]
    pub has_non_append_since_snapshot: bool,

    /// Current number of items in the state (kept for
    /// `get_state_len`). Updated on each Append (+1), Redact (minus the items of
    /// `[start, end)` that exist: both ends clamped to the count), a full
    /// Snapshot or a Set or Delta of an array (=its length), and a Set or Delta
    /// with no bytes (=0). Exact for an AppendLog written with its own operations
    /// (Appends, Edits, Redacts, and Sets, Deltas and Snapshots of arrays),
    /// except a count an older build stored before Redacts were clamped or before
    /// Deltas and empty replaces were counted: loading keeps a stored count as it
    /// is, so that one can stay wrong until a full Snapshot or an array Set or
    /// Delta counts the items again, or a length read of an append log or a
    /// batched append counts them (see `StateManager::checked_item_count`).
    /// A `DeltaSnapshot` leaves the count
    /// as it is: the store's own restate items already counted, and one a
    /// caller writes may hold others. For Tree states it is an estimate between
    /// full snapshots (an overwrite counts as an insert, and a remove as a
    /// removal whether or not the path existed) and is corrected from the
    /// snapshot bytes at each full. Snapshot spacing does NOT read this field —
    /// it reads `item_count_at_last_full`, which is always stamped from parsed
    /// snapshot bytes and therefore exact.
    #[serde(default)]
    pub item_count: usize,

    /// Item count captured at the most recent full snapshot, stamped from the
    /// parsed snapshot bytes (exact — not the running estimate above).
    /// Size-aware full-snapshot spacing compares ops-since-full against this
    /// so that growing states snapshot on doubling (amortized-linear disk)
    /// instead of on a fixed interval (quadratic disk, see issue #11).
    /// Defaults to 0 on legacy indexes, leaving the configured-interval floor
    /// in charge (the old cadence, to within one op at the boundary) until the
    /// first full snapshot stamps a baseline.
    #[serde(default)]
    pub item_count_at_last_full: usize,
}

/// Chain heads for every `(branch, state)` pair, grouped by branch.
///
/// Grouping by branch is what keeps branch operations proportional to the
/// branch involved rather than to the whole store: forking copies one
/// branch's map (or just the selected entries of it), dropping a branch
/// removes one entry, and neither scans the heads of any other branch. The
/// per-branch map is ordered so that a state-id prefix selects a contiguous
/// range.
///
/// **On-disk format:** unchanged. This serializes as the flat
/// `(branch_id, state_id) -> head` map that `state.bin` has always held
/// (the format a `HashMap<(BranchId, String), StateChainHead>` produces), and
/// deserializes from it — see `test_state_index_wire_format_is_flat_map`.
#[derive(Clone, Debug, Default)]
pub struct BranchHeads {
    by_branch: HashMap<BranchId, BTreeMap<String, StateChainHead>>,
}

impl BranchHeads {
    /// Head of `state_id` on `branch`, if it has one.
    pub fn get(&self, branch: BranchId, state_id: &str) -> Option<&StateChainHead> {
        self.by_branch.get(&branch)?.get(state_id)
    }

    /// Mutable head of `state_id` on `branch`, if it has one.
    pub fn get_mut(&mut self, branch: BranchId, state_id: &str) -> Option<&mut StateChainHead> {
        self.by_branch.get_mut(&branch)?.get_mut(state_id)
    }

    /// Insert or replace the head for `(branch, state_id)`.
    pub fn insert(
        &mut self,
        (branch, state_id): (BranchId, String),
        head: StateChainHead,
    ) -> Option<StateChainHead> {
        self.by_branch.entry(branch).or_default().insert(state_id, head)
    }

    /// All heads of one branch, ordered by state id.
    pub fn branch(&self, branch: BranchId) -> Option<&BTreeMap<String, StateChainHead>> {
        self.by_branch.get(&branch)
    }

    /// Remove every head of `branch`, returning them.
    pub fn remove_branch(&mut self, branch: BranchId) -> Option<BTreeMap<String, StateChainHead>> {
        self.by_branch.remove(&branch)
    }

    /// Every head in the index.
    pub fn iter(&self) -> impl Iterator<Item = ((BranchId, &String), &StateChainHead)> {
        self.by_branch.iter().flat_map(|(branch, heads)| {
            heads.iter().map(move |(state_id, head)| ((*branch, state_id), head))
        })
    }

    /// Total number of heads across all branches.
    pub fn len(&self) -> usize {
        self.by_branch.values().map(|heads| heads.len()).sum()
    }

    /// Whether the index holds no heads at all.
    pub fn is_empty(&self) -> bool {
        self.by_branch.values().all(|heads| heads.is_empty())
    }
}

impl Serialize for BranchHeads {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        // Entry-by-entry this makes the same serializer calls as
        // `HashMap<(BranchId, String), StateChainHead>`. The entry count is
        // passed explicitly: the nested iterator has no exact size hint, and
        // MessagePack needs the map length up front.
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(Some(self.len()))?;
        for (key, head) in self.iter() {
            map.serialize_entry(&key, head)?;
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for BranchHeads {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct HeadsVisitor;

        impl<'de> serde::de::Visitor<'de> for HeadsVisitor {
            type Value = BranchHeads;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a map of (branch_id, state_id) to chain head")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<BranchHeads, A::Error> {
                let mut heads = BranchHeads::default();
                while let Some((key, head)) =
                    map.next_entry::<(BranchId, String), StateChainHead>()?
                {
                    heads.insert(key, head);
                }
                Ok(heads)
            }
        }

        deserializer.deserialize_map(HeadsVisitor)
    }
}

/// Which of a parent branch's states a new branch inherits.
///
/// A state is selected if its id equals one of `state_ids` or starts with one
/// of `state_prefixes`. An empty selection selects nothing. Ids that name no
/// state, or a state with no value on the parent, are ignored: there is
/// nothing to inherit and the state reads as empty on the child either way.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StateSelection {
    /// Exact state ids to inherit.
    pub state_ids: Vec<String>,
    /// State-id prefixes to inherit.
    pub state_prefixes: Vec<String>,
}

impl StateSelection {
    /// Whether `state_id` is covered by this selection.
    pub fn matches(&self, state_id: &str) -> bool {
        self.state_ids.iter().any(|id| id == state_id)
            || self.state_prefixes.iter().any(|p| state_id.starts_with(p.as_str()))
    }
}

/// In-memory state index (small - just heads and strategies).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct StateIndex {
    /// Chain heads per (branch_id, state_id).
    pub heads: BranchHeads,

    /// Registered state strategies.
    pub strategies: HashMap<String, StateStrategy>,
}

/// State manager handles per-state chains and reconstruction.
///
/// Uses disk-based chain traversal (no in-memory update storage)
/// with an LRU cache for frequently accessed states.
pub struct StateManager {
    /// Path to state index file.
    path: PathBuf,

    /// Last successfully published checkpoint, never seeded just by loading.
    checkpoint: Checkpoint,

    /// In-memory index (just heads + strategies, very small).
    index: Tracked<StateIndex>,

    /// LRU cache for reconstructed states (serialized bytes).
    ///
    /// All three caches are keyed per `(branch, state)` and validated by
    /// `head_offset`, and all three share a value between branches whose
    /// head for the state is at the same offset — see `state::cache`.
    cache: RwLock<SharedCache<StateBytes>>,

    /// LRU cache for per-item byte spans of array-shaped states.
    /// Populated lazily by `get_state_items`, then kept current across
    /// Append/Edit/Redact writes by deriving the next value from the cached
    /// one (`record_update_with`) instead of being dropped and re-read.
    items_cache: RwLock<SharedCache<StateItems>>,

    /// LRU cache for decoded Tree states. Populated lazily by
    /// `get_tree_state`; same key scheme and head_offset validity as above.
    tree_cache: RwLock<SharedCache<TreeState>>,

    /// Reference to record log for disk-based chain traversal.
    log: Option<Arc<RecordLog>>,

    /// The fields each branch may search, saved in their own file
    /// (`state-indexes.bin`) when a registration changes. A search reads the
    /// values it needs (see `field_index`), and no write touches this.
    field_indexes: Tracked<FieldIndexes>,

    /// `state-indexes.bin`, beside `path`.
    field_index_path: PathBuf,

    /// Branches that were deleted since the last `purge_retired_branches`.
    /// Their chain heads stay in `index` (and so in the next `state.bin`)
    /// until the store has durably recorded the deletion — see
    /// `retire_branch`.
    retired_branches: parking_lot::Mutex<Vec<BranchId>>,

    /// What this store knows of each head's `item_count`, per branch and
    /// state. A head created or counted in this session has an entry, which
    /// follows the head while every write keeps the count exact (an Append,
    /// an AppendMany, an Edit, a Redact, a Set, Delta or full Snapshot of an
    /// array, the store's own snapshots), and so does a head loaded with the
    /// check that `state.bin` saved for it. A head another write left
    /// uncounted (a `DeltaSnapshot` the caller wrote, a value that isn't an
    /// array) and a head installed from elsewhere have none, as their count
    /// may be off: a release before 0.5.0 stored some counts wrong, and
    /// loading keeps a stored count as it is. A length read of an append log
    /// and a batched append count such a head's items (`checked_item_count`),
    /// and the batched calls' head-record fast paths serve only an exact
    /// entry.
    ///
    /// Saved in `state.bin`, as a section after the index, and not as a field
    /// of the head: a head saved with one more field would make releases that
    /// predate it refuse `state.bin`, as their decoder rejects a head longer
    /// than the fields they know, while each release reads the index and
    /// nothing after it. At load an entry is kept only where the loaded head
    /// has its offset and its count. The value at a saved head's offset
    /// doesn't change: `state.bin` is saved only after the log is synced,
    /// the open cuts only a torn last record, and a head past the log's end
    /// fails the open. So such a head holds what the entry counted.
    counts: Tracked<HashMap<BranchId, HashMap<String, CountCheck>>>,

    /// Number of times a state value was rebuilt from the log
    /// (`reconstruct_from_disk`). Everything served from a cache — this
    /// branch's own entry or one shared with another branch — leaves it
    /// untouched, which makes it the observable for "this read did not
    /// re-materialize".
    reconstructions: AtomicU64,

    /// How many times `save` encoded `state.bin` or the field indexes (see
    /// `checkpoint_encode_count`).
    checkpoint_encodes: AtomicU64,

    /// Code a test runs once at a named point of a read (see
    /// `run_test_hook`), so it can land a write or a count there, as another
    /// thread can.
    #[cfg(test)]
    test_hooks: parking_lot::Mutex<HashMap<&'static str, Box<dyn FnOnce(&StateManager) + Send>>>,
}

impl StateManager {
    /// Create a new state manager.
    pub fn new(path: impl AsRef<Path>) -> Result<Self> {
        Self::with_cache_size(path, DEFAULT_CACHE_SIZE)
    }

    /// Create a new state manager with custom cache size.
    pub fn with_cache_size(path: impl AsRef<Path>, cache_size: usize) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let cache_size = NonZeroUsize::new(cache_size.max(1)).unwrap();

        Ok(Self {
            path: path.clone(),
            checkpoint: Checkpoint::default(),
            index: Tracked::new(StateIndex::default()),
            cache: RwLock::new(SharedCache::bounded(cache_size, MAX_CACHED_BYTES, |value| value.data.len())),
            items_cache: RwLock::new(SharedCache::new(cache_size)),
            tree_cache: RwLock::new(SharedCache::new(cache_size)),
            log: None,
            field_indexes: Tracked::new(FieldIndexes::default()),
            field_index_path: path.with_file_name("state-indexes.bin"),
            retired_branches: parking_lot::Mutex::new(Vec::new()),
            counts: Tracked::new(HashMap::new()),
            reconstructions: AtomicU64::new(0),
            checkpoint_encodes: AtomicU64::new(0),
            #[cfg(test)]
            test_hooks: parking_lot::Mutex::new(HashMap::new()),
        })
    }

    /// Set the record log reference for disk-based traversal.
    pub fn set_log(&mut self, log: Arc<RecordLog>) {
        self.log = Some(log);
    }

    /// Load state manager from file.
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        Self::load_with_cache_size(path, DEFAULT_CACHE_SIZE)
    }

    /// Load state manager from file with custom cache size.
    pub fn load_with_cache_size(path: impl AsRef<Path>, cache_size: usize) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let cache_size = NonZeroUsize::new(cache_size.max(1)).unwrap();

        let manager = Self {
            path: path.clone(),
            checkpoint: Checkpoint::default(),
            index: Tracked::new(StateIndex::default()),
            cache: RwLock::new(SharedCache::bounded(cache_size, MAX_CACHED_BYTES, |value| value.data.len())),
            items_cache: RwLock::new(SharedCache::new(cache_size)),
            tree_cache: RwLock::new(SharedCache::new(cache_size)),
            log: None,
            field_indexes: Tracked::new(FieldIndexes::default()),
            field_index_path: path.with_file_name("state-indexes.bin"),
            retired_branches: parking_lot::Mutex::new(Vec::new()),
            counts: Tracked::new(HashMap::new()),
            reconstructions: AtomicU64::new(0),
            checkpoint_encodes: AtomicU64::new(0),
            #[cfg(test)]
            test_hooks: parking_lot::Mutex::new(HashMap::new()),
        };

        if path.exists() {
            manager.load_from_file()?;
        }

        Ok(manager)
    }

    /// Validate that every persisted chain-head offset points inside the valid
    /// region of the log (`< valid_len`).
    ///
    /// `state.bin` is only flushed on `sync()`/`Drop`, so after a torn tail is
    /// truncated on log open, a persisted `head_offset` (or snapshot offset)
    /// could point into bytes that no longer exist — dereferencing it later
    /// would read garbage or a wrong record. Any offset at or past `valid_len`
    /// is unrecoverable metadata corruption and fails the open loudly rather
    /// than silently.
    pub fn validate_offsets(&self, valid_len: u64) -> Result<()> {
        let index = self.index.read();
        for ((branch, state_id), head) in index.heads.iter() {
            let offsets = [
                Some(head.head_offset),
                head.last_delta_snapshot_offset,
                head.last_full_snapshot_offset,
            ];
            for offset in offsets.into_iter().flatten() {
                if offset >= valid_len {
                    return Err(StoreError::Corruption(format!(
                        "state '{}' on branch {:?} has chain offset {} at/past the valid log \
                         length {}; state metadata is newer than the durable log (torn tail or \
                         corrupt state.bin)",
                        state_id, branch, offset, valid_len
                    )));
                }
            }
        }
        Ok(())
    }

    /// Last state update included in this metadata checkpoint.
    ///
    /// Store serializes mutations and checkpoints under its write lock. Heads
    /// are saved together, and branch copies only refer to earlier records, so
    /// their maximum offset also covers every preceding state update. Branch
    /// deletion retains heads, so it cannot move this watermark backwards.
    /// None means no update has been checkpointed, including offset zero.
    pub(crate) fn checkpoint_offset(&self) -> Option<u64> {
        self.index.read().heads.iter().map(|(_, h)| h.head_offset).max()
    }

    /// Highest branch identity referenced by state metadata, including copied
    /// heads that may have reached disk before their branch was published.
    pub(crate) fn max_branch_id(&self) -> Option<BranchId> {
        self.index.read().heads.iter().map(|((branch, _), _)| branch).max()
    }

    /// Register a new state with its strategy.
    pub fn register_state(&self, registration: StateRegistration) -> Result<()> {
        let mut index = self.index.write();

        if index.strategies.contains_key(&registration.id) {
            return Err(StoreError::StateExists(registration.id));
        }

        index
            .strategies
            .insert(registration.id.clone(), registration.strategy);

        Ok(())
    }

    pub(crate) fn restore_strategy(&self, id: &str, strategy: Option<StateStrategy>) {
        let mut index = self.index.write();
        match strategy {
            Some(strategy) => index.strategies.insert(id.to_string(), strategy),
            None => index.strategies.remove(id),
        };
    }

    /// Update the strategy parameters of an already-registered state.
    ///
    /// Registrations persist in `state.bin`, so a consumer that re-registers
    /// on every boot (context-manager does) can never retune snapshot
    /// cadence on an existing store — `register_state` errors with
    /// `StateExists` and the persisted strategy wins forever (2026-08-01:
    /// Mythos's messages state was stuck on `full_snapshot_every: 10`, a
    /// full copy of the entire history every ~500 appends — 57% of the last
    /// GB of its log). This is the upsert leg.
    ///
    /// Same strategy KIND only: swapping the kind out from under a live
    /// chain (AppendLog -> Snapshot etc.) would change reconstruction
    /// semantics for records already on disk. Cadence fields are free to
    /// change; they only steer FUTURE snapshot scheduling.
    pub fn update_state_strategy(&self, id: &str, strategy: StateStrategy) -> Result<()> {
        let mut index = self.index.write();
        let existing = index
            .strategies
            .get(id)
            .ok_or_else(|| StoreError::StateNotRegistered(id.to_string()))?;
        if std::mem::discriminant(existing) != std::mem::discriminant(&strategy) {
            return Err(StoreError::InvalidOperation(format!(
                "update_state_strategy('{}'): cannot change strategy kind ({:?} -> {:?})",
                id, existing, strategy
            )));
        }
        index.strategies.insert(id.to_string(), strategy);
        Ok(())
    }

    /// Record a state update (called when a state update record is appended).
    ///
    /// This only updates the chain head metadata - the actual update is in the log.
    pub fn record_update(
        &self,
        branch_id: BranchId,
        state_id: &str,
        offset: u64,
        operation: &StateOperation,
    ) -> Result<()> {
        self.record_update_with(branch_id, state_id, offset, operation, false)
    }

    /// `record_update`, with the caller's assurance about the value.
    ///
    /// `content_preserving` says that `operation` is a snapshot (full or
    /// delta) of exactly the value the state already had at its previous
    /// head — true for the snapshots the store writes itself (threshold
    /// snapshots, `compact_state`, `tree_snapshot`) when no other write
    /// reached the state between reading the value and recording the
    /// snapshot. Such a record moves the chain head without changing what
    /// the state materializes to, so the cached values are kept and re-filed
    /// under the new head instead of being dropped. It must be `false` for a
    /// snapshot whose payload came from anywhere else.
    pub(crate) fn record_update_with(
        &self,
        branch_id: BranchId,
        state_id: &str,
        offset: u64,
        operation: &StateOperation,
        content_preserving: bool,
    ) -> Result<()> {
        let mut index = self.index.write();

        let branch_heads = index.heads.by_branch.entry(branch_id).or_default();
        // Where the chain stood before this record (`None`: first record).
        let prev_offset = branch_heads.get(state_id).map(|h| h.head_offset);
        if !branch_heads.contains_key(state_id) {
            branch_heads.insert(state_id.to_string(), StateChainHead {
                head_offset: offset,
                ops_since_delta_snapshot: 0,
                delta_snapshots_since_full: 0,
                last_delta_snapshot_offset: None,
                last_full_snapshot_offset: None,
                has_non_append_since_snapshot: false,
                item_count: 0,
                item_count_at_last_full: 0,
            });
        }
        let head = branch_heads
            .get_mut(state_id)
            .expect("head inserted above");

        head.head_offset = offset;
        if is_non_append_change(operation) {
            head.has_non_append_since_snapshot = true;
        }

        // Whether the operation set the count from the value it holds: an
        // array, or no bytes at all for a Set or Delta.
        let mut counted_from_value = false;
        match operation {
            StateOperation::Snapshot(data) => {
                // Full snapshot resets everything
                head.ops_since_delta_snapshot = 0;
                head.delta_snapshots_since_full = 0;
                head.last_full_snapshot_offset = Some(offset);
                head.last_delta_snapshot_offset = None; // Full snapshot supersedes deltas
                head.has_non_append_since_snapshot = false; // Reset the flag
                // Update item count from snapshot: array-shaped (AppendLog) states
                // count elements, map-shaped (Tree) states count entries.
                head.item_count = match serde_json::from_slice::<serde_json::Value>(data) {
                    Ok(serde_json::Value::Array(arr)) => {
                        counted_from_value = true;
                        arr.len()
                    }
                    Ok(serde_json::Value::Object(map)) => map.len(),
                    _ => 0,
                };
                head.item_count_at_last_full = head.item_count;
            }
            StateOperation::DeltaSnapshot(_) => {
                // Delta snapshot resets op counter, increments delta counter
                head.ops_since_delta_snapshot = 0;
                head.delta_snapshots_since_full += 1;
                head.last_delta_snapshot_offset = Some(offset);
            }
            StateOperation::Append(_) => {
                head.ops_since_delta_snapshot += 1;
                head.item_count += 1;
            }
            StateOperation::AppendMany(items) => {
                // One operation for the cadence, however many items, as a
                // TreeBatch counts. Append-only, so a delta snapshot may
                // still consolidate it (`compute_delta_items` takes its
                // items).
                head.ops_since_delta_snapshot += 1;
                head.item_count += items.len();
            }
            StateOperation::Redact { start, end } => {
                head.ops_since_delta_snapshot += 1;
                // Redact removes the items of [start, end) that exist: both
                // ends are clamped to the length, as the materialized value
                // clamps them, so a range running past the end removes only
                // the items before it.
                let start = (*start).min(head.item_count);
                let end = (*end).min(head.item_count);
                head.item_count -= end.saturating_sub(start);
            }
            StateOperation::Edit { .. } => {
                head.ops_since_delta_snapshot += 1;
                // Edit doesn't change count
            }
            StateOperation::Set(data) => {
                head.ops_since_delta_snapshot += 1;
                // Set replaces the entire state. Append-log delta snapshots only
                // consolidate Append operations, so allowing a delta after Set
                // would walk past the replacement and resurrect older appends.
                if let Some(count) = replaced_item_count(data) {
                    head.item_count = count;
                    counted_from_value = true;
                }
            }
            StateOperation::TreeSet { .. } => {
                head.ops_since_delta_snapshot += 1;
                // An estimate: overwrites count as inserts (newness is
                // unknown here without the tree contents). Corrected from the
                // parsed snapshot bytes at each full snapshot. Consumed by
                // `get_state_len` only; snapshot spacing reads the exact
                // `item_count_at_last_full` instead.
                head.item_count += 1;
            }
            StateOperation::TreeRemove { .. } => {
                head.ops_since_delta_snapshot += 1;
                head.item_count = head.item_count.saturating_sub(1);
            }
            StateOperation::TreeBatch { ops } => {
                head.ops_since_delta_snapshot += 1;
                for op in ops {
                    match op {
                        TreeOp::Set { .. } => head.item_count += 1,
                        TreeOp::Remove { .. } => {
                            head.item_count = head.item_count.saturating_sub(1)
                        }
                    }
                }
            }
            StateOperation::TreeDeltaSnapshot(_) => {
                head.ops_since_delta_snapshot = 0;
                head.delta_snapshots_since_full += 1;
                head.last_delta_snapshot_offset = Some(offset);
            }
            StateOperation::Delta { new_value, .. } => {
                head.ops_since_delta_snapshot += 1;
                if let Some(count) = replaced_item_count(new_value) {
                    head.item_count = count;
                    counted_from_value = true;
                }
            }
            StateOperation::Field { .. } => {
                head.ops_since_delta_snapshot += 1;
            }
        }

        // Carry what the store knows of the count to the new head: one
        // the operation set from the value it holds is exact, an operation
        // that adds, edits or removes items keeps the check as it was, and
        // any other leaves the new head unchecked.
        let carried = match prev_offset {
            // The record creates the head, so its count starts from nothing.
            None => Some(true),
            Some(prev) => self.count_check(branch_id, state_id, prev).map(|check| check.exact),
        };
        let checked = match operation {
            _ if counted_from_value => Some(true),
            StateOperation::Append(_)
            | StateOperation::AppendMany(_)
            | StateOperation::Edit { .. }
            | StateOperation::Redact { .. } => carried,
            // The store's own delta snapshot restates the value it read.
            StateOperation::DeltaSnapshot(_) if content_preserving => carried,
            _ => None,
        };
        self.set_count_check(
            branch_id,
            state_id,
            checked.map(|exact| CountCheck { at: offset, exact }),
        );

        // Bring this branch's cached values for the state in line with the
        // new head. Entries are per branch: nothing another branch holds is
        // touched, including a value this branch was sharing with it.
        let cache_key = format!("{}:{}", branch_id.0, state_id);
        let preserved_from = if content_preserving { prev_offset } else { None };

        // Serialized bytes: kept across a content-preserving snapshot,
        // otherwise dropped (the next `get_state` rebuilds them).
        {
            let mut cache = self.cache.write();
            match preserved_from {
                Some(prev) => cache.rekey(&cache_key, prev, offset),
                None => cache.pop(&cache_key),
            }
        }

        // Per-item form: derive the new value from the one cached at the
        // previous head (this branch's own, or one another branch holds at
        // that offset) rather than dropping it — otherwise every append
        // would cost the next slice read a full re-materialization. Only
        // when a value is already cached: a write never materializes.
        {
            let mut items_cache = self.items_cache.write();
            let next = prev_offset
                .and_then(|prev| items_cache.take(&cache_key, prev))
                .and_then(|items| Self::advance_items(items, operation, content_preserving));
            if let Some(items) = next {
                items_cache.put(cache_key.clone(), offset, items);
            }
        }

        // Decoded trees are not dropped on write (a stale entry is detected
        // by head_offset on the next read); a content-preserving snapshot
        // keeps the decoded tree current.
        if let Some(prev) = preserved_from {
            self.tree_cache.write().rekey(&cache_key, prev, offset);
        }

        Ok(())
    }

    /// Run the code a test set for `point`, once, if it set any.
    #[cfg(test)]
    fn run_test_hook(&self, point: &'static str) {
        let hook = self.test_hooks.lock().remove(point);
        if let Some(hook) = hook {
            hook(self);
        }
    }

    /// Have `hook` run once at `point` (see `run_test_hook`).
    #[cfg(test)]
    pub(crate) fn set_test_hook(&self, point: &'static str, hook: impl FnOnce(&StateManager) + Send + 'static) {
        self.test_hooks.lock().insert(point, Box::new(hook));
    }

    /// This session's check of the count of the head of `state_id` on
    /// `branch_id`, if there is one for the head at `head_offset`.
    fn count_check(&self, branch_id: BranchId, state_id: &str, head_offset: u64) -> Option<CountCheck> {
        self.counts
            .read()
            .get(&branch_id)
            .and_then(|states| states.get(state_id))
            .copied()
            .filter(|check| check.at == head_offset)
    }

    /// The head of `state_id` on `branch_id` and the store's check of its
    /// count, read under one hold of the index. Every write that sets a
    /// head's count and its check does both under the index's write lock,
    /// so the pair is one moment's: read apart, a count landing between the
    /// two reads would vouch for a count the copied head doesn't hold.
    fn head_and_check(&self, branch_id: BranchId, state_id: &str) -> Option<(StateChainHead, Option<CountCheck>)> {
        let index = self.index.read();
        let head = index.heads.get(branch_id, state_id)?.clone();
        let check = self.count_check(branch_id, state_id, head.head_offset);
        Some((head, check))
    }

    fn set_count_check(&self, branch_id: BranchId, state_id: &str, check: Option<CountCheck>) {
        // A check that is already held as it would be set takes no write
        // guard: a length read rechecks counts often, and every write guard
        // makes the next sync encode state.bin again (see `save`).
        {
            let counts = self.counts.read();
            let held = counts.get(&branch_id).and_then(|states| states.get(state_id));
            let unchanged = match (&check, held) {
                (Some(check), Some(held)) => check.at == held.at && check.exact == held.exact,
                (None, None) => true,
                _ => false,
            };
            if unchanged {
                return;
            }
        }
        let mut counts = self.counts.write();
        match check {
            Some(check) => {
                let states = counts.entry(branch_id).or_default();
                match states.get_mut(state_id) {
                    Some(slot) => *slot = check,
                    None => {
                        states.insert(state_id.to_string(), check);
                    }
                }
            }
            None => {
                if let Some(states) = counts.get_mut(&branch_id) {
                    states.remove(state_id);
                }
            }
        }
    }

    /// The state's item count on the branch, for a length read to return and
    /// a batched append to take its first ordinal from: the head's
    /// `item_count` once this store has checked it, and otherwise the number
    /// of items the state's value holds, which the head then keeps as its
    /// count. `NoHead` for a state with no head on the branch.
    ///
    /// Counting reads the whole value once (`get_state_items`, so its items
    /// stay cached for the batch and the reads after it), at most once per
    /// head this store left unchecked, except that counts racing
    /// without the lock may each read it. A value that doesn't
    /// materialize as a JSON array has no items to count: the head keeps its
    /// stored count, which is returned, and the value isn't read for a count
    /// again until a write replaces it or leaves the head unchecked. An
    /// error reading the log is returned, and nothing changes: an I/O error,
    /// or a record of the chain that fails its checksum or whose framing is
    /// bad, damage that came after open checked every record. A record that
    /// reads and doesn't decode, or an operation that doesn't apply (an Edit
    /// past the end), is part of a value that doesn't materialize, as above.
    ///
    /// Under `Store::write_lock` no write can move the head, so the count is
    /// the head's. Called without the lock, as a length read and a batch do
    /// first so that other writers wait only for each record it reads (each
    /// read takes the log file's lock, which an append takes too), not the
    /// whole count, it may race a write. The value read is the head's only if
    /// the head is still the one read before it, as heads only move forward
    /// (each to the offset of a newer record). Otherwise the value may be a
    /// newer head's: nothing is kept, the moved head keeps its own count, and
    /// the answer is `Moved`, for the caller to count again under the lock.
    pub(crate) fn checked_item_count(&self, branch_id: BranchId, state_id: &str) -> Result<ItemCount> {
        let Some((head, check)) = self.head_and_check(branch_id, state_id) else {
            return Ok(ItemCount::NoHead);
        };
        #[cfg(test)]
        self.run_test_hook("count: head read");
        if check.is_some() {
            return Ok(ItemCount::Counted(head.item_count));
        }
        let (count, exact) = match self.get_state_items(branch_id, state_id) {
            Ok(Some(items)) => (items.len(), true),
            Ok(None) => (0, true),
            Err(
                error @ (StoreError::Io(_)
                | StoreError::ChecksumMismatch { .. }
                | StoreError::InvalidFormat(_)),
            ) => return Err(error),
            Err(_) => (head.item_count, false),
        };
        #[cfg(test)]
        self.run_test_hook("count: value read");
        let mut index = self.index.write();
        match index.heads.get_mut(branch_id, state_id) {
            Some(current) if current.head_offset == head.head_offset => {
                current.item_count = count;
                self.set_count_check(
                    branch_id,
                    state_id,
                    Some(CountCheck { at: head.head_offset, exact }),
                );
                Ok(ItemCount::Counted(count))
            }
            _ => Ok(ItemCount::Moved),
        }
    }

    /// Get the current value of a state.
    ///
    /// Uses LRU cache for fast repeated access. On cache miss,
    /// reconstructs state by traversing the chain from disk — unless another
    /// branch already holds the value for the same chain head, in which case
    /// that value is shared.
    pub fn get_state(&self, branch_id: BranchId, state_id: &str) -> Result<Option<Vec<u8>>> {
        Ok(self
            .get_state_shared(branch_id, state_id)?
            .map(|state| Arc::try_unwrap(state).map_or_else(|shared| shared.data.clone(), |own| own.data)))
    }

    /// `get_state` without the final copy: the cached bytes themselves, for a
    /// value that is cached.
    fn get_state_shared(
        &self,
        branch_id: BranchId,
        state_id: &str,
    ) -> Result<Option<Arc<StateBytes>>> {
        let index = self.index.read();

        let head = match index.heads.get(branch_id, state_id) {
            Some(h) => h.clone(),
            None => return Ok(None),
        };
        drop(index);

        let cache_key = format!("{}:{}", branch_id.0, state_id);

        // Check cache: this branch's entry, or a value another branch holds
        // at the same head offset.
        if let Some(cached) = self.cache.write().get(&cache_key, head.head_offset) {
            return Ok(Some(cached));
        }

        // The per-item form may be current when the bytes are not (it is
        // kept across writes, the bytes are dropped). Joining canonical
        // items yields exactly the bytes a reconstruction would serialize,
        // without decoding the chain. Not cached: a full copy per branch is
        // what this avoids.
        let items = self.items_cache.read().peek(&cache_key, head.head_offset);
        if let Some(items) = items.filter(|items| items.is_canonical()) {
            return Ok(Some(Arc::new(StateBytes {
                data: items.to_json(0, items.len())?,
                canonical: true,
            })));
        }

        // Cache miss - reconstruct from disk
        let log = self
            .log
            .as_ref()
            .ok_or_else(|| StoreError::NotInitialized)?;

        // A list that changed since it was written whole is read by item, and
        // the items are kept: a value too large for the byte cache isn't
        // decoded again for the next read.
        let written_whole = head.last_full_snapshot_offset == Some(head.head_offset);
        let is_list = matches!(self.get_strategy(state_id), Some(StateStrategy::AppendLog { .. }));
        let items = if is_list && !written_whole {
            super::logged_items::read(log, head.head_offset)?.filter(|items| items.is_canonical())
        } else {
            None
        };
        let (data, canonical) = if let Some(items) = items {
            self.reconstructions.fetch_add(1, Ordering::Relaxed);
            let items = Arc::new(items);
            self.items_cache.write().put(cache_key.clone(), head.head_offset, Arc::clone(&items));
            (items.to_json(0, items.len())?, true)
        } else {
            self.reconstruct_from_disk(log, head.head_offset)?
        };
        let value = Arc::new(StateBytes { data, canonical });

        // Cache the result
        self.cache
            .write()
            .put(cache_key, head.head_offset, Arc::clone(&value));

        Ok(Some(value))
    }

    /// The value the per-item cache holds for the state after `operation`,
    /// derived from `items`, the value it held before. `None` when the new
    /// value cannot be derived (the entry is then dropped and the next read
    /// re-materializes, as every write used to cause).
    ///
    /// Derivation must produce exactly what re-materializing would.
    /// Materialization decodes every item and serializes it again, so the
    /// base is first brought into that form (`StateItems::into_canonical` —
    /// a no-op for a value that already is, and otherwise computed once and
    /// shared by every branch deriving from the same inherited value), and
    /// an appended or edited item is stored re-serialized.
    fn advance_items(
        items: Arc<StateItems>,
        operation: &StateOperation,
        content_preserving: bool,
    ) -> Option<Arc<StateItems>> {
        let reserialize = |item: &[u8]| Some(Item::Held(Arc::from(reserialized(item)?)));

        match operation {
            StateOperation::Snapshot(_) | StateOperation::DeltaSnapshot(_)
                if content_preserving =>
            {
                Some(items)
            }
            StateOperation::Append(item) => {
                let item = reserialize(item)?;
                let mut items = items.into_canonical()?;
                Arc::make_mut(&mut items).push(item);
                Some(items)
            }
            StateOperation::AppendMany(batch) => {
                let batch: Vec<Item> = batch
                    .iter()
                    .map(|item| reserialize(item))
                    .collect::<Option<_>>()?;
                let mut items = items.into_canonical()?;
                let target = Arc::make_mut(&mut items);
                for item in batch {
                    target.push(item);
                }
                Some(items)
            }
            StateOperation::Edit { index, new_value } => {
                if *index >= items.len() {
                    return None;
                }
                let item = reserialize(new_value)?;
                let mut items = items.into_canonical()?;
                Arc::make_mut(&mut items).set(*index, item);
                Some(items)
            }
            StateOperation::Redact { start, end } => {
                let mut items = items.into_canonical()?;
                Arc::make_mut(&mut items).remove_range(*start, *end);
                Some(items)
            }
            _ => None,
        }
    }

    /// Get the current value of an array-shaped (AppendLog) state as
    /// per-item raw JSON byte spans.
    ///
    /// The chain is read at most once; where the log holds each item is
    /// cached and shared out as `Arc`, so item and slice reads are
    /// O(returned data) instead of O(state size). Validity is governed by
    /// the same head_offset discipline as `get_state`. A write to the state
    /// on this branch moves the head; the cached items follow it when the
    /// new value can be derived from them (Append, AppendMany, Edit, Redact,
    /// and the store's own snapshots), and are otherwise dropped so the next
    /// read re-materializes. A branch whose head is at an offset another
    /// branch has cached shares that branch's items. No caller-side
    /// invalidation exists.
    ///
    /// Returns an error if the state is not a JSON array (e.g. a Snapshot
    /// strategy state holding an object) — matching the behavior of the
    /// previous slice implementation. The point lookups (`get_state_item`,
    /// `get_state_items_by_ordinal`) answer `None` for such a state instead,
    /// where its bytes hold one JSON value; bytes that don't (`{`, `123abc`)
    /// are a `Deserialization` error from every lookup, except the last item
    /// served from the head record alone, which reads no earlier item.
    pub fn get_state_items(
        &self,
        branch_id: BranchId,
        state_id: &str,
    ) -> Result<Option<Arc<StateItems>>> {
        match self.lookup_state_items(branch_id, state_id)? {
            ItemsLookup::Items(items) => Ok(Some(items)),
            ItemsLookup::NoValue => Ok(None),
            ItemsLookup::NotArray(e) => Err(StoreError::Deserialization(e)),
        }
    }

    /// `get_state_items` for a point lookup: a state whose value isn't an
    /// array has no item at any ordinal, so it answers `None`, as a state
    /// with no value does, where `get_state_items` returns an error.
    fn state_items_for_lookup(
        &self,
        branch_id: BranchId,
        state_id: &str,
    ) -> Result<Option<Arc<StateItems>>> {
        match self.lookup_state_items(branch_id, state_id)? {
            ItemsLookup::Items(items) => Ok(Some(items)),
            ItemsLookup::NoValue | ItemsLookup::NotArray(_) => Ok(None),
        }
    }

    /// The cached items at a head. The cache is unlocked when this returns:
    /// every state write takes that lock, and reading the items reads the log.
    fn cached_items(&self, cache_key: &str, head_offset: u64) -> Option<Arc<StateItems>> {
        self.items_cache.write().get(cache_key, head_offset)
    }

    /// The body of `get_state_items`, which keeps apart a state with no
    /// value and one whose value isn't an array.
    fn lookup_state_items(&self, branch_id: BranchId, state_id: &str) -> Result<ItemsLookup> {
        let index = self.index.read();
        let head = match index.heads.get(branch_id, state_id) {
            Some(h) => h.clone(),
            None => return Ok(ItemsLookup::NoValue),
        };
        drop(index);

        let cache_key = format!("{}:{}", branch_id.0, state_id);

        // Check items cache
        if let Some(cached) = self.cached_items(&cache_key, head.head_offset) {
            return Ok(ItemsLookup::Items(cached));
        }

        #[cfg(test)]
        self.run_test_hook("items lookup: head read");

        // Read where the log holds each item. A value whose bytes are cached
        // is small and is split instead, as is one that isn't a list or that
        // `logged_items` can't read.
        let cached = self.cache.write().get(&cache_key, head.head_offset).is_some();
        let logged = match &self.log {
            Some(log) if !cached => super::logged_items::read(log, head.head_offset)?,
            _ => None,
        };
        let items = if let Some(items) = logged {
            self.reconstructions.fetch_add(1, Ordering::Relaxed);
            items
        } else {
            let state = match self.get_state_shared(branch_id, state_id)? {
                Some(s) => s,
                None => return Ok(ItemsLookup::NoValue),
            };

            if state.data.is_empty() {
                StateItems::from_items(std::iter::empty(), state.canonical)
            } else {
                let raw: Vec<&serde_json::value::RawValue> = match serde_json::from_slice(&state.data) {
                    Ok(raw) => raw,
                    // serde_json reports a value of another type (an object, a
                    // string, ...) where it wanted a sequence as a data error, as
                    // soon as it sees the value's first byte, so malformed bytes
                    // that start like one (`{`, `123abc`) are a data error too.
                    // Only bytes that hold one JSON value are a value that isn't
                    // an array; the rest are malformed, which is an error.
                    Err(e) if e.classify() == serde_json::error::Category::Data => {
                        if let Err(malformed) =
                            serde_json::from_slice::<&serde_json::value::RawValue>(&state.data)
                        {
                            return Err(StoreError::Deserialization(malformed.to_string()));
                        }
                        return Ok(ItemsLookup::NotArray(e.to_string()));
                    }
                    Err(e) => return Err(StoreError::Deserialization(e.to_string())),
                };
                StateItems::from_items(raw.iter().map(|r| r.get().as_bytes()), state.canonical)
            }
        };
        let items = Arc::new(items);

        // `get_state_shared` read the head again, and a write that moved it
        // since the read above leaves `state` the newer head's value. Filed
        // under the older offset, it would be what any branch still at that
        // offset reads, and counts, as its own (#70). So the items are filed
        // only if the head is still where it was read: heads only move
        // forward, each to the offset of a newer record, so an unchanged head
        // means the value is that head's. Otherwise they are returned
        // uncached, as the newer version this read saw.
        let unmoved = self
            .index
            .read()
            .heads
            .get(branch_id, state_id)
            .is_some_and(|current| current.head_offset == head.head_offset);
        if unmoved {
            self.items_cache
                .write()
                .put(cache_key, head.head_offset, Arc::clone(&items));
        }

        Ok(ItemsLookup::Items(items))
    }

    /// Point lookup of a single AppendLog item.
    ///
    /// Fast path: by far the most common point lookup is the just-appended
    /// LAST item — the context-manager's write-through fetches the canonical
    /// serde form immediately after every append, i.e. immediately after the
    /// write invalidated both caches. Before this method existed, that
    /// lookup fell into `get_state_items` and re-materialized the entire
    /// state on every single append (2026-08-01 Mythos: each materialization
    /// re-parsed a 114 MB snapshot chain — 10-30s CPU stalls at every turn
    /// boundary). When the head record is an `Append` (or an `AppendMany`,
    /// whose last item is the state's last, where the store has checked the
    /// head's count: see `checked_item_count`) and the caller asks for
    /// the final index, the item is served from the head record alone:
    /// O(one record read) regardless of state size, no cache churn.
    ///
    /// The final index is the head's count, so for a state registered as an
    /// AppendLog a head whose count the store hasn't checked is counted first
    /// (`checked_item_count`), reading its whole value once: a count a
    /// release before 0.5.0 stored can be off, and the head record's item
    /// would then answer an index it isn't at. That count's error reading
    /// the log (an I/O error, or a record that fails its checksum or whose
    /// framing is bad) is returned. Where a write moves the head during the
    /// count, the item is read from the value.
    ///
    /// Byte fidelity: an item appended as a `serde_json::Value`, as
    /// `append_to_state_json_with_identity` and its batched form append
    /// theirs, is stored as that Value's serialization, and materialization
    /// re-emits exactly those bytes: it parses them and serializes the
    /// result, and a parsed Value object keeps its keys in the order they
    /// were parsed in (serde_json's `preserve_order`). Asserted by the
    /// fast/slow equivalence test. On the head-record path, an item appended
    /// as raw bytes is served as given, which may spell it differently
    /// (whitespace, number form, escapes) from the materialization path and
    /// a warm items cache.
    ///
    /// Fallbacks preserve the previous semantics: a warm items cache is
    /// used when valid (same head_offset discipline as `get_state_items`),
    /// and any other head or non-final index takes the full materialization
    /// path. A state whose value isn't an array (a Snapshot state holding an
    /// object, a Tree state) has no item at any index: `None`, not the
    /// error `get_state_items` returns for it. Bytes that aren't one JSON
    /// value (no bytes at all read as an empty list) are the
    /// `Deserialization` error, as from `get_state_items`,
    /// except the last item served from the head record alone, which reads
    /// no earlier item.
    pub fn get_state_item(
        &self,
        branch_id: BranchId,
        state_id: &str,
        index: usize,
    ) -> Result<Option<Vec<u8>>> {
        let Some((mut head, mut check)) = self.head_and_check(branch_id, state_id) else {
            return Ok(None);
        };
        let mut fast_path = true;
        if check.is_none() && matches!(self.get_strategy(state_id), Some(StateStrategy::AppendLog { .. })) {
            match self.checked_item_count(branch_id, state_id)? {
                ItemCount::NoHead => return Ok(None),
                ItemCount::Counted(_) => {
                    let Some((counted, counted_check)) = self.head_and_check(branch_id, state_id) else {
                        return Ok(None);
                    };
                    fast_path = counted_check.is_some();
                    (head, check) = (counted, counted_check);
                }
                ItemCount::Moved => fast_path = false,
            }
        }
        let exact = check.is_some_and(|check| check.exact);

        // Warm cache wins: O(1) and avoids even the head-record read.
        let cache_key = format!("{}:{}", branch_id.0, state_id);
        if let Some(cached) = self.cached_items(&cache_key, head.head_offset) {
            return cached.get(index);
        }
        #[cfg(test)]
        self.run_test_hook("item lookup: cache missed");

        // Head-record fast path: last item + Append head.
        if fast_path && head.item_count > 0 && index == head.item_count - 1 {
            if let Some(item) = self.last_item_from_head(&head, exact)? {
                return Ok(Some(item));
            }
        }

        // Slow path: full materialization (result cached for later reads).
        match self.state_items_for_lookup(branch_id, state_id)? {
            Some(items) => items.get(index),
            None => Ok(None),
        }
    }

    /// Point lookups of several AppendLog items in one call: for each ordinal
    /// in `ordinals`, in the order given, what `get_state_item` returns for
    /// it, `None` where it is out of range, the state has no value on this
    /// branch, or its value isn't an array, except at the last index of a
    /// head whose check isn't exact (its value doesn't materialize), where
    /// `get_state_item` answers from the stored count and this from the
    /// value. Ordinals may repeat and come in any order.
    ///
    /// Every answer comes from one version of the state, and the version is
    /// read once: from the warm item cache when it is current; from the head
    /// record alone when every ordinal asked for is the last one, as
    /// `get_state_item`'s fast path serves it, and the store has checked the
    /// head's count (see `checked_item_count`); and otherwise from one
    /// materialization, cached for later reads. So a batch of ordinals costs
    /// at most one materialization, not one per ordinal; at the last index of
    /// a head whose check isn't exact, that is a materialization where
    /// `get_state_item` reads only the head record. An
    /// empty request reads nothing. An ordinal past the end costs what it
    /// costs `get_state_item`: on a cold cache, the materialization that
    /// finds the end, as the head's item count isn't exact for every store.
    /// The bytes are the same as `get_state_item`'s for items written in
    /// serde_json's own spelling; an item written in another comes back as
    /// written from the head record and re-serialized from the rest, as
    /// there.
    pub fn get_state_items_by_ordinal(
        &self,
        branch_id: BranchId,
        state_id: &str,
        ordinals: &[usize],
    ) -> Result<Vec<Option<Vec<u8>>>> {
        // Nothing asked, nothing read.
        if ordinals.is_empty() {
            return Ok(Vec::new());
        }
        let Some((head, check)) = self.head_and_check(branch_id, state_id) else {
            return Ok(vec![None; ordinals.len()]);
        };
        let exact = check.is_some_and(|check| check.exact);
        let pick = |items: &StateItems| ordinals.iter().map(|&i| items.get(i)).collect();

        let cache_key = format!("{}:{}", branch_id.0, state_id);
        if let Some(cached) = self.cached_items(&cache_key, head.head_offset) {
            return pick(&cached);
        }
        #[cfg(test)]
        self.run_test_hook("item lookup: cache missed");

        // Only the last item asked for: the head record may hold it, as for
        // `get_state_item`, where the store has found the head's count
        // exact, so that the last item is the one the count makes last. The
        // check was read with the head, so it vouches for this head's count.
        if let Some(last) = head.item_count.checked_sub(1).filter(|_| exact) {
            if ordinals.iter().all(|&i| i == last) {
                if let Some(item) = self.last_item_from_head(&head, exact)? {
                    return Ok(vec![Some(item); ordinals.len()]);
                }
            }
        }

        match self.state_items_for_lookup(branch_id, state_id)? {
            Some(items) => pick(&items),
            None => Ok(vec![None; ordinals.len()]),
        }
    }

    /// The state's last item, read from its head record alone, when that
    /// record is an `Append`, or an `AppendMany` whose head count is `exact`
    /// (the caller's check, read with `head`); `None` for any other head
    /// (Edit / Redact / snapshot / Set, an AppendMany with a count not known
    /// exact), whose last item the record alone doesn't give or may not be
    /// the one the count makes last.
    fn last_item_from_head(&self, head: &StateChainHead, exact: bool) -> Result<Option<Vec<u8>>> {
        let log = self
            .log
            .as_ref()
            .ok_or_else(|| StoreError::NotInitialized)?;
        let record = log.read_at(head.head_offset)?;
        let update = StateUpdateRecord::decode(&record)?;
        Ok(match update.operation {
            StateOperation::Append(item) => Some(item),
            // A batch at the head ends with the last item, as the last of its
            // items appended one at a time would.
            StateOperation::AppendMany(mut items) if exact => items.pop(),
            _ => None,
        })
    }

    /// Get the current value of a Tree state as its decoded path→entry map.
    ///
    /// The map is parsed at most once per head_offset; the decoded form is
    /// cached and shared out as `Arc`. This removes the per-call full-map
    /// parse: point reads (`tree_get`) become O(log n), prefix lists
    /// O(log n + matches) via `BTreeMap::range`, and unfiltered lists remain
    /// O(n) by necessity. Note the memory trade: this is a third LRU (up to
    /// `cache_size` decoded trees, bounded by entry count, not bytes) holding
    /// decoded forms of states whose serialized bytes may also sit in the
    /// byte cache — acceptable while trees stay bounded (they are also
    /// eviction-managed by consumers), but worth revisiting if a byte-aware
    /// cache budget ever lands. Validity follows the same
    /// head_offset discipline as `get_state` — any write to the state (on this
    /// branch) produces a new head_offset and the next read re-parses. No
    /// caller-side invalidation exists.
    pub fn get_tree_state(
        &self,
        branch_id: BranchId,
        state_id: &str,
    ) -> Result<Option<Arc<TreeState>>> {
        let index = self.index.read();
        let head = match index.heads.get(branch_id, state_id) {
            Some(h) => h.clone(),
            None => return Ok(None),
        };
        drop(index);

        let cache_key = format!("{}:{}", branch_id.0, state_id);

        // Check tree cache (own entry, or one another branch holds at the
        // same head offset)
        if let Some(cached) = self.tree_cache.write().get(&cache_key, head.head_offset) {
            return Ok(Some(cached));
        }
        #[cfg(test)]
        self.run_test_hook("tree lookup: head read");

        // Materialize the state bytes once (served from the byte cache when
        // warm), then decode the map once per head_offset.
        let state = match self.get_state_shared(branch_id, state_id)? {
            Some(s) if !s.data.is_empty() => s,
            _ => return Ok(None),
        };

        let tree: TreeState = serde_json::from_slice(&state.data)
            .map_err(|e| StoreError::Deserialization(e.to_string()))?;
        let tree = Arc::new(tree);

        // As in `lookup_state_items` (#70): `get_state_shared` read the head
        // again, so the tree is filed under the head read above only if the
        // head hasn't moved since, which makes it that head's tree.
        let unmoved = self
            .index
            .read()
            .heads
            .get(branch_id, state_id)
            .is_some_and(|current| current.head_offset == head.head_offset);
        if unmoved {
            self.tree_cache
                .write()
                .put(cache_key, head.head_offset, Arc::clone(&tree));
        }

        Ok(Some(tree))
    }

    /// Reconstruct state by traversing chain from disk.
    fn reconstruct_from_disk(&self, log: &RecordLog, head_offset: u64) -> Result<(Vec<u8>, bool)> {
        self.reconstructions.fetch_add(1, Ordering::Relaxed);
        let mut operations = super::ChainWalk::new(log, head_offset, None).collect::<Result<Vec<_>>>()?;

        // Apply operations in forward order (reverse of collection order),
        // decoding once and encoding once — per-op application made cold
        // reconstruction O(tail × N).
        operations.reverse();
        crate::state::materialize_operations_tagged(operations)
    }

    /// Get the chain head for a state.
    pub fn get_head(&self, branch_id: BranchId, state_id: &str) -> Option<StateChainHead> {
        self.index.read().heads.get(branch_id, state_id).cloned()
    }

    /// Get the strategy for a state.
    pub fn get_strategy(&self, state_id: &str) -> Option<StateStrategy> {
        self.index.read().strategies.get(state_id).cloned()
    }

    /// Check what kind of snapshot a state needs (if any).
    ///
    /// Returns `None` if no snapshot is needed, or the type of snapshot needed.
    pub fn snapshot_needed(&self, branch_id: BranchId, state_id: &str) -> Option<SnapshotNeeded> {
        let index = self.index.read();

        let head = match index.heads.get(branch_id, state_id) {
            Some(h) => h,
            None => return None,
        };

        let strategy = match index.strategies.get(state_id) {
            Some(s) => s,
            None => return None,
        };

        match strategy {
            StateStrategy::Snapshot => None, // Set strategy always stores full value
            StateStrategy::Delta { snapshot_every } => {
                if head.ops_since_delta_snapshot >= *snapshot_every {
                    Some(SnapshotNeeded::Full)
                } else {
                    None
                }
            }
            StateStrategy::AppendLog {
                delta_snapshot_every,
                full_snapshot_every,
            } => {
                // Check if full snapshot is needed first.
                // Size-aware spacing: a full snapshot embeds the whole state, so
                // fixed-interval fulls cost O(N²/interval) disk on growing states
                // (issue #11). Grow the interval with the state: snapshot when the
                // ops covered since the last full reach the state's size at that
                // full (doubling), with the configured interval as the floor so
                // small states keep the configured cadence.
                let ops_covered_since_full = head.delta_snapshots_since_full
                    * delta_snapshot_every
                    + head.ops_since_delta_snapshot;
                let full_interval = delta_snapshot_every
                    .saturating_mul(*full_snapshot_every)
                    .max(head.item_count_at_last_full as u64);
                if ops_covered_since_full >= full_interval {
                    Some(SnapshotNeeded::Full)
                } else if head.ops_since_delta_snapshot >= *delta_snapshot_every {
                    if head.has_non_append_since_snapshot {
                        None
                    } else {
                        Some(SnapshotNeeded::Delta)
                    }
                } else {
                    None
                }
            }
            StateStrategy::Tree {
                delta_snapshot_every,
                full_snapshot_every,
            } => {
                // Same size-aware full spacing as AppendLog (issue #11). The
                // baseline is `item_count_at_last_full`, stamped exactly from
                // the parsed snapshot bytes — the per-op tree estimate is not
                // consulted here.
                let ops_covered_since_full = head.delta_snapshots_since_full
                    * delta_snapshot_every
                    + head.ops_since_delta_snapshot;
                let full_interval = delta_snapshot_every
                    .saturating_mul(*full_snapshot_every)
                    .max(head.item_count_at_last_full as u64);
                if ops_covered_since_full >= full_interval {
                    Some(SnapshotNeeded::Full)
                } else if head.ops_since_delta_snapshot >= *delta_snapshot_every {
                    Some(SnapshotNeeded::Delta)
                } else {
                    None
                }
            }
            StateStrategy::Struct { .. } => {
                // For struct, snapshot when ops exceed threshold
                if head.ops_since_delta_snapshot >= 100 {
                    Some(SnapshotNeeded::Full)
                } else {
                    None
                }
            }
        }
    }

    /// Backwards-compatible check if any snapshot is needed.
    pub fn needs_snapshot(&self, branch_id: BranchId, state_id: &str) -> bool {
        self.snapshot_needed(branch_id, state_id).is_some()
    }

    /// Copy state chain heads from one branch to another (for branching).
    ///
    /// Heads are copied verbatim, snapshot accounting included, so the new
    /// branch schedules snapshots exactly as its parent would have. With
    /// `selection` only the selected states are copied; the others have no
    /// head on the new branch and read there as registered-but-empty.
    ///
    /// Cost is proportional to the heads copied (plus a `log n` lookup per
    /// exact id or prefix), never to the number of branches or to the heads
    /// other branches hold. Returns the number of heads copied.
    pub fn copy_heads_for_branch(
        &self,
        from_branch: BranchId,
        to_branch: BranchId,
        selection: Option<&StateSelection>,
    ) -> usize {
        let mut index = self.index.write();

        let copied: BTreeMap<String, StateChainHead> = match index.heads.branch(from_branch) {
            None => return 0,
            Some(parent) => match selection {
                None => parent.clone(),
                // Collecting into a map dedups a state named twice (by id
                // and by prefix, or by overlapping prefixes).
                Some(selection) => Self::select_heads(parent, selection)
                    .map(|(state_id, head)| (state_id.clone(), head.clone()))
                    .collect(),
            },
        };

        let count = copied.len();
        if count > 0 {
            for (state_id, head) in &copied {
                self.share_cached(to_branch, state_id, head.head_offset);
            }
            // A copied head has its parent's count, so it has the parent's
            // check of it too.
            let mut counts = self.counts.write();
            let inherited: Vec<(String, CountCheck)> = counts
                .get(&from_branch)
                .map(|parent| {
                    copied
                        .iter()
                        .filter_map(|(state_id, head)| {
                            parent
                                .get(state_id)
                                .filter(|check| check.at == head.head_offset)
                                .map(|check| (state_id.clone(), *check))
                        })
                        .collect()
                })
                .unwrap_or_default();
            if !inherited.is_empty() {
                counts.entry(to_branch).or_default().extend(inherited);
            }
            drop(counts);
            index
                .heads
                .by_branch
                .entry(to_branch)
                .or_default()
                .extend(copied);
        }
        count
    }

    /// Give `branch_id` a reference to whatever is already cached for the
    /// chain head `head_offset` it has just been handed.
    ///
    /// Without this a new branch would only find its parent's cached value
    /// if it happened to read before the parent's next write moved the
    /// parent's entry on. Holding its own reference pins the value the
    /// branch actually inherited. Limited to the per-item and decoded-tree
    /// forms, which share structure with their successors (pinning one costs
    /// a few pointers); the serialized bytes are a flat copy per version and
    /// are shared only on demand, by a read at the same offset.
    fn share_cached(&self, branch_id: BranchId, state_id: &str, head_offset: u64) {
        let cache_key = format!("{}:{}", branch_id.0, state_id);
        self.items_cache.write().adopt(cache_key.clone(), head_offset);
        self.tree_cache.write().adopt(cache_key, head_offset);
    }

    /// The entries of one branch's head map that `selection` covers. A state
    /// covered more than once is yielded more than once; callers dedup.
    fn select_heads<'a>(
        heads: &'a BTreeMap<String, StateChainHead>,
        selection: &'a StateSelection,
    ) -> impl Iterator<Item = (&'a String, &'a StateChainHead)> + 'a {
        let exact = selection
            .state_ids
            .iter()
            .filter_map(move |id| heads.get_key_value(id.as_str()));
        let prefixed = selection.state_prefixes.iter().flat_map(move |prefix| {
            heads
                .range::<str, _>((
                    std::ops::Bound::Included(prefix.as_str()),
                    std::ops::Bound::Unbounded,
                ))
                .take_while(move |(id, _)| id.starts_with(prefix.as_str()))
        });
        exact.chain(prefixed)
    }

    /// The heads of `branch_id` covered by `selection` (all of them when
    /// `selection` is `None`), each state once, ordered by state id.
    pub fn selected_heads(
        &self,
        branch_id: BranchId,
        selection: Option<&StateSelection>,
    ) -> Vec<(String, StateChainHead)> {
        let index = self.index.read();
        let heads = match index.heads.branch(branch_id) {
            Some(h) => h,
            None => return Vec::new(),
        };
        match selection {
            None => heads.iter().map(|(id, h)| (id.clone(), h.clone())).collect(),
            Some(selection) => Self::select_heads(heads, selection)
                .map(|(id, h)| (id.clone(), h.clone()))
                .collect::<BTreeMap<_, _>>()
                .into_iter()
                .collect(),
        }
    }

    /// Install a complete chain head for a branch.
    ///
    /// Used by `create_branch_at` to point a new branch's state head at an
    /// existing position in the parent's chain, without writing new records.
    /// The caller supplies the whole head — including the snapshot accounting
    /// the chain had at that position — because the accounting decides which
    /// kind of snapshot the branch may take next: starting a branch with
    /// "no non-append ops since the last snapshot" while its inherited chain
    /// holds an uncovered Redact/Edit/Set/Delta lets an append-only delta snapshot
    /// walk past that mutation and lose it.
    pub fn insert_head_for_branch(&self, branch_id: BranchId, state_id: &str, head: StateChainHead) {
        let mut index = self.index.write();
        self.share_cached(branch_id, state_id, head.head_offset);
        index.heads.insert((branch_id, state_id.to_string()), head);
    }

    /// Install for `branch_id` the head that `parent` holds for `state_id`,
    /// taken unchanged, as `insert_head_for_branch` does. Where the parent
    /// still holds that head with the same count, the new head also takes
    /// the parent's check of that count, as `copy_heads_for_branch` gives a
    /// copied head.
    pub fn insert_parents_head_for_branch(
        &self,
        parent: BranchId,
        branch_id: BranchId,
        state_id: &str,
        head: StateChainHead,
    ) {
        let mut index = self.index.write();
        let check = index
            .heads
            .get(parent, state_id)
            .filter(|current| current.head_offset == head.head_offset && current.item_count == head.item_count)
            .and_then(|_| self.count_check(parent, state_id, head.head_offset));
        self.share_cached(branch_id, state_id, head.head_offset);
        index.heads.insert((branch_id, state_id.to_string()), head);
        if check.is_some() {
            self.set_count_check(branch_id, state_id, check);
        }
    }

    /// Let `branch_id` search a JSON field of `state_id`'s items, named by the
    /// JSON pointer `field_path`. This reads nothing: the first search does.
    /// Registering a field again as the same `kind` changes nothing. Each
    /// branch registers its own fields.
    pub fn register_field_index(
        &self,
        branch_id: BranchId,
        state_id: &str,
        field_path: &str,
        kind: FieldIndexKind,
    ) -> Result<()> {
        if !field_path.is_empty() && !field_path.starts_with('/') {
            return Err(StoreError::InvalidOperation(format!(
                "field index path '{field_path}' is not a valid JSON pointer (must be empty or \
                 start with '/')"
            )));
        }
        // Every write guard makes the next sync save the registrations.
        let held = self.field_indexes.read().get(branch_id, state_id, field_path);
        if held.is_none_or(|index| index.kind != kind) {
            self.field_indexes
                .write()
                .insert(branch_id, state_id.to_string(), field_path.to_string(), kind);
        }
        Ok(())
    }

    /// The values a registered field has in the state's current value, chunk
    /// by chunk. `None` where the branch hasn't registered the field as this
    /// `kind`, or the state's value isn't a list. An error is the log's.
    fn field_values(
        &self,
        branch_id: BranchId,
        state_id: &str,
        field_path: &str,
        kind: FieldIndexKind,
    ) -> Result<Option<ChunkValues>> {
        let index = self.field_indexes.read().get(branch_id, state_id, field_path);
        let Some(index) = index.filter(|index| index.kind == kind) else {
            return Ok(None);
        };
        let head = || self.get_head(branch_id, state_id).map(|head| head.head_offset);
        let mut found = index.found.lock();
        let at = head();
        if found.0 != at {
            let values = match self.get_state_items(branch_id, state_id) {
                Ok(items) => items.unwrap_or_default().field_values(field_path, kind)?,
                // The value isn't a list, or an item of it isn't JSON.
                Err(StoreError::Deserialization(_)) => return Ok(None),
                Err(error) => return Err(error),
            };
            // A write that moved the head since it was read above leaves these
            // a newer head's values, as in `lookup_state_items`.
            if head() != at {
                return Ok(Some(values));
            }
            *found = (at, values);
        }
        Ok(Some(Arc::clone(&found.1)))
    }

    /// Ordinals of the items whose registered `Number` field is within
    /// `[gte, lte]` (either bound optional), in ascending value order and then
    /// ordinal order, or the exact opposite if `reverse`. `None` if
    /// `branch_id` hasn't registered the field as a `Number`, or the state's
    /// value isn't a list. Another branch's registration doesn't count.
    #[allow(clippy::too_many_arguments)]
    pub fn query_field_index_range(
        &self,
        branch_id: BranchId,
        state_id: &str,
        field_path: &str,
        gte: Option<f64>,
        lte: Option<f64>,
        limit: Option<usize>,
        offset: Option<usize>,
        reverse: bool,
    ) -> Result<Option<Vec<u32>>> {
        let values = self.field_values(branch_id, state_id, field_path, FieldIndexKind::Number)?;
        Ok(values.map(|values| field_index::page(field_index::in_range(&values, gte, lte, reverse), offset, limit)))
    }

    /// Ordinals of the items whose registered `String` field equals `value`,
    /// ascending. `None` as for `query_field_index_range`.
    pub fn query_field_index_eq(
        &self,
        branch_id: BranchId,
        state_id: &str,
        field_path: &str,
        value: &str,
        limit: Option<usize>,
        offset: Option<usize>,
    ) -> Result<Option<Vec<u32>>> {
        let values = self.field_values(branch_id, state_id, field_path, FieldIndexKind::String)?;
        Ok(values.map(|values| field_index::page(field_index::equal_to(&values, value), offset, limit)))
    }

    /// The distinct values of a registered `String` field, sorted, each with
    /// how many items hold it. `None` as for `query_field_index_range`.
    pub fn field_index_value_counts(
        &self,
        branch_id: BranchId,
        state_id: &str,
        field_path: &str,
    ) -> Result<Option<Vec<(String, u32)>>> {
        let values = self.field_values(branch_id, state_id, field_path, FieldIndexKind::String)?;
        Ok(values.map(|values| field_index::value_counts(&values)))
    }

    /// Get all registered state IDs.
    pub fn state_ids(&self) -> Vec<String> {
        self.index.read().strategies.keys().cloned().collect()
    }

    /// Get count of registered states.
    pub fn state_count(&self) -> usize {
        self.index.read().strategies.len()
    }

    /// Clear the cache (useful for testing or memory pressure).
    pub fn clear_cache(&self) {
        self.cache.write().clear();
        self.items_cache.write().clear();
        self.tree_cache.write().clear();
    }

    /// How many times a state value has been rebuilt from the log since this
    /// manager was created. A read served from a cache does not count.
    pub fn reconstruction_count(&self) -> u64 {
        self.reconstructions.load(Ordering::Relaxed)
    }

    /// How many times `save` has encoded `state.bin` or the field indexes
    /// since this manager was made. A save of a value it already saved, in
    /// an unchanged file, encodes nothing.
    pub fn checkpoint_encode_count(&self) -> u64 {
        self.checkpoint_encodes.load(Ordering::Relaxed)
    }

    /// Get cache statistics.
    pub fn cache_len(&self) -> usize {
        self.cache.read().len()
    }

    /// Mark a branch that has just been deleted, or whose creation was
    /// undone after its checkpoint began to save the branch list, so that
    /// `purge_retired_branches` releases what is held for it.
    ///
    /// Its chain heads stay. `state.bin` and `branches.bin` are separate files
    /// written one after the other; if the heads left `state.bin` first, a
    /// crash between the two writes would bring the branch back (still listed
    /// in `branches.bin`) with every state empty. Keeping them until the
    /// deletion itself is durable means a crash can only bring the branch
    /// back whole, or leave unreferenced heads behind — never a branch
    /// stripped of its state.
    pub fn retire_branch(&self, branch_id: BranchId) {
        self.retired_branches.lock().push(branch_id);
    }

    pub(crate) fn unretire_branch(&self, branch_id: BranchId) {
        self.retired_branches.lock().retain(|id| *id != branch_id);
    }

    /// Release what is held for every branch retired so far: its cache
    /// entries (values other branches still reference stay alive for them),
    /// its registered fields, its counts and its chain heads. Call only once
    /// the deletion of those branches has been durably saved. Returns the
    /// number of heads removed. The next `save` writes files without them.
    pub fn purge_retired_branches(&self) -> usize {
        let retired: Vec<BranchId> = std::mem::take(&mut *self.retired_branches.lock());
        self.release_branches(retired)
    }

    /// Drop the registered fields of every branch that `exists` denies. A stop
    /// between a deletion and the save after it leaves the branch's in the
    /// file.
    pub(crate) fn keep_fields_of(&self, exists: impl Fn(BranchId) -> bool) {
        self.field_indexes.write().retain_branches(exists);
    }

    pub(crate) fn release_branch(&self, branch_id: BranchId) {
        self.release_branches(vec![branch_id]);
    }

    fn release_branches(&self, retired: Vec<BranchId>) -> usize {
        if retired.is_empty() {
            return 0;
        }
        for branch_id in &retired {
            let prefix = format!("{}:", branch_id.0);
            self.cache.write().pop_prefix(&prefix);
            self.items_cache.write().pop_prefix(&prefix);
            self.tree_cache.write().pop_prefix(&prefix);
            self.field_indexes.write().remove_branch(*branch_id);
        }
        let mut index = self.index.write();
        // A batch counts outside the store's write lock (see
        // `checked_item_count`), so a count is removed with the heads, under
        // the same lock as they are.
        let mut counts = self.counts.write();
        retired
            .into_iter()
            .filter_map(|branch_id| {
                counts.remove(&branch_id);
                index.heads.remove_branch(branch_id)
            })
            .map(|heads| heads.len())
            .sum()
    }

    /// Total number of chain heads held, across all branches.
    pub fn head_count(&self) -> usize {
        self.index.read().heads.len()
    }

    /// Get compaction statistics for a state.
    ///
    /// Returns the number of operations that would be eliminated by compaction,
    /// and the offset of the oldest operation that's still needed.
    pub fn get_compaction_stats(&self, branch_id: BranchId, state_id: &str) -> Option<CompactionStats> {
        let index = self.index.read();
        let head = index.heads.get(branch_id, state_id)?;
        // Each delta snapshot covers delta_snapshot_every ops; a strategy
        // without delta snapshots never increments delta_snapshots_since_full,
        // so the multiplier is moot there.
        let delta_every = match index.strategies.get(state_id) {
            Some(StateStrategy::AppendLog { delta_snapshot_every, .. })
            | Some(StateStrategy::Tree { delta_snapshot_every, .. }) => *delta_snapshot_every,
            _ => 1,
        };

        Some(CompactionStats {
            ops_since_last_full_snapshot: head.delta_snapshots_since_full * delta_every
                + head.ops_since_delta_snapshot,
            last_full_snapshot_offset: head.last_full_snapshot_offset,
            last_delta_snapshot_offset: head.last_delta_snapshot_offset,
            delta_snapshots_since_full: head.delta_snapshots_since_full,
        })
    }

    /// Count operations in the chain for a state.
    ///
    /// This traverses the chain to count how many records would be eliminated
    /// by creating a full snapshot at the current head.
    pub fn count_chain_operations(&self, branch_id: BranchId, state_id: &str) -> Result<Option<ChainStats>> {
        let index = self.index.read();
        let head = match index.heads.get(branch_id, state_id) {
            Some(h) => h.clone(),
            None => return Ok(None),
        };
        drop(index);

        let log = self
            .log
            .as_ref()
            .ok_or_else(|| StoreError::NotInitialized)?;

        let mut total_ops = 0u64;
        let mut ops_before_snapshot = 0u64;
        let mut total_bytes = 0u64;
        let mut bytes_before_snapshot = 0u64;
        let mut found_full_snapshot = false;
        let mut current_offset = Some(head.head_offset);

        while let Some(offset) = current_offset {
            let record = log.read_at(offset)?;
            let record_size = record.payload.len() as u64;

            let update = StateUpdateRecord::decode(&record)?;

            total_ops += 1;
            total_bytes += record_size;

            if found_full_snapshot {
                ops_before_snapshot += 1;
                bytes_before_snapshot += record_size;
            }

            if matches!(update.operation, StateOperation::Snapshot(_)) {
                found_full_snapshot = true;
            }

            current_offset = update.prev_update_offset;
        }

        Ok(Some(ChainStats {
            total_operations: total_ops,
            operations_before_snapshot: ops_before_snapshot,
            total_bytes,
            bytes_before_snapshot,
            has_full_snapshot: found_full_snapshot,
        }))
    }

    /// Save state index to file.
    pub fn save(&self) -> Result<()> {
        let index = self.index.read();
        let counts = self.counts.read();
        // What both guards show, counted in write guards: a value this
        // checkpoint already saved isn't encoded and hashed again. A store
        // syncs after every batch, and a sync after a record append alone
        // changes neither, so this skips the bulk of the work of that sync on
        // a store with many states.
        let version = (u128::from(self.index.generation()) << 64) | u128::from(self.counts.generation());
        if !self.checkpoint.holds_version(&self.path, version) {
            self.checkpoint_encodes.fetch_add(1, Ordering::Relaxed);
            self.save_index(&index, &counts, version)?;
        }
        drop(counts);
        drop(index);

        // The registered fields hold no data of the store's: one that is lost
        // is registered again. So failing to save them doesn't fail the save
        // of `state.bin`, and `load_from_file` takes a file that doesn't read
        // for none.
        let field_indexes = self.field_indexes.read();
        let version = u128::from(self.field_indexes.generation());
        match field_indexes.save_versioned(&self.field_index_path, version) {
            Ok(true) => {
                self.checkpoint_encodes.fetch_add(1, Ordering::Relaxed);
            }
            Ok(false) => {}
            Err(error) => tracing::warn!(
                %error,
                path = %self.field_index_path.display(),
                "failed to save which fields are indexed; state.bin was saved"
            ),
        }

        Ok(())
    }

    /// Encode and publish `state.bin` from the guards `save` holds.
    fn save_index(
        &self,
        index: &StateIndex,
        counts: &HashMap<BranchId, HashMap<String, CountCheck>>,
        version: u128,
    ) -> Result<()> {
        let encoded = rmp_serde::to_vec(&*index)
            .map_err(|e| StoreError::Serialization(e.to_string()))?;
        let checks = rmp_serde::to_vec(&Self::saved_count_checks(index, counts))
            .inspect_err(|e| {
                tracing::warn!(
                    error = %e,
                    "saving state.bin without the checks of the state counts, which didn't \
                     encode: a head whose check isn't saved is counted again at its first \
                     length read or batch after an open"
                )
            })
            .ok();
        let index_len = (encoded.len() as u64).to_le_bytes();
        let checks_len = checks.as_ref().map(|checks| (checks.len() as u64).to_le_bytes());
        let mut chunks: Vec<&[u8]> =
            vec![STATE_INDEX_MAGIC, &[STATE_INDEX_VERSION], &index_len, &encoded];
        if let (Some(checks), Some(checks_len)) = (&checks, &checks_len) {
            chunks.extend([
                COUNT_CHECKS_MAGIC.as_slice(),
                &[COUNT_CHECK_VERSION],
                checks_len.as_slice(),
                checks.as_slice(),
            ]);
        }
        self.checkpoint.save_versioned(&self.path, Some(version), &chunks)
    }

    fn saved_count_checks(
        index: &StateIndex,
        counts: &HashMap<BranchId, HashMap<String, CountCheck>>,
    ) -> Vec<SavedCountCheck> {
        counts
            .iter()
            .flat_map(|(branch, states)| {
                states.iter().filter_map(move |(state_id, check)| {
                    let head = index.heads.get(*branch, state_id)?;
                    (head.head_offset == check.at).then(|| SavedCountCheck {
                        branch: *branch,
                        state_id: state_id.clone(),
                        at: check.at,
                        count: head.item_count,
                        exact: check.exact,
                    })
                })
            })
            .collect()
    }

    fn read_count_checks(section: &[u8]) -> Option<Vec<SavedCountCheck>> {
        let rest = section.strip_prefix(COUNT_CHECKS_MAGIC.as_slice())?;
        let (&version, rest) = rest.split_first()?;
        let (len, body) = rest.split_first_chunk::<8>()?;
        if version != COUNT_CHECK_VERSION || u64::from_le_bytes(*len) != body.len() as u64 {
            return None;
        }
        rmp_serde::from_slice(body).ok()
    }

    /// Load state index from file.
    fn load_from_file(&self) -> Result<()> {
        let mut file = File::open(&self.path)?;

        // Read magic
        let mut magic = [0u8; 4];
        file.read_exact(&mut magic)?;
        if &magic != STATE_INDEX_MAGIC {
            return Err(StoreError::InvalidFormat(
                "Invalid state index magic".into(),
            ));
        }

        // Read version
        let mut version = [0u8; 1];
        file.read_exact(&mut version)?;
        if version[0] != STATE_INDEX_VERSION {
            return Err(StoreError::InvalidFormat(format!(
                "Unsupported state index version: {}",
                version[0]
            )));
        }

        // Read index
        let mut len_bytes = [0u8; 8];
        file.read_exact(&mut len_bytes)?;
        let len = u64::from_le_bytes(len_bytes) as usize;

        let mut encoded = vec![0u8; len];
        file.read_exact(&mut encoded)?;

        let index: StateIndex = rmp_serde::from_slice(&encoded)
            .map_err(|e| StoreError::Deserialization(e.to_string()))?;

        let mut section = Vec::new();
        let checks = match file.read_to_end(&mut section) {
            Ok(_) => Self::read_count_checks(&section).unwrap_or_default(),
            Err(_) => Vec::new(),
        };

        *self.index.write() = index;

        *self.field_indexes.write() = FieldIndexes::load(&self.field_index_path).unwrap_or_default();

        let index = self.index.read();
        let mut counts = self.counts.write();
        for saved in checks {
            let holds = index.heads.get(saved.branch, &saved.state_id).is_some_and(|head| {
                head.head_offset == saved.at && head.item_count == saved.count
            });
            if holds {
                counts
                    .entry(saved.branch)
                    .or_default()
                    .insert(saved.state_id, CountCheck { at: saved.at, exact: saved.exact });
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{BranchId, RecordInput, Sequence, Timestamp};
    use tempfile::TempDir;

    const TEST_BRANCH: BranchId = BranchId(1);

    fn setup_test() -> (TempDir, Arc<RecordLog>, StateManager) {
        let dir = TempDir::new().unwrap();
        let log = Arc::new(RecordLog::open(dir.path().join("records.log")).unwrap());
        let mut manager = StateManager::new(dir.path().join("state.bin")).unwrap();
        manager.set_log(Arc::clone(&log));
        (dir, log, manager)
    }

    fn append_state_update(
        log: &RecordLog,
        state_id: &str,
        prev_offset: Option<u64>,
        operation: StateOperation,
        seq: u64,
    ) -> u64 {
        let update = StateUpdateRecord {
            record_id: crate::types::RecordId(0), // Will be assigned
            global_sequence: Sequence(seq),
            state_id: state_id.to_string(),
            prev_update_offset: prev_offset,
            operation,
            timestamp: Timestamp::now(),
        };

        let payload = serde_json::to_vec(&update).unwrap();
        let input = RecordInput::raw("state_update", payload);
        let (_, offset) = log.append(input, BranchId(1), Sequence(seq)).unwrap();
        offset
    }

    #[test]
    fn test_register_and_update() {
        let (_dir, log, manager) = setup_test();

        manager
            .register_state(StateRegistration {
                id: "counter".to_string(),
                strategy: StateStrategy::Snapshot,
                initial_value: None,
            })
            .unwrap();

        // Append state update to log
        let offset = append_state_update(
            &log,
            "counter",
            None,
            StateOperation::Set(b"42".to_vec()),
            1,
        );

        // Record in manager
        manager
            .record_update(TEST_BRANCH, "counter", offset, &StateOperation::Set(b"42".to_vec()))
            .unwrap();

        // Get state
        let state = manager.get_state(TEST_BRANCH, "counter").unwrap().unwrap();
        assert_eq!(state, b"42");
    }

    /// A write that moves a branch's head while a lookup of its items is
    /// between reading the head and materializing it leaves the lookup with
    /// the newer value. That value isn't filed under the older head, where a
    /// branch still at that head would take it for its own (#70): here a
    /// batch's count on a branch forked at the head, which the race would
    /// set to the newer value's length.
    #[test]
    fn a_lookup_whose_head_moves_before_it_materializes_caches_nothing_under_the_old_head() {
        const SIDE: BranchId = BranchId(2);
        let (_dir, log, manager) = setup_test();
        manager
            .register_state(StateRegistration {
                id: "items".to_string(),
                strategy: StateStrategy::AppendLog {
                    delta_snapshot_every: 100,
                    full_snapshot_every: 100,
                },
                initial_value: None,
            })
            .unwrap();
        let first = StateOperation::Append(b"1".to_vec());
        let at_fork = append_state_update(&log, "items", None, first.clone(), 1);
        manager.record_update(TEST_BRANCH, "items", at_fork, &first).unwrap();
        manager.copy_heads_for_branch(TEST_BRANCH, SIDE, None);
        // Unchecked on both branches, as heads loaded from state.bin are.
        manager.set_count_check(TEST_BRANCH, "items", None);
        manager.set_count_check(SIDE, "items", None);

        // The main branch's count reads its head, then a write moves it on.
        let log_for_hook = Arc::clone(&log);
        manager.set_test_hook("items lookup: head read", move |manager: &StateManager| {
            let second = StateOperation::Append(b"2".to_vec());
            let offset = append_state_update(&log_for_hook, "items", Some(at_fork), second.clone(), 2);
            manager.record_update(TEST_BRANCH, "items", offset, &second).unwrap();
        });
        manager.checked_item_count(TEST_BRANCH, "items").unwrap();
        assert!(manager.test_hooks.lock().is_empty(), "the write ran inside the lookup");
        assert_eq!(manager.get_head(TEST_BRANCH, "items").unwrap().item_count, 2);

        assert!(
            manager.items_cache.write().live_at(at_fork).is_none(),
            "nothing is filed under the head the write moved past"
        );
        assert_eq!(manager.checked_item_count(SIDE, "items").unwrap(), ItemCount::Counted(1), "the side branch holds one item");
        let side_items = manager.get_state_items(SIDE, "items").unwrap().unwrap();
        assert_eq!(side_items.len(), 1);
    }

    /// The tree cache's form of #70: a write that moves the head while a
    /// tree read is between its head read and the materialization leaves
    /// the read with the newer tree, which isn't filed under the older head,
    /// where a fork still at that head would read it as its own.
    #[test]
    fn a_tree_read_whose_head_moves_before_it_materializes_caches_nothing_under_the_old_head() {
        const SIDE: BranchId = BranchId(2);
        let (_dir, log, manager) = setup_test();
        manager
            .register_state(StateRegistration {
                id: "files".to_string(),
                strategy: StateStrategy::Tree {
                    delta_snapshot_every: 100,
                    full_snapshot_every: 100,
                },
                initial_value: None,
            })
            .unwrap();
        let entry = crate::types::TreeEntry { blob_hash: "ab".repeat(32), size: 1, mode: 0o644 };
        let first = StateOperation::TreeSet { path: "a".into(), entry: entry.clone() };
        let at_fork = append_state_update(&log, "files", None, first.clone(), 1);
        manager.record_update(TEST_BRANCH, "files", at_fork, &first).unwrap();
        manager.copy_heads_for_branch(TEST_BRANCH, SIDE, None);

        let log_for_hook = Arc::clone(&log);
        manager.set_test_hook("tree lookup: head read", move |manager: &StateManager| {
            let second = StateOperation::TreeSet { path: "b".into(), entry };
            let offset = append_state_update(&log_for_hook, "files", Some(at_fork), second.clone(), 2);
            manager.record_update(TEST_BRANCH, "files", offset, &second).unwrap();
        });
        assert_eq!(manager.get_tree_state(TEST_BRANCH, "files").unwrap().unwrap().len(), 2, "the newer tree");
        assert!(manager.test_hooks.lock().is_empty(), "the write ran inside the read");

        assert!(manager.tree_cache.write().live_at(at_fork).is_none(), "nothing filed under the old head");
        let side = manager.get_tree_state(SIDE, "files").unwrap().unwrap();
        assert_eq!(side.keys().collect::<Vec<_>>(), ["a"], "the fork's own tree");
    }

    /// A state "items" on the main branch holding `ops` appended in order,
    /// whose head then has the stored count `stale` and no check, as a head
    /// loaded from state.bin a release counted wrong would.
    fn stale_head(ops: &[StateOperation], stale: usize) -> (TempDir, Arc<RecordLog>, StateManager) {
        let (dir, log, manager) = setup_test();
        manager
            .register_state(StateRegistration {
                id: "items".to_string(),
                strategy: StateStrategy::AppendLog {
                    delta_snapshot_every: 100,
                    full_snapshot_every: 100,
                },
                initial_value: None,
            })
            .unwrap();
        let mut prev = None;
        for (seq, op) in ops.iter().enumerate() {
            let offset = append_state_update(&log, "items", prev, op.clone(), seq as u64 + 1);
            manager.record_update(TEST_BRANCH, "items", offset, op).unwrap();
            prev = Some(offset);
        }
        manager.index.write().heads.get_mut(TEST_BRANCH, "items").unwrap().item_count = stale;
        manager.set_count_check(TEST_BRANCH, "items", None);
        (dir, log, manager)
    }

    fn appends(n: u8) -> Vec<StateOperation> {
        (1..=n).map(|i| StateOperation::Append(vec![b'0' + i])).collect()
    }

    /// A count on another thread can correct a stale head between a
    /// reader's read of the head and its read of the head's check. The
    /// reader takes both under one lock, so it never pairs the stale count
    /// it copied with the check that vouches for the corrected one: here a
    /// batch's count, which would return the stale count as its first
    /// ordinal.
    #[test]
    fn a_count_never_returns_a_stale_count_a_check_landed_beside() {
        let (_dir, _log, manager) = stale_head(&appends(3), 0);
        manager.set_test_hook("count: head read", |manager: &StateManager| {
            assert_eq!(manager.checked_item_count(TEST_BRANCH, "items").unwrap(), ItemCount::Counted(3));
        });
        assert_eq!(manager.checked_item_count(TEST_BRANCH, "items").unwrap(), ItemCount::Counted(3));
        assert!(manager.test_hooks.lock().is_empty(), "the other count ran in between");
    }

    /// The same race for the item lookups' head-record paths: a count that
    /// lands after the lookup copied the head (stored count 4, one too
    /// many) must not let the copy's last index, 3, be served from the head
    /// record as if it were in range. `get_state_item` counts an unchecked
    /// head before its fast path, so it reads the counted head.
    #[test]
    fn an_item_lookup_never_serves_a_stale_last_index_a_check_landed_beside() {
        let correct = |manager: &StateManager| {
            assert_eq!(manager.checked_item_count(TEST_BRANCH, "items").unwrap(), ItemCount::Counted(3));
        };

        let (_dir, _log, manager) = stale_head(&appends(3), 4);
        manager.set_test_hook("item lookup: cache missed", correct);
        assert_eq!(manager.get_state_items_by_ordinal(TEST_BRANCH, "items", &[3]).unwrap(), [None]);
        assert!(manager.test_hooks.lock().is_empty());

        let batch = StateOperation::AppendMany(vec![b"1".to_vec(), b"2".to_vec(), b"3".to_vec()]);
        let (_dir, _log, manager) = stale_head(&[batch], 4);
        assert_eq!(manager.get_state_item(TEST_BRANCH, "items", 3).unwrap(), None);
        assert_eq!(manager.get_head(TEST_BRANCH, "items").unwrap().item_count, 3, "the lookup counted the head first");
    }

    /// A count read without the store's write lock can race a write that
    /// lands after the value is read: the older value's count isn't stored
    /// over the count the write set, and the answer says that the head
    /// moved.
    #[test]
    fn a_count_read_before_a_write_isnt_stored_over_the_writes_count() {
        let (_dir, log, manager) = setup_test();
        manager
            .register_state(StateRegistration {
                id: "items".to_string(),
                strategy: StateStrategy::AppendLog {
                    delta_snapshot_every: 100,
                    full_snapshot_every: 100,
                },
                initial_value: None,
            })
            .unwrap();
        let first = StateOperation::Append(b"1".to_vec());
        let before = append_state_update(&log, "items", None, first.clone(), 1);
        manager.record_update(TEST_BRANCH, "items", before, &first).unwrap();
        manager.set_count_check(TEST_BRANCH, "items", None);

        let log_for_hook = Arc::clone(&log);
        manager.set_test_hook("count: value read", move |manager: &StateManager| {
            let second = StateOperation::Append(b"2".to_vec());
            let offset = append_state_update(&log_for_hook, "items", Some(before), second.clone(), 2);
            manager.record_update(TEST_BRANCH, "items", offset, &second).unwrap();
        });
        assert_eq!(manager.checked_item_count(TEST_BRANCH, "items").unwrap(), ItemCount::Moved);
        assert!(manager.test_hooks.lock().is_empty(), "the write ran after the read");
        assert_eq!(manager.get_head(TEST_BRANCH, "items").unwrap().item_count, 2, "the write's count stands");
        assert_eq!(manager.get_state_items(TEST_BRANCH, "items").unwrap().unwrap().len(), 2);
    }

    /// A fork copies the parent's heads and, for each head the parent has
    /// checked at the same offset, the check too, so the fork's first batch
    /// takes the count without reading the value again.
    #[test]
    fn a_fork_takes_the_parents_check_of_a_head_it_copies() {
        const SIDE: BranchId = BranchId(2);
        let (_dir, _log, manager) = stale_head(&appends(3), 0);
        assert_eq!(manager.checked_item_count(TEST_BRANCH, "items").unwrap(), ItemCount::Counted(3));
        let offset = manager.get_head(TEST_BRANCH, "items").unwrap().head_offset;

        manager.copy_heads_for_branch(TEST_BRANCH, SIDE, None);
        let check = manager.count_check(SIDE, "items", offset).expect("the fork has the parent's check");
        assert!(check.exact);
        manager.clear_cache();
        let before = manager.reconstruction_count();
        assert_eq!(manager.checked_item_count(SIDE, "items").unwrap(), ItemCount::Counted(3));
        assert_eq!(manager.reconstruction_count(), before, "the fork's count read nothing");
    }

    #[test]
    fn purging_a_retired_branch_drops_a_count_checked_after_it_was_retired() {
        let (_dir, log, manager) = setup_test();
        manager
            .register_state(StateRegistration {
                id: "items".to_string(),
                strategy: StateStrategy::AppendLog {
                    delta_snapshot_every: 100,
                    full_snapshot_every: 100,
                },
                initial_value: None,
            })
            .unwrap();
        let append = StateOperation::Append(b"1".to_vec());
        let offset = append_state_update(&log, "items", None, append.clone(), 1);
        manager.record_update(TEST_BRANCH, "items", offset, &append).unwrap();
        assert!(manager.counts.read().contains_key(&TEST_BRANCH), "the write checked its count");

        manager.retire_branch(TEST_BRANCH);
        assert!(manager.counts.read().contains_key(&TEST_BRANCH), "retiring releases nothing");
        manager.counts.write().remove(&TEST_BRANCH);
        assert_eq!(manager.checked_item_count(TEST_BRANCH, "items").unwrap(), ItemCount::Counted(1));
        assert!(
            manager.counts.read().contains_key(&TEST_BRANCH),
            "the count landed after the retire, beside the heads still held"
        );

        assert_eq!(manager.purge_retired_branches(), 1);
        assert!(!manager.counts.read().contains_key(&TEST_BRANCH), "it goes with the heads");
    }

    /// A batch moves the chain head by one operation and all of its items,
    /// stays append-only for the snapshot schedule, and materializes as its
    /// items in order after what came before.
    #[test]
    fn test_append_many_head_accounting() {
        let (_dir, log, manager) = setup_test();
        manager
            .register_state(StateRegistration {
                id: "items".to_string(),
                strategy: StateStrategy::AppendLog {
                    delta_snapshot_every: 2,
                    full_snapshot_every: 100,
                },
                initial_value: None,
            })
            .unwrap();

        let first = StateOperation::Append(b"1".to_vec());
        let offset1 = append_state_update(&log, "items", None, first.clone(), 1);
        manager.record_update(TEST_BRANCH, "items", offset1, &first).unwrap();

        let batch = StateOperation::AppendMany(vec![b"2".to_vec(), b"3".to_vec(), b"4".to_vec()]);
        let offset2 = append_state_update(&log, "items", Some(offset1), batch.clone(), 2);
        manager.record_update(TEST_BRANCH, "items", offset2, &batch).unwrap();

        let head = manager.get_head(TEST_BRANCH, "items").unwrap();
        assert_eq!(head.head_offset, offset2);
        assert_eq!(head.item_count, 4);
        assert_eq!(head.ops_since_delta_snapshot, 2);
        assert!(!head.has_non_append_since_snapshot);
        assert_eq!(manager.snapshot_needed(TEST_BRANCH, "items"), Some(SnapshotNeeded::Delta));
        assert_eq!(manager.get_state(TEST_BRANCH, "items").unwrap().unwrap(), b"[1,2,3,4]");
        assert_eq!(manager.get_state_item(TEST_BRANCH, "items", 3).unwrap().unwrap(), b"4");
    }

    #[test]
    fn test_chain_reconstruction() {
        let (_dir, log, manager) = setup_test();

        manager
            .register_state(StateRegistration {
                id: "items".to_string(),
                strategy: StateStrategy::AppendLog {
                    delta_snapshot_every: 10,
                    full_snapshot_every: 5,
                },
                initial_value: None,
            })
            .unwrap();

        // Build chain
        let offset1 = append_state_update(
            &log,
            "items",
            None,
            StateOperation::Append(b"1".to_vec()),
            1,
        );
        manager
            .record_update(TEST_BRANCH, "items", offset1, &StateOperation::Append(b"1".to_vec()))
            .unwrap();

        let offset2 = append_state_update(
            &log,
            "items",
            Some(offset1),
            StateOperation::Append(b"2".to_vec()),
            2,
        );
        manager
            .record_update(TEST_BRANCH, "items", offset2, &StateOperation::Append(b"2".to_vec()))
            .unwrap();

        let offset3 = append_state_update(
            &log,
            "items",
            Some(offset2),
            StateOperation::Append(b"3".to_vec()),
            3,
        );
        manager
            .record_update(TEST_BRANCH, "items", offset3, &StateOperation::Append(b"3".to_vec()))
            .unwrap();

        // Reconstruct state
        let state = manager.get_state(TEST_BRANCH, "items").unwrap().unwrap();
        let arr: Vec<i32> = serde_json::from_slice(&state).unwrap();
        assert_eq!(arr, vec![1, 2, 3]);
    }

    #[test]
    fn test_snapshot_breaks_chain() {
        let (_dir, log, manager) = setup_test();

        manager
            .register_state(StateRegistration {
                id: "items".to_string(),
                strategy: StateStrategy::AppendLog {
                    delta_snapshot_every: 10,
                    full_snapshot_every: 5,
                },
                initial_value: None,
            })
            .unwrap();

        // Build chain
        let offset1 = append_state_update(
            &log,
            "items",
            None,
            StateOperation::Append(b"1".to_vec()),
            1,
        );
        manager
            .record_update(TEST_BRANCH, "items", offset1, &StateOperation::Append(b"1".to_vec()))
            .unwrap();

        let offset2 = append_state_update(
            &log,
            "items",
            Some(offset1),
            StateOperation::Append(b"2".to_vec()),
            2,
        );
        manager
            .record_update(TEST_BRANCH, "items", offset2, &StateOperation::Append(b"2".to_vec()))
            .unwrap();

        // Snapshot
        let snapshot_data = serde_json::to_vec(&serde_json::json!([1, 2])).unwrap();
        let snapshot_op = StateOperation::Snapshot(snapshot_data.clone());
        let offset3 = append_state_update(&log, "items", Some(offset2), snapshot_op.clone(), 3);
        manager
            .record_update(TEST_BRANCH, "items", offset3, &snapshot_op)
            .unwrap();

        // More appends after snapshot
        let offset4 = append_state_update(
            &log,
            "items",
            Some(offset3),
            StateOperation::Append(b"3".to_vec()),
            4,
        );
        manager
            .record_update(TEST_BRANCH, "items", offset4, &StateOperation::Append(b"3".to_vec()))
            .unwrap();

        // Reconstruction should start from snapshot
        let state = manager.get_state(TEST_BRANCH, "items").unwrap().unwrap();
        let arr: Vec<i32> = serde_json::from_slice(&state).unwrap();
        assert_eq!(arr, vec![1, 2, 3]);

        // Check ops_since_delta_snapshot
        let head = manager.get_head(TEST_BRANCH, "items").unwrap();
        assert_eq!(head.ops_since_delta_snapshot, 1);
    }

    #[test]
    fn test_cache_hit() {
        let (_dir, log, manager) = setup_test();

        manager
            .register_state(StateRegistration {
                id: "data".to_string(),
                strategy: StateStrategy::Snapshot,
                initial_value: None,
            })
            .unwrap();

        let offset = append_state_update(
            &log,
            "data",
            None,
            StateOperation::Set(b"\"cached\"".to_vec()),
            1,
        );
        manager
            .record_update(TEST_BRANCH, "data", offset, &StateOperation::Set(b"\"cached\"".to_vec()))
            .unwrap();

        let before = manager.reconstruction_count();
        let _ = manager.get_state(TEST_BRANCH, "data").unwrap();
        let rebuilds = manager.reconstruction_count();
        assert!(rebuilds > before, "setup: the first read rebuilt the state");

        // Second call - cache hit (no additional disk reads)
        let state = manager.get_state(TEST_BRANCH, "data").unwrap().unwrap();
        assert_eq!(state, b"\"cached\"");
        assert_eq!(manager.reconstruction_count(), rebuilds, "the repeat read rebuilt the state");
    }

    #[test]
    fn test_cache_invalidation() {
        let (_dir, log, manager) = setup_test();

        manager
            .register_state(StateRegistration {
                id: "data".to_string(),
                strategy: StateStrategy::Snapshot,
                initial_value: None,
            })
            .unwrap();

        let offset1 = append_state_update(
            &log,
            "data",
            None,
            StateOperation::Set(b"\"v1\"".to_vec()),
            1,
        );
        manager
            .record_update(TEST_BRANCH, "data", offset1, &StateOperation::Set(b"\"v1\"".to_vec()))
            .unwrap();

        // Populate cache
        let _ = manager.get_state(TEST_BRANCH, "data").unwrap();

        // Update invalidates cache
        let offset2 = append_state_update(
            &log,
            "data",
            Some(offset1),
            StateOperation::Set(b"\"v2\"".to_vec()),
            2,
        );
        manager
            .record_update(TEST_BRANCH, "data", offset2, &StateOperation::Set(b"\"v2\"".to_vec()))
            .unwrap();

        // Next read gets new value
        let state = manager.get_state(TEST_BRANCH, "data").unwrap().unwrap();
        assert_eq!(state, b"\"v2\"");
    }

    #[test]
    fn test_nonexistent_state() {
        let (_dir, _log, manager) = setup_test();

        let state = manager.get_state(TEST_BRANCH, "nonexistent").unwrap();
        assert!(state.is_none());
    }

    #[test]
    fn test_persistence() {
        let dir = TempDir::new().unwrap();
        let state_path = dir.path().join("state.bin");
        let log_path = dir.path().join("records.log");

        // Create and save
        {
            let log = Arc::new(RecordLog::open(&log_path).unwrap());
            let mut manager = StateManager::new(&state_path).unwrap();
            manager.set_log(Arc::clone(&log));

            manager
                .register_state(StateRegistration {
                    id: "test".to_string(),
                    strategy: StateStrategy::Snapshot,
                    initial_value: None,
                })
                .unwrap();

            let offset = append_state_update(
                &log,
                "test",
                None,
                StateOperation::Set(b"\"persisted\"".to_vec()),
                1,
            );
            manager
                .record_update(TEST_BRANCH, "test", offset, &StateOperation::Set(b"\"persisted\"".to_vec()))
                .unwrap();

            manager.save().unwrap();
        }

        // Load and verify
        {
            let log = Arc::new(RecordLog::open(&log_path).unwrap());
            let mut manager = StateManager::load(&state_path).unwrap();
            manager.set_log(Arc::clone(&log));

            let state = manager.get_state(TEST_BRANCH, "test").unwrap().unwrap();
            assert_eq!(state, b"\"persisted\"");
        }
    }

    #[test]
    fn test_delta_snapshot_reconstruction() {
        let (_dir, log, manager) = setup_test();

        manager
            .register_state(StateRegistration {
                id: "items".to_string(),
                strategy: StateStrategy::AppendLog {
                    delta_snapshot_every: 3,
                    full_snapshot_every: 3,
                },
                initial_value: None,
            })
            .unwrap();

        // Build chain with appends
        let offset1 = append_state_update(
            &log,
            "items",
            None,
            StateOperation::Append(b"1".to_vec()),
            1,
        );
        manager
            .record_update(TEST_BRANCH, "items", offset1, &StateOperation::Append(b"1".to_vec()))
            .unwrap();

        let offset2 = append_state_update(
            &log,
            "items",
            Some(offset1),
            StateOperation::Append(b"2".to_vec()),
            2,
        );
        manager
            .record_update(TEST_BRANCH, "items", offset2, &StateOperation::Append(b"2".to_vec()))
            .unwrap();

        // Delta snapshot
        let delta_data = serde_json::to_vec(&serde_json::json!([1, 2])).unwrap();
        let delta_op = StateOperation::DeltaSnapshot(delta_data.clone());
        let offset3 = append_state_update(&log, "items", Some(offset2), delta_op.clone(), 3);
        manager.record_update(TEST_BRANCH, "items", offset3, &delta_op).unwrap();

        // More appends after delta
        let offset4 = append_state_update(
            &log,
            "items",
            Some(offset3),
            StateOperation::Append(b"3".to_vec()),
            4,
        );
        manager
            .record_update(TEST_BRANCH, "items", offset4, &StateOperation::Append(b"3".to_vec()))
            .unwrap();

        let offset5 = append_state_update(
            &log,
            "items",
            Some(offset4),
            StateOperation::Append(b"4".to_vec()),
            5,
        );
        manager
            .record_update(TEST_BRANCH, "items", offset5, &StateOperation::Append(b"4".to_vec()))
            .unwrap();

        // Reconstruct - should use delta snapshot as base
        let state = manager.get_state(TEST_BRANCH, "items").unwrap().unwrap();
        let arr: Vec<i32> = serde_json::from_slice(&state).unwrap();
        assert_eq!(arr, vec![1, 2, 3, 4]);

        // Check tracking
        let head = manager.get_head(TEST_BRANCH, "items").unwrap();
        assert_eq!(head.ops_since_delta_snapshot, 2); // Two appends after delta
        assert_eq!(head.delta_snapshots_since_full, 1); // One delta snapshot
    }

    #[test]
    fn test_multiple_delta_snapshots_reconstruction() {
        let (_dir, log, manager) = setup_test();

        manager
            .register_state(StateRegistration {
                id: "items".to_string(),
                strategy: StateStrategy::AppendLog {
                    delta_snapshot_every: 2,
                    full_snapshot_every: 5,
                },
                initial_value: None,
            })
            .unwrap();

        // First delta snapshot: [1, 2]
        let delta1 = serde_json::to_vec(&serde_json::json!([1, 2])).unwrap();
        let op1 = StateOperation::DeltaSnapshot(delta1);
        let offset1 = append_state_update(&log, "items", None, op1.clone(), 1);
        manager.record_update(TEST_BRANCH, "items", offset1, &op1).unwrap();

        // Second delta snapshot: [3, 4]
        let delta2 = serde_json::to_vec(&serde_json::json!([3, 4])).unwrap();
        let op2 = StateOperation::DeltaSnapshot(delta2);
        let offset2 = append_state_update(&log, "items", Some(offset1), op2.clone(), 2);
        manager.record_update(TEST_BRANCH, "items", offset2, &op2).unwrap();

        // Append after deltas
        let offset3 = append_state_update(
            &log,
            "items",
            Some(offset2),
            StateOperation::Append(b"5".to_vec()),
            3,
        );
        manager
            .record_update(TEST_BRANCH, "items", offset3, &StateOperation::Append(b"5".to_vec()))
            .unwrap();

        // Reconstruct - should traverse both delta snapshots
        let state = manager.get_state(TEST_BRANCH, "items").unwrap().unwrap();
        let arr: Vec<i32> = serde_json::from_slice(&state).unwrap();
        assert_eq!(arr, vec![1, 2, 3, 4, 5]);

        // Check tracking
        let head = manager.get_head(TEST_BRANCH, "items").unwrap();
        assert_eq!(head.delta_snapshots_since_full, 2);
    }

    #[test]
    fn test_full_snapshot_resets_deltas() {
        let (_dir, log, manager) = setup_test();

        manager
            .register_state(StateRegistration {
                id: "items".to_string(),
                strategy: StateStrategy::AppendLog {
                    delta_snapshot_every: 2,
                    full_snapshot_every: 2,
                },
                initial_value: None,
            })
            .unwrap();

        // Delta snapshot
        let delta1 = serde_json::to_vec(&serde_json::json!([1, 2])).unwrap();
        let op1 = StateOperation::DeltaSnapshot(delta1);
        let offset1 = append_state_update(&log, "items", None, op1.clone(), 1);
        manager.record_update(TEST_BRANCH, "items", offset1, &op1).unwrap();

        assert_eq!(
            manager.get_head(TEST_BRANCH, "items").unwrap().delta_snapshots_since_full,
            1
        );

        // Full snapshot - should reset delta counter
        let full = serde_json::to_vec(&serde_json::json!([1, 2])).unwrap();
        let op2 = StateOperation::Snapshot(full);
        let offset2 = append_state_update(&log, "items", Some(offset1), op2.clone(), 2);
        manager.record_update(TEST_BRANCH, "items", offset2, &op2).unwrap();

        let head = manager.get_head(TEST_BRANCH, "items").unwrap();
        assert_eq!(head.delta_snapshots_since_full, 0);
        assert!(head.last_full_snapshot_offset.is_some());
    }

    #[test]
    fn test_get_state_items_split_and_staleness() {
        let (_dir, log, manager) = setup_test();

        manager
            .register_state(StateRegistration {
                id: "items".to_string(),
                strategy: StateStrategy::AppendLog {
                    delta_snapshot_every: 10,
                    full_snapshot_every: 5,
                },
                initial_value: None,
            })
            .unwrap();

        // Nonexistent state -> None
        assert!(manager.get_state_items(TEST_BRANCH, "items").unwrap().is_none());

        let item1 = serde_json::to_vec(&serde_json::json!({"id": "a", "n": 1})).unwrap();
        let offset1 =
            append_state_update(&log, "items", None, StateOperation::Append(item1.clone()), 1);
        manager
            .record_update(TEST_BRANCH, "items", offset1, &StateOperation::Append(item1))
            .unwrap();

        let items = manager.get_state_items(TEST_BRANCH, "items").unwrap().unwrap();
        assert_eq!(items.len(), 1);
        let parsed: serde_json::Value = serde_json::from_slice(&items.get(0).unwrap().unwrap()).unwrap();
        assert_eq!(parsed["id"], "a");

        // Append again — cached items must be invalidated by head_offset change
        let item2 = serde_json::to_vec(&serde_json::json!({"id": "b", "n": 2})).unwrap();
        let offset2 = append_state_update(
            &log,
            "items",
            Some(offset1),
            StateOperation::Append(item2.clone()),
            2,
        );
        manager
            .record_update(TEST_BRANCH, "items", offset2, &StateOperation::Append(item2))
            .unwrap();

        let items = manager.get_state_items(TEST_BRANCH, "items").unwrap().unwrap();
        assert_eq!(items.len(), 2);
        let parsed: serde_json::Value = serde_json::from_slice(&items.get(1).unwrap().unwrap()).unwrap();
        assert_eq!(parsed["id"], "b");

        // Item bytes must reparse to exactly what the full state contains
        let full = manager.get_state(TEST_BRANCH, "items").unwrap().unwrap();
        let full_arr: Vec<serde_json::Value> = serde_json::from_slice(&full).unwrap();
        for (i, item) in items.iter().enumerate() {
            let v: serde_json::Value = serde_json::from_slice(&item.unwrap()).unwrap();
            assert_eq!(v, full_arr[i]);
        }
    }

    /// Write to `items` with the encoding the store uses. `append_state_update`
    /// writes the older JSON form, whose items are always held in memory.
    fn write_encoded(log: &RecordLog, manager: &StateManager, prev: Option<u64>, operation: StateOperation) -> u64 {
        let update = StateUpdateRecord {
            record_id: crate::types::RecordId(0),
            global_sequence: Sequence(1),
            state_id: "items".into(),
            prev_update_offset: prev,
            operation,
            timestamp: Timestamp::now(),
        };
        let (payload, encoding) = update.encode().unwrap();
        let input = RecordInput { encoding, ..RecordInput::raw("state_update", payload) };
        let (_, offset) = log.append(input, TEST_BRANCH, Sequence(1)).unwrap();
        manager.record_update(TEST_BRANCH, "items", offset, &update.operation).unwrap();
        offset
    }

    /// Every state write takes the item cache's lock, so a read that held it
    /// while it read the log would make them all wait.
    #[test]
    fn the_item_cache_is_unlocked_while_the_log_is_read() {
        use crate::records::log::BEFORE_READ_RANGE;
        let (_dir, log, manager) = setup_test();
        let first = write_encoded(&log, &manager, None, StateOperation::Append(b"1".to_vec()));
        write_encoded(&log, &manager, Some(first), StateOperation::Append(b"2".to_vec()));
        let manager = Arc::new(manager);
        let reads = Arc::new(AtomicU64::new(0));
        let (seen, counted) = (Arc::clone(&manager), Arc::clone(&reads));
        BEFORE_READ_RANGE.set(Some(Box::new(move || {
            assert!(seen.items_cache.try_write().is_some(), "the item cache is locked");
            counted.fetch_add(1, Ordering::Relaxed);
        })));
        let read = |get: &dyn Fn()| {
            manager.cache.write().clear();
            let before = reads.load(Ordering::Relaxed);
            get();
            assert_ne!(reads.load(Ordering::Relaxed), before, "nothing was read");
        };
        manager.get_state_items(TEST_BRANCH, "items").unwrap().unwrap();
        read(&|| assert_eq!(manager.get_state(TEST_BRANCH, "items").unwrap().unwrap(), b"[1,2]"));
        read(&|| assert_eq!(manager.get_state_item(TEST_BRANCH, "items", 0).unwrap().unwrap(), b"1"));
        read(&|| assert_eq!(manager.get_state_items_by_ordinal(TEST_BRANCH, "items", &[1]).unwrap(), [Some(b"2".to_vec())]));
        BEFORE_READ_RANGE.set(None);
    }

    /// Only an item that was written since the list was read, or that the log
    /// spells in another way than the value does, is in memory.
    #[test]
    fn a_list_read_from_the_log_holds_only_what_the_log_does_not() {
        let (_dir, log, manager) = setup_test();
        let mut prev = None;
        let mut write = |operation| prev = Some(write_encoded(&log, &manager, prev, operation));
        let held = || manager.get_state_items(TEST_BRANCH, "items").unwrap().unwrap().held_bytes();
        write(StateOperation::Snapshot(br#"[ {"a":1}, "b" ,3]"#.to_vec()));
        assert_eq!(held(), 0);
        manager.clear_cache();
        write(StateOperation::AppendMany(vec![b"[4]".to_vec(), b"[ 5 ]".to_vec()]));
        assert_eq!(held(), "[5]".len());
        write(StateOperation::Append(b"\"six\"".to_vec()));
        assert_eq!(held(), "[5]".len() + "\"six\"".len());
        manager.clear_cache();
        assert_eq!(held(), "[5]".len());
        let items = manager.get_state_items(TEST_BRANCH, "items").unwrap().unwrap();
        assert_eq!(items.to_json(0, 9).unwrap(), br#"[{"a":1},"b",3,[4],[5],"six"]"#);
        assert_eq!(items.to_json(1, 3).unwrap(), br#"["b",3]"#);
        log.sync().unwrap();
        assert_eq!(items.to_json(0, 9).unwrap(), br#"[{"a":1},"b",3,[4],[5],"six"]"#);
    }

    #[test]
    fn test_get_state_items_redact_invalidation() {
        let (_dir, log, manager) = setup_test();

        manager
            .register_state(StateRegistration {
                id: "items".to_string(),
                strategy: StateStrategy::AppendLog {
                    delta_snapshot_every: 10,
                    full_snapshot_every: 5,
                },
                initial_value: None,
            })
            .unwrap();

        let mut prev = None;
        for i in 0..4u64 {
            let item = serde_json::to_vec(&serde_json::json!(i)).unwrap();
            let offset = append_state_update(
                &log,
                "items",
                prev,
                StateOperation::Append(item.clone()),
                i + 1,
            );
            manager
                .record_update(TEST_BRANCH, "items", offset, &StateOperation::Append(item))
                .unwrap();
            prev = Some(offset);
        }

        // Warm the items cache
        let items = manager.get_state_items(TEST_BRANCH, "items").unwrap().unwrap();
        assert_eq!(items.len(), 4);

        // Redact [1,3) — cache must not serve the stale 4-item split
        let redact = StateOperation::Redact { start: 1, end: 3 };
        let offset = append_state_update(&log, "items", prev, redact.clone(), 5);
        manager.record_update(TEST_BRANCH, "items", offset, &redact).unwrap();

        let items = manager.get_state_items(TEST_BRANCH, "items").unwrap().unwrap();
        assert_eq!(items.len(), 2);
        let v0: serde_json::Value = serde_json::from_slice(&items.get(0).unwrap().unwrap()).unwrap();
        let v1: serde_json::Value = serde_json::from_slice(&items.get(1).unwrap().unwrap()).unwrap();
        assert_eq!(v0, serde_json::json!(0));
        assert_eq!(v1, serde_json::json!(3));
    }

    #[test]
    fn test_get_state_items_non_array_errors() {
        let (_dir, log, manager) = setup_test();

        manager
            .register_state(StateRegistration {
                id: "obj".to_string(),
                strategy: StateStrategy::Snapshot,
                initial_value: None,
            })
            .unwrap();

        let set = StateOperation::Set(b"{\"not\":\"an array\"}".to_vec());
        let offset = append_state_update(&log, "obj", None, set.clone(), 1);
        manager.record_update(TEST_BRANCH, "obj", offset, &set).unwrap();

        assert!(manager.get_state_items(TEST_BRANCH, "obj").is_err());
    }

    #[test]
    fn test_snapshot_needed_logic() {
        let (_dir, _log, manager) = setup_test();

        manager
            .register_state(StateRegistration {
                id: "items".to_string(),
                strategy: StateStrategy::AppendLog {
                    delta_snapshot_every: 3,
                    full_snapshot_every: 2,
                },
                initial_value: None,
            })
            .unwrap();

        // No head yet, no snapshot needed
        assert!(manager.snapshot_needed(TEST_BRANCH, "items").is_none());
    }

    /// Table-driven check of the size-aware full-snapshot spacing (issue #11):
    /// feed crafted heads, assert Full/Delta/None per arm.
    #[test]
    fn test_snapshot_needed_spacing_table() {
        fn head(
            osds: u64,
            dsf: u64,
            baseline: usize,
            non_append: bool,
        ) -> StateChainHead {
            StateChainHead {
                head_offset: 1,
                ops_since_delta_snapshot: osds,
                delta_snapshots_since_full: dsf,
                last_delta_snapshot_offset: None,
                last_full_snapshot_offset: None,
                has_non_append_since_snapshot: non_append,
                item_count: baseline,
                item_count_at_last_full: baseline,
            }
        }

        // (strategy-id, head, expected) — AppendLog D=100, F=20 → floor K=2000.
        let append_log = StateStrategy::AppendLog {
            delta_snapshot_every: 100,
            full_snapshot_every: 20,
        };
        let tree = StateStrategy::Tree {
            delta_snapshot_every: 100,
            full_snapshot_every: 20,
        };
        // Saturation guard: D·F would overflow u64 (2^33 · 2^33 = 2^66);
        // saturating_mul must yield "never" rather than a tiny wrapped
        // interval that fulls on every op.
        let huge = StateStrategy::AppendLog {
            delta_snapshot_every: 1 << 33,
            full_snapshot_every: 1 << 33,
        };

        let cases: Vec<(&str, &StateStrategy, StateChainHead, Option<SnapshotNeeded>)> = vec![
            // Legacy index (baseline 0): floor K governs — full at ops_covered = 2000.
            ("legacy_full", &append_log, head(100, 19, 0, false), Some(SnapshotNeeded::Full)),
            // One op short of the floor and short of a delta boundary: nothing.
            ("legacy_below", &append_log, head(99, 19, 0, false), None),
            // Mid-interval delta boundary: delta.
            ("delta_due", &append_log, head(100, 5, 0, false), Some(SnapshotNeeded::Delta)),
            // Small state (baseline < K): configured cadence unchanged.
            ("small_state_full", &append_log, head(100, 19, 500, false), Some(SnapshotNeeded::Full)),
            // Grown state (baseline 5000 > K): full deferred until doubled...
            ("doubling_full", &append_log, head(100, 49, 5000, false), Some(SnapshotNeeded::Full)),
            // ...and a delta (not a full) where the old fixed interval would have fired.
            ("doubling_defers_fixed_interval", &append_log, head(100, 19, 5000, false), Some(SnapshotNeeded::Delta)),
            // Non-append ops block delta snapshots (a delta would resurrect
            // pre-edit values) but do NOT force an early full — the raw tail
            // rides until the size-aware full fires.
            ("non_append_blocks_delta", &append_log, head(100, 5, 0, true), None),
            // ...and the size-aware full still fires on schedule with the flag set.
            ("non_append_full_on_schedule", &append_log, head(2000, 0, 0, true), Some(SnapshotNeeded::Full)),
            // Tree arm mirrors AppendLog.
            ("tree_doubling_full", &tree, head(100, 49, 5000, false), Some(SnapshotNeeded::Full)),
            ("tree_doubling_defers", &tree, head(100, 19, 5000, false), Some(SnapshotNeeded::Delta)),
            ("tree_below", &tree, head(50, 10, 5000, false), None),
            // Overflow-prone config: no spurious full from a wrapped interval.
            ("saturating_interval", &huge, head(1000, 0, 0, false), None),
        ];

        for (name, strategy, h, expected) in cases {
            let (_dir, _log, manager) = setup_test();
            manager
                .register_state(StateRegistration {
                    id: name.to_string(),
                    strategy: (*strategy).clone(),
                    initial_value: None,
                })
                .unwrap();
            manager
                .index
                .write()
                .heads
                .insert((TEST_BRANCH, name.to_string()), h);
            assert_eq!(
                manager.snapshot_needed(TEST_BRANCH, name),
                expected,
                "case {}",
                name
            );
        }
    }

    /// Wire-format compat: heads are persisted positionally (rmp_serde compact
    /// mode), so fields appended with #[serde(default)] must deserialize to
    /// their defaults when reading an index written before they existed.
    /// Guards the append-only constraint documented on StateChainHead.
    #[test]
    fn test_state_chain_head_trailing_fields_default() {
        /// The pre-#11 layout (through `item_count`), same field order.
        #[derive(Serialize)]
        struct HeadV2 {
            head_offset: u64,
            ops_since_delta_snapshot: u64,
            delta_snapshots_since_full: u64,
            last_delta_snapshot_offset: Option<u64>,
            last_full_snapshot_offset: Option<u64>,
            has_non_append_since_snapshot: bool,
            item_count: usize,
        }
        /// The layout before `item_count` existed.
        #[derive(Serialize)]
        struct HeadV1 {
            head_offset: u64,
            ops_since_delta_snapshot: u64,
            delta_snapshots_since_full: u64,
            last_delta_snapshot_offset: Option<u64>,
            last_full_snapshot_offset: Option<u64>,
        }

        let v2 = HeadV2 {
            head_offset: 42,
            ops_since_delta_snapshot: 7,
            delta_snapshots_since_full: 3,
            last_delta_snapshot_offset: Some(40),
            last_full_snapshot_offset: Some(10),
            has_non_append_since_snapshot: true,
            item_count: 123,
        };
        let bytes = rmp_serde::to_vec(&v2).unwrap();
        let head: StateChainHead = rmp_serde::from_slice(&bytes).unwrap();
        assert_eq!(head.head_offset, 42);
        assert_eq!(head.item_count, 123);
        assert_eq!(head.item_count_at_last_full, 0, "new field must default");

        let v1 = HeadV1 {
            head_offset: 42,
            ops_since_delta_snapshot: 7,
            delta_snapshots_since_full: 3,
            last_delta_snapshot_offset: None,
            last_full_snapshot_offset: None,
        };
        let bytes = rmp_serde::to_vec(&v1).unwrap();
        let head: StateChainHead = rmp_serde::from_slice(&bytes).unwrap();
        assert!(!head.has_non_append_since_snapshot);
        assert_eq!(head.item_count, 0);
        assert_eq!(head.item_count_at_last_full, 0);
    }
    /// `state.bin` compatibility: `BranchHeads` must read the flat
    /// `(branch_id, state_id) -> head` map every existing store holds, and
    /// write a map the previous in-memory layout reads back unchanged.
    #[test]
    fn test_state_index_wire_format_is_flat_map() {
        /// `StateIndex` exactly as it was declared through 0.4.0.
        #[derive(Serialize, Deserialize)]
        struct LegacyStateIndex {
            heads: HashMap<(BranchId, String), StateChainHead>,
            strategies: HashMap<String, StateStrategy>,
        }

        fn head(n: u64) -> StateChainHead {
            StateChainHead {
                head_offset: n,
                ops_since_delta_snapshot: n + 1,
                delta_snapshots_since_full: n + 2,
                last_delta_snapshot_offset: Some(n + 3),
                last_full_snapshot_offset: if n % 2 == 0 { Some(n + 4) } else { None },
                has_non_append_since_snapshot: n % 2 == 1,
                item_count: (n + 5) as usize,
                item_count_at_last_full: (n + 6) as usize,
            }
        }

        let mut legacy = LegacyStateIndex {
            heads: HashMap::new(),
            strategies: HashMap::new(),
        };
        let mut n = 0;
        for branch in [1u64, 2, 7, 300] {
            for state in ["messages", "agent/a/tree", "", "ünïcode"] {
                legacy.heads.insert((BranchId(branch), state.to_string()), head(n));
                n += 1;
            }
        }
        legacy.strategies.insert("messages".to_string(), StateStrategy::Snapshot);
        legacy.strategies.insert(
            "agent/a/tree".to_string(),
            StateStrategy::Tree { delta_snapshot_every: 5, full_snapshot_every: 3 },
        );

        // Old bytes -> new layout.
        let legacy_bytes = rmp_serde::to_vec(&legacy).unwrap();
        let index: StateIndex = rmp_serde::from_slice(&legacy_bytes).unwrap();
        assert_eq!(index.heads.len(), legacy.heads.len());
        for ((branch, state), expected) in &legacy.heads {
            let got = index.heads.get(*branch, state).expect("head survived");
            assert_eq!(format!("{got:?}"), format!("{expected:?}"));
        }
        assert_eq!(index.strategies.len(), 2);

        // New bytes -> old layout.
        let new_bytes = rmp_serde::to_vec(&index).unwrap();
        assert_eq!(
            new_bytes.len(),
            legacy_bytes.len(),
            "same encoding, entry order aside"
        );
        let back: LegacyStateIndex = rmp_serde::from_slice(&new_bytes).unwrap();
        assert_eq!(back.heads.len(), legacy.heads.len());
        for (key, expected) in &legacy.heads {
            assert_eq!(format!("{:?}", back.heads[key]), format!("{expected:?}"));
        }
        assert_eq!(back.strategies.len(), 2);

        // An empty index round-trips too (a store with no state writes yet).
        let empty = rmp_serde::to_vec(&StateIndex::default()).unwrap();
        let legacy_empty = rmp_serde::to_vec(&LegacyStateIndex {
            heads: HashMap::new(),
            strategies: HashMap::new(),
        })
        .unwrap();
        assert_eq!(empty, legacy_empty);
        assert!(rmp_serde::from_slice::<StateIndex>(&legacy_empty).unwrap().heads.is_empty());
    }

    #[test]
    fn test_copy_heads_selection() {
        let (_dir, _log, manager) = setup_test();
        let parent = BranchId(1);
        let other = BranchId(9);
        let head = |n: u64| StateChainHead {
            head_offset: n,
            ops_since_delta_snapshot: 3,
            delta_snapshots_since_full: 2,
            last_delta_snapshot_offset: Some(n),
            last_full_snapshot_offset: Some(1),
            has_non_append_since_snapshot: true,
            item_count: 10,
            item_count_at_last_full: 4,
        };
        for (i, id) in ["a/1", "a/2", "a0", "ab", "b/1", "shared"].iter().enumerate() {
            manager.insert_head_for_branch(parent, id, head(100 + i as u64));
            manager.insert_head_for_branch(other, id, head(900 + i as u64));
        }

        let ids = |branch| -> Vec<String> {
            manager.selected_heads(branch, None).into_iter().map(|(id, _)| id).collect()
        };

        // Everything.
        assert_eq!(manager.copy_heads_for_branch(parent, BranchId(2), None), 6);
        assert_eq!(ids(BranchId(2)), ids(parent));

        // Exact ids and prefixes, overlapping, plus names that match nothing.
        let selection = StateSelection {
            state_ids: vec!["shared".into(), "a/1".into(), "missing".into()],
            state_prefixes: vec!["a/".into(), "a/1".into(), "zzz".into()],
        };
        assert_eq!(manager.copy_heads_for_branch(parent, BranchId(3), Some(&selection)), 3);
        assert_eq!(ids(BranchId(3)), vec!["a/1", "a/2", "shared"]);
        // Verbatim, accounting included, and taken from the parent — not
        // from another branch holding the same state ids.
        for (id, got) in manager.selected_heads(BranchId(3), None) {
            let expected = manager.get_head(parent, &id).unwrap();
            assert_eq!(format!("{got:?}"), format!("{expected:?}"));
        }
        assert_eq!(
            manager
                .selected_heads(parent, Some(&selection))
                .into_iter()
                .map(|(id, _)| id)
                .collect::<Vec<_>>(),
            vec!["a/1", "a/2", "shared"]
        );

        // Empty selection inherits nothing; so does an unknown parent.
        assert_eq!(
            manager.copy_heads_for_branch(parent, BranchId(4), Some(&StateSelection::default())),
            0
        );
        assert!(ids(BranchId(4)).is_empty());
        assert_eq!(manager.copy_heads_for_branch(BranchId(77), BranchId(5), None), 0);

        // The empty prefix selects every state.
        let all = StateSelection { state_ids: vec![], state_prefixes: vec![String::new()] };
        assert_eq!(manager.copy_heads_for_branch(parent, BranchId(6), Some(&all)), 6);
    }
}
