//! Materialized-state caches shared across branches.
//!
//! A state's materialized value is a pure function of its chain head: the
//! record at `head_offset` and everything behind it never change. Two
//! branches whose head for a state sits at the same log offset therefore
//! hold the same value — which is exactly the situation right after a fork,
//! and for as long as neither side writes to that state.
//!
//! [`SharedCache`] keeps the per-`(branch, state)` LRU the state manager
//! always had (one entry per key, replaced when the key's head moves, so a
//! superseded value is released as soon as nobody else holds it) and adds an
//! index of the live values by `head_offset`. A branch that misses on its own
//! key but finds a live value at its head offset takes a reference to it
//! instead of walking the log again: no re-materialization and no copy.
//!
//! [`StateItems`] is the per-item form of an array-shaped state. For an item
//! read from the log it keeps where the log holds it, not its bytes, so a
//! list costs memory by its length and not by its size. It is a persistent
//! vector (fixed-size chunks), so a branch that appends to, edits or redacts
//! an inherited array derives its new value from the cached one by copying a
//! few entries, and the two versions keep sharing every untouched chunk.

use super::field_index::{ChunkValues, FieldIndexKind, FieldValues};
use crate::error::{Result, StoreError};
use crate::records::RecordLog;
use lru::LruCache;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::{Arc, OnceLock, Weak};

struct Entry<T> {
    value: Arc<T>,
    head_offset: u64, // To detect staleness
}

/// An LRU of materialized values keyed by `(branch, state)`, with sharing of
/// equal values (same `head_offset`) across keys.
pub(super) struct SharedCache<T> {
    entries: LruCache<String, Entry<T>>,
    /// Live values by the chain head offset they materialize. Weak: an entry
    /// here never keeps a value alive, it only lets another key find a value
    /// some LRU entry (or reader) still holds.
    by_offset: HashMap<u64, Weak<T>>,
    size_of: fn(&T) -> usize,
    /// The sizes of the entries' values together, at most `max_size`. A value
    /// that several keys hold counts for each.
    size: usize,
    max_size: usize,
}

impl<T> SharedCache<T> {
    pub(super) fn new(capacity: NonZeroUsize) -> Self {
        Self::bounded(capacity, usize::MAX, |_| 0)
    }

    pub(super) fn bounded(capacity: NonZeroUsize, max_size: usize, size_of: fn(&T) -> usize) -> Self {
        Self {
            entries: LruCache::new(capacity),
            by_offset: HashMap::new(),
            size_of,
            size: 0,
            max_size,
        }
    }

    fn insert(&mut self, key: String, value: Arc<T>, head_offset: u64) {
        self.size += (self.size_of)(&value);
        let replaced = self.entries.push(key, Entry { value, head_offset });
        self.size -= replaced.map_or(0, |(_, entry)| (self.size_of)(&entry.value));
        while self.size > self.max_size {
            let Some((_, oldest)) = self.entries.pop_lru() else { break };
            self.size -= (self.size_of)(&oldest.value);
        }
    }

    fn remove(&mut self, key: &str) -> Option<Entry<T>> {
        let entry = self.entries.pop(key)?;
        self.size -= (self.size_of)(&entry.value);
        Some(entry)
    }

    /// The value for `key` at `head_offset`: `key`'s own entry if it is at
    /// that offset, otherwise a value another key holds at the same offset
    /// (which `key` then references too). `None` means nothing live
    /// materializes that offset.
    pub(super) fn get(&mut self, key: &str, head_offset: u64) -> Option<Arc<T>> {
        if let Some(entry) = self.entries.get(key) {
            if entry.head_offset == head_offset {
                return Some(Arc::clone(&entry.value));
            }
            // Stale entry; replaced below if another key has the value.
        }
        let value = self.live_at(head_offset)?;
        self.insert(key.to_string(), Arc::clone(&value), head_offset);
        Some(value)
    }

    /// A live value at `head_offset`, if any key holds one.
    pub(super) fn live_at(&mut self, head_offset: u64) -> Option<Arc<T>> {
        match self.by_offset.get(&head_offset).map(Weak::upgrade) {
            Some(Some(value)) => Some(value),
            Some(None) => {
                self.by_offset.remove(&head_offset);
                None
            }
            None => None,
        }
    }

    /// Whether `key` has an entry at `head_offset`, or could take one from
    /// another key, without touching LRU order or creating an entry.
    pub(super) fn peek(&self, key: &str, head_offset: u64) -> Option<Arc<T>> {
        if let Some(entry) = self.entries.peek(key) {
            if entry.head_offset == head_offset {
                return Some(Arc::clone(&entry.value));
            }
        }
        self.by_offset.get(&head_offset).and_then(Weak::upgrade)
    }

    /// Store `value` as `key`'s entry at `head_offset`, unless it is larger
    /// than the whole cache may be.
    pub(super) fn put(&mut self, key: String, head_offset: u64, value: Arc<T>) {
        if (self.size_of)(&value) > self.max_size {
            self.remove(&key);
            return;
        }
        self.by_offset.insert(head_offset, Arc::downgrade(&value));
        self.insert(key, value, head_offset);
        self.prune();
    }

    /// Make `key` reference the live value at `head_offset`, if there is one.
    /// Used when a branch is given a head another branch already has cached.
    pub(super) fn adopt(&mut self, key: String, head_offset: u64) -> bool {
        match self.live_at(head_offset) {
            Some(value) => {
                self.insert(key, value, head_offset);
                true
            }
            None => false,
        }
    }

    /// Remove `key`'s entry.
    pub(super) fn pop(&mut self, key: &str) {
        self.remove(key);
    }

    /// Remove and return the value `key` should derive its next value from
    /// when its head moves on from `head_offset`: its own entry if that is
    /// where it was, otherwise a value another key holds there. `key`'s own
    /// entry is removed either way (it is about to be superseded), which
    /// also leaves the returned `Arc` the only strong reference whenever no
    /// other key or reader holds the value — `Arc::make_mut` then updates it
    /// without cloning.
    pub(super) fn take(&mut self, key: &str, head_offset: u64) -> Option<Arc<T>> {
        match self.remove(key) {
            Some(entry) if entry.head_offset == head_offset => Some(entry.value),
            _ => self.live_at(head_offset),
        }
    }

    /// `key`'s head moved from `from_offset` to `to_offset` without the
    /// value changing: keep the cached value, now filed at the new offset.
    /// If neither `key` nor anyone else has the value, `key` ends up with no
    /// entry.
    pub(super) fn rekey(&mut self, key: &str, from_offset: u64, to_offset: u64) {
        if let Some(value) = self.take(key, from_offset) {
            self.put(key.to_string(), to_offset, value);
        }
    }

    /// Remove every entry whose key starts with `prefix`.
    pub(super) fn pop_prefix(&mut self, prefix: &str) {
        let keys: Vec<String> = self
            .entries
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, _)| key.clone())
            .collect();
        for key in keys {
            self.remove(&key);
        }
    }

    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(super) fn clear(&mut self) {
        self.entries.clear();
        self.by_offset.clear();
        self.size = 0;
    }

    /// Forget offsets whose value is gone. Amortized: runs when the offset
    /// index has grown to twice the number of entries that could be alive.
    fn prune(&mut self) {
        if self.by_offset.len() > 2 * self.entries.len() + 16 {
            self.by_offset.retain(|_, value| value.strong_count() > 0);
        }
    }
}

/// Materialized bytes of a state.
pub(super) struct StateBytes {
    pub(super) data: Vec<u8>,
    /// Whether `data` is known to be this store's own serialization of the
    /// decoded value (what `serde_json` emits for the parsed items), as
    /// opposed to bytes a caller supplied in a `Set`/`Snapshot` that are
    /// returned verbatim. The next value of an array may only be derived
    /// from canonical items: re-materializing after a write re-serializes
    /// every item, so deriving from items in any other spelling would differ
    /// from it byte for byte (same JSON, different bytes).
    pub(super) canonical: bool,
}

/// Number of items per chunk of a [`StateItems`]. Deriving a new version
/// copies at most one chunk of entries per touched position plus one pointer
/// per chunk, so this bounds the per-write cost (about 24 KiB) while keeping
/// the chunk list short (one pointer per 1024 items).
pub(super) const CHUNK: usize = 1024;

/// The most bytes one read of the log takes for several items. Writers wait
/// for a read.
const MAX_READ: u64 = 4 << 20;

/// The most bytes between two items that one read takes both across. Items
/// appended one at a time have the rest of their records between them.
const MAX_GAP: u64 = 16 << 10;

/// One item of a [`StateItems`].
#[derive(Clone, Debug)]
pub(super) enum Item {
    /// The log file holds its `len` bytes at `offset`, and they had this
    /// CRC-32 when the record was read. Nothing rewrites a record.
    Logged { offset: u64, len: u32, crc: u32 },
    Held(Arc<[u8]>),
}

/// The JSON value `item` in serde_json's own spelling, or `None` if it isn't
/// one.
pub(super) fn reserialized(item: &[u8]) -> Option<Vec<u8>> {
    let value: serde_json::Value = serde_json::from_slice(item).ok()?;
    serde_json::to_vec(&value).ok()
}

#[derive(Debug, Default)]
struct Chunk {
    items: Vec<Item>,
    /// The values searches read from these items, by field. They go when the
    /// items change, and a copy of the chunk, made to be changed, has none.
    fields: Mutex<Vec<(String, FieldIndexKind, Arc<FieldValues>)>>,
}

impl Clone for Chunk {
    fn clone(&self) -> Self {
        Chunk { items: self.items.clone(), fields: Mutex::default() }
    }
}

impl Chunk {
    fn items_mut(self: &mut Arc<Self>) -> &mut Vec<Item> {
        let chunk = Arc::make_mut(self);
        chunk.fields.get_mut().clear();
        &mut chunk.items
    }

    /// A field's values in these items, whose bytes `read` gives.
    fn field_values(
        &self,
        pointer: &str,
        kind: FieldIndexKind,
        read: impl FnOnce(&mut Vec<u8>) -> Result<Vec<Range<usize>>>,
    ) -> Result<Arc<FieldValues>> {
        let mut fields = self.fields.lock();
        if let Some((_, _, values)) = fields.iter().find(|(p, k, _)| p == pointer && *k == kind) {
            return Ok(Arc::clone(values));
        }
        let mut text = Vec::new();
        let items = read(&mut text)?;
        let items = items.into_iter().map(|at| &text[at]);
        let values = Arc::new(FieldValues::read(items, pointer, kind));
        fields.push((pointer.to_string(), kind, Arc::clone(&values)));
        Ok(values)
    }
}

/// The items of an array-shaped (AppendLog) state, each given as its raw JSON
/// bytes.
///
/// Returned by [`StateManager::get_state_items`](super::StateManager::get_state_items)
/// behind an `Arc`. An item is read from the log when it is asked for, unless
/// it was written since the list was read or the log spells it otherwise.
///
/// Internally a persistent vector: items are grouped in chunks that are
/// reference-counted, so the version of an array after an append/edit/redact
/// shares all untouched chunks with the version it was derived from, and
/// cloning is O(chunks).
#[derive(Clone, Default)]
pub struct StateItems {
    /// Every chunk but the last holds exactly `CHUNK` items; the last holds
    /// `1..=CHUNK`. No empty chunks.
    chunks: Vec<Arc<Chunk>>,
    len: usize,
    /// The log that `Item::Logged` items are in.
    log: Option<Arc<RecordLog>>,
    /// See [`StateBytes::canonical`].
    pub(super) canonical: bool,
    /// The canonical form of a value that is not known to be canonical,
    /// computed on first need (see `into_canonical`) and then shared by
    /// everyone holding this value. Always empty on a canonical value.
    canonical_form: OnceLock<Option<Arc<StateItems>>>,
}

impl std::fmt::Debug for StateItems {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StateItems").field("len", &self.len).finish_non_exhaustive()
    }
}

impl StateItems {
    pub(super) fn from_items<'a>(items: impl Iterator<Item = &'a [u8]>, canonical: bool) -> Self {
        let mut out = StateItems { canonical, ..Self::default() };
        for item in items {
            out.push(Item::Held(Arc::from(item)));
        }
        out
    }

    /// No items yet, for ones that `log` holds.
    pub(super) fn in_log(log: &Arc<RecordLog>) -> Self {
        StateItems { log: Some(Arc::clone(log)), ..Self::default() }
    }

    /// Number of items.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether there are no items.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Raw JSON bytes of the item at `index`.
    pub fn get(&self, index: usize) -> Result<Option<Vec<u8>>> {
        if index >= self.len {
            return Ok(None);
        }
        let mut item = Vec::new();
        self.read_into(index, index + 1, &mut item)?;
        Ok(Some(item))
    }

    /// Each item's raw JSON bytes, in order.
    pub fn iter(&self) -> impl Iterator<Item = Result<Vec<u8>>> + '_ {
        (0..self.len).filter_map(|index| self.get(index).transpose())
    }

    /// Items `start..end`, clamped to the length, as a JSON array.
    pub fn to_json(&self, start: usize, end: usize) -> Result<Vec<u8>> {
        let mut json = vec![b'['];
        self.read_into(start, end, &mut json)?;
        json.push(b']');
        Ok(json)
    }

    fn entries(&self, start: usize, end: usize) -> impl Iterator<Item = &Item> + '_ {
        let end = end.min(self.len);
        (start.min(end)..end).map(move |i| &self.chunks[i / CHUNK].items[i % CHUNK])
    }

    /// Append items `start..end`, clamped to the length, to `text` with commas
    /// between them. Returns where each one is in it.
    fn read_into(&self, start: usize, end: usize, text: &mut Vec<u8>) -> Result<Vec<Range<usize>>> {
        let len_of = |item: &Item| match item {
            Item::Held(bytes) => bytes.len(),
            Item::Logged { len, .. } => *len as usize,
        };
        text.reserve(self.entries(start, end).map(|item| len_of(item) + 1).sum());
        let mut spans = Vec::with_capacity(end.min(self.len).saturating_sub(start));
        // The part of the log read last, and where it starts there.
        let (mut read, mut read_at) = (Vec::new(), 0);
        for (i, item) in self.entries(start, end).enumerate() {
            if i > 0 {
                text.push(b',');
            }
            let from = text.len();
            match item {
                Item::Held(bytes) => text.extend_from_slice(bytes),
                Item::Logged { offset, len, crc } => {
                    let end_of_item = offset + u64::from(*len);
                    if *offset < read_at || end_of_item > read_at + read.len() as u64 {
                        let mut read_end = end_of_item;
                        for next in self.entries(start + i + 1, end) {
                            let Item::Logged { offset: next, len, .. } = next else { continue };
                            let next_end = next + u64::from(*len);
                            let near = *next >= read_end && next - read_end <= MAX_GAP;
                            if !near || next_end - offset > MAX_READ {
                                break;
                            }
                            read_end = next_end;
                        }
                        read_at = *offset;
                        read.resize((read_end - offset) as usize, 0);
                        let log = self.log.as_ref().ok_or(StoreError::NotInitialized)?;
                        log.read_range(*offset, &mut read)?;
                    }
                    let bytes = &read[(offset - read_at) as usize..][..*len as usize];
                    let got = crc32fast::hash(bytes);
                    if got != *crc {
                        return Err(StoreError::ChecksumMismatch { expected: *crc, got });
                    }
                    text.extend_from_slice(bytes);
                }
            }
            spans.push(from..text.len());
        }
        Ok(spans)
    }

    /// A field's values in these items (see `field_index`), read from the
    /// chunks that no search has read them from.
    pub(super) fn field_values(&self, pointer: &str, kind: FieldIndexKind) -> Result<ChunkValues> {
        let chunks = self.chunks.iter().enumerate();
        chunks
            .map(|(i, chunk)| {
                chunk.field_values(pointer, kind, |text| self.read_into(i * CHUNK, (i + 1) * CHUNK, text))
            })
            .collect()
    }

    /// How many bytes of items are in memory.
    #[cfg(test)]
    pub(super) fn held_bytes(&self) -> usize {
        let held = |item: &Item| match item {
            Item::Held(bytes) => bytes.len(),
            Item::Logged { .. } => 0,
        };
        self.entries(0, self.len).map(held).sum()
    }

    pub(super) fn is_canonical(&self) -> bool {
        self.canonical
    }

    /// This value with every item in canonical form — the form a
    /// re-materialization after the next write would give each item — as the
    /// base to derive that next value from. `None` if an item is not valid
    /// JSON (materialization would fail too) or can't be read.
    ///
    /// A value already known canonical is returned as is. Otherwise each
    /// item is decoded and re-serialized once, and the result is remembered
    /// on this value, so every branch deriving from the same inherited value
    /// shares one canonical base instead of building its own. Items (and
    /// whole chunks) whose bytes were canonical all along are reused, not
    /// copied: for a value that merely could not be PROVEN canonical — a
    /// snapshot this store wrote of its own serialization, read back
    /// verbatim — the canonical form costs a pass over the items and no
    /// additional memory.
    pub(super) fn into_canonical(self: Arc<Self>) -> Option<Arc<StateItems>> {
        if self.canonical {
            return Some(self);
        }
        self.canonical_form
            .get_or_init(|| self.canonicalize().map(Arc::new))
            .clone()
    }

    fn canonicalize(&self) -> Option<StateItems> {
        let mut chunks = Vec::with_capacity(self.chunks.len());
        for (i, chunk) in self.chunks.iter().enumerate() {
            let mut text = Vec::new();
            let spans = self.read_into(i * CHUNK, (i + 1) * CHUNK, &mut text).ok()?;
            let mut unchanged = true;
            let mut items = Vec::with_capacity(chunk.items.len());
            for (item, span) in chunk.items.iter().zip(spans) {
                let bytes = reserialized(&text[span.clone()])?;
                if bytes == text[span] {
                    items.push(item.clone());
                } else {
                    unchanged = false;
                    items.push(Item::Held(Arc::from(bytes)));
                }
            }
            chunks.push(if unchanged {
                Arc::clone(chunk)
            } else {
                Arc::new(Chunk { items, fields: Mutex::default() })
            });
        }
        Some(StateItems {
            chunks,
            len: self.len,
            log: self.log.clone(),
            canonical: true,
            canonical_form: OnceLock::new(),
        })
    }

    pub(super) fn push(&mut self, item: Item) {
        match self.chunks.last_mut() {
            Some(last) if last.items.len() < CHUNK => last.items_mut().push(item),
            _ => {
                let mut items = Vec::with_capacity(16);
                items.push(item);
                self.chunks.push(Arc::new(Chunk { items, fields: Mutex::default() }));
            }
        }
        self.len += 1;
    }

    /// Replace the item at `index`. Returns `false` if out of range.
    pub(super) fn set(&mut self, index: usize, item: Item) -> bool {
        if index >= self.len {
            return false;
        }
        self.chunks[index / CHUNK].items_mut()[index % CHUNK] = item;
        true
    }

    /// Remove `start..end`, clamped to the length exactly as a `Redact`
    /// operation is when a state is materialized.
    pub(super) fn remove_range(&mut self, start: usize, end: usize) {
        let start = start.min(self.len);
        let end = end.min(self.len);
        if start >= end {
            return;
        }
        // Chunks wholly before `start` are kept (and stay shared); the rest
        // is re-chunked from the surviving items.
        let keep_chunks = start / CHUNK;
        let kept = keep_chunks * CHUNK;
        let tail: Vec<Item> = self
            .entries(kept, self.len)
            .enumerate()
            .filter(|(i, _)| {
                let index = kept + i;
                index < start || index >= end
            })
            .map(|(_, item)| item.clone())
            .collect();
        self.chunks.truncate(keep_chunks);
        self.len = kept;
        for item in tail {
            self.push(item);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cap(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).unwrap()
    }

    fn item(n: usize) -> Item {
        Item::Held(Arc::from(format!("{n}").as_bytes()))
    }

    fn at(items: &StateItems, index: usize) -> Vec<u8> {
        items.get(index).unwrap().unwrap()
    }

    /// Whether two entries are the same bytes in memory.
    fn same(a: &Item, b: &Item) -> bool {
        matches!((a, b), (Item::Held(a), Item::Held(b)) if Arc::ptr_eq(a, b))
    }

    fn contents(items: &StateItems) -> Vec<String> {
        items.iter().map(|b| String::from_utf8(b.unwrap()).unwrap()).collect()
    }

    #[test]
    fn shared_cache_shares_values_at_the_same_offset() {
        let mut cache: SharedCache<Vec<u8>> = SharedCache::new(cap(8));
        let value = Arc::new(vec![1u8, 2, 3]);
        cache.put("1:s".to_string(), 100, Arc::clone(&value));

        // Own key, right offset.
        assert!(Arc::ptr_eq(&cache.get("1:s", 100).unwrap(), &value));
        // Own key, moved head: stale.
        assert!(cache.get("1:s", 101).is_none());
        // Another key at the same offset shares the very same allocation.
        let other = cache.get("2:s", 100).unwrap();
        assert!(Arc::ptr_eq(&other, &value));
        assert_eq!(cache.len(), 2);
        // Another key at a different offset does not.
        assert!(cache.get("3:s", 999).is_none());
        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn shared_cache_releases_a_value_when_its_last_holder_goes() {
        let mut cache: SharedCache<Vec<u8>> = SharedCache::new(cap(8));
        cache.put("1:s".to_string(), 100, Arc::new(vec![1]));
        assert!(cache.get("2:s", 100).is_some());

        // One holder moves on: the value is still held by the other.
        cache.pop("1:s");
        assert!(cache.peek("9:s", 100).is_some());
        // Last holder goes: nothing keeps the value alive, nobody finds it.
        cache.pop("2:s");
        assert!(cache.peek("9:s", 100).is_none());
        assert!(cache.get("9:s", 100).is_none());
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn shared_cache_eviction_keeps_shared_values_reachable() {
        let mut cache: SharedCache<Vec<u8>> = SharedCache::new(cap(2));
        cache.put("1:s".to_string(), 100, Arc::new(vec![1]));
        assert!(cache.get("2:s", 100).is_some());
        // Evicts "1:s" (least recently used); "2:s" still holds the value.
        cache.put("3:t".to_string(), 200, Arc::new(vec![2]));
        assert_eq!(cache.len(), 2);
        assert!(cache.get("1:s", 100).is_some(), "re-shared from the surviving holder");
    }

    #[test]
    fn shared_cache_take_and_rekey() {
        let mut cache: SharedCache<Vec<u8>> = SharedCache::new(cap(8));
        cache.put("1:s".to_string(), 100, Arc::new(vec![1]));

        // Sole holder: taking yields the only strong reference, so
        // `Arc::make_mut` updates the value without cloning it.
        let taken = cache.take("1:s", 100).unwrap();
        assert_eq!(Arc::strong_count(&taken), 1);
        assert_eq!(cache.len(), 0);

        // With a second holder the taken Arc is shared, and the other
        // holder's entry is untouched.
        cache.put("1:s".to_string(), 100, taken);
        assert!(cache.get("2:s", 100).is_some());
        let taken = cache.take("1:s", 100).unwrap();
        assert_eq!(Arc::strong_count(&taken), 2);
        assert!(cache.get("2:s", 100).is_some());
        drop(taken);

        // A key with no entry of its own derives from another key's value.
        assert!(cache.take("3:s", 100).is_some());
        // A stale own entry is dropped, and yields nothing by itself.
        cache.put("4:s".to_string(), 50, Arc::new(vec![9]));
        assert!(cache.take("4:s", 77).is_none());
        assert!(cache.peek("4:s", 50).is_none());

        // rekey: same value, new offset, old offset no longer served to this key.
        cache.rekey("2:s", 100, 150);
        assert!(cache.get("2:s", 150).is_some());
        assert!(cache.get("5:s", 150).is_some());
        cache.rekey("6:s", 12345, 12346);
        assert!(cache.peek("6:s", 12346).is_none());

        cache.pop_prefix("2:");
        cache.pop_prefix("5:");
        assert!(cache.peek("7:s", 150).is_none());
    }

    #[test]
    fn shared_cache_offset_index_does_not_grow_without_bound() {
        let mut cache: SharedCache<Vec<u8>> = SharedCache::new(cap(4));
        for offset in 0..10_000u64 {
            cache.put("1:s".to_string(), offset, Arc::new(vec![0]));
        }
        assert!(cache.by_offset.len() <= 2 * 4 + 17);
    }

    #[test]
    fn a_bounded_cache_keeps_the_latest_values_that_fit() {
        let mut cache: SharedCache<Vec<u8>> = SharedCache::bounded(cap(100), 10, Vec::len);
        for (key, offset, len) in [("a", 1, 4), ("b", 2, 4), ("c", 3, 4)] {
            cache.put(key.to_string(), offset, Arc::new(vec![0; len]));
        }
        assert!(cache.get("a", 1).is_none());
        assert!(cache.get("b", 2).is_some() && cache.get("c", 3).is_some());
        // Too large to keep: it pushes nothing out, and its key's old value goes.
        cache.put("b".to_string(), 4, Arc::new(vec![0; 11]));
        assert!(cache.get("b", 4).is_none() && cache.get("b", 2).is_none());
        assert!(cache.get("c", 3).is_some());
        assert_eq!(cache.size, 4);
        // Every way out of the cache gives the room back.
        assert!(cache.get("d", 3).is_some());
        assert_eq!(cache.size, 8);
        cache.rekey("d", 3, 5);
        cache.pop("c");
        cache.put("d".to_string(), 6, Arc::new(vec![0; 10]));
        assert_eq!((cache.size, cache.len()), (10, 1));
        cache.pop_prefix("d");
        assert_eq!((cache.size, cache.len()), (0, 0));
    }

    /// Every operation on `StateItems` must agree with the same operation on
    /// a plain `Vec`, across chunk boundaries, and must leave earlier
    /// versions untouched.
    #[test]
    fn state_items_match_a_plain_vec_and_keep_old_versions_intact() {
        let mut model: Vec<String> = Vec::new();
        let mut items = StateItems::from_items(std::iter::empty(), true);
        let mut versions: Vec<(StateItems, Vec<String>)> = Vec::new();

        // A deterministic pseudo-random script (xorshift) of pushes, sets
        // and removals, long enough to span several chunks.
        let mut seed = 0x9E3779B97F4A7C15u64;
        let mut next = move |bound: usize| -> usize {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % bound.max(1) as u64) as usize
        };

        for step in 0..9000 {
            match next(100) {
                0..=84 => {
                    items.push(item(step));
                    model.push(format!("{step}"));
                }
                85..=94 if !model.is_empty() => {
                    let i = next(model.len());
                    assert!(items.set(i, item(step + 1_000_000)));
                    model[i] = format!("{}", step + 1_000_000);
                }
                95..=99 => {
                    let start = next(model.len() + 3);
                    let end = start + next(6);
                    items.remove_range(start, end);
                    let s = start.min(model.len());
                    let e = end.min(model.len());
                    if s < e {
                        model.drain(s..e);
                    }
                }
                _ => {}
            }
            assert_eq!(items.len(), model.len());
            if step % 500 == 0 {
                versions.push((items.clone(), model.clone()));
            }
        }
        assert!(model.len() > 3 * CHUNK, "script must span several chunks");
        assert_eq!(contents(&items), model);
        for (i, expected) in model.iter().enumerate().step_by(97) {
            assert_eq!(at(&items, i), expected.as_bytes());
        }
        assert_eq!(items.get(model.len()).unwrap(), None);
        assert!(!items.set(model.len(), item(0)));
        let json = |start, end| String::from_utf8(items.to_json(start, end).unwrap()).unwrap();
        assert_eq!(json(CHUNK - 2, CHUNK + 3), format!("[{}]", model[CHUNK - 2..CHUNK + 3].join(",")));
        assert_eq!(json(model.len() - 1, usize::MAX), format!("[{}]", model.last().unwrap()));
        assert_eq!(json(usize::MAX, 3), "[]");

        // Snapshots taken along the way were not disturbed by later writes.
        for (version, expected) in &versions {
            assert_eq!(&contents(version), expected);
        }
    }

    #[test]
    fn state_items_versions_share_chunks() {
        let mut base = StateItems::from_items(std::iter::empty(), true);
        for i in 0..(CHUNK * 4 + 10) {
            base.push(item(i));
        }
        let mut child = base.clone();
        child.push(item(999_999));
        child.set(CHUNK + 5, item(888_888));

        // Chunks 0, 2 and 3 are the same allocations; 1 (edited) and 4
        // (appended to) were copied — as pointers, the items are shared.
        for i in [0, 2, 3] {
            assert!(Arc::ptr_eq(&base.chunks[i], &child.chunks[i]));
        }
        for i in [1, 4] {
            assert!(!Arc::ptr_eq(&base.chunks[i], &child.chunks[i]));
        }
        assert!(same(&base.chunks[1].items[0], &child.chunks[1].items[0]));
        assert_eq!(base.len() + 1, child.len());
        assert_eq!(at(&base, CHUNK + 5), format!("{}", CHUNK + 5).as_bytes());
        assert_eq!(at(&child, CHUNK + 5), b"888888");

        // A redact keeps the chunks before it shared.
        let mut redacted = base.clone();
        redacted.remove_range(CHUNK * 2 + 1, CHUNK * 2 + 4);
        assert!(Arc::ptr_eq(&base.chunks[0], &redacted.chunks[0]));
        assert!(Arc::ptr_eq(&base.chunks[1], &redacted.chunks[1]));
        assert_eq!(redacted.len(), base.len() - 3);
    }

    #[test]
    fn a_write_drops_the_field_values_of_the_chunks_it_changed() {
        let values = |items: &StateItems| items.field_values("", FieldIndexKind::Number).unwrap();
        let mut items = StateItems::from_items(std::iter::empty(), true);
        for i in 0..(CHUNK * 3 + 10) {
            items.push(item(i));
        }
        let before = values(&items);
        // The first write changes a chunk nothing else holds, the second one
        // that the version before it still shares.
        items.push(item(7));
        let parent = items.clone();
        items.set(CHUNK + 5, item(7));
        let after = values(&items);
        for (i, kept) in [true, false, true, false].into_iter().enumerate() {
            assert_eq!(Arc::ptr_eq(&before[i], &after[i]), kept, "chunk {i}");
        }
        let sevens = |items: &StateItems| {
            super::super::field_index::in_range(&values(items), Some(7.0), Some(7.0), false)
        };
        let last = CHUNK as u32 * 3 + 10;
        assert_eq!(sevens(&items), [7, CHUNK as u32 + 5, last]);
        assert_eq!(sevens(&parent), [7, last]);
        items.remove_range(0, 8);
        assert_eq!(sevens(&items), [CHUNK as u32 - 3, last - 8]);
        // A field read as one kind isn't served as the other.
        assert!(matches!(*items.field_values("", FieldIndexKind::String).unwrap()[0], FieldValues::Strings(ref s) if s.is_empty()));
    }

    #[test]
    fn canonical_form_is_computed_once_shared_and_reuses_canonical_items() {
        // Items 0 and 2 are already in serde_json's own form; 1 and 3 are not.
        let raw: [&[u8]; 4] = [b"{\"a\":1,\"b\":2}", b"{\"b\": 2, \"a\": 1}", b"\"x\"", b"1e2"];
        let mut many: Vec<&[u8]> = Vec::new();
        for i in 0..(CHUNK * 2 + 4) {
            // First two chunks entirely canonical, the last one mixed.
            many.push(if i < CHUNK * 2 { raw[(i % 2) * 2] } else { raw[i % 4] });
        }
        let value = Arc::new(StateItems::from_items(many.iter().copied(), false));
        assert!(!value.is_canonical());

        let first = Arc::clone(&value).into_canonical().unwrap();
        let second = Arc::clone(&value).into_canonical().unwrap();
        assert!(Arc::ptr_eq(&first, &second), "one canonical base for everyone deriving from this value");
        assert!(first.is_canonical());
        assert_eq!(first.len(), value.len());

        // Wholly canonical chunks are the same chunks; canonical items in a
        // mixed chunk are the same items; the rest are re-spelled.
        assert!(Arc::ptr_eq(&value.chunks[0], &first.chunks[0]));
        assert!(Arc::ptr_eq(&value.chunks[1], &first.chunks[1]));
        assert!(!Arc::ptr_eq(&value.chunks[2], &first.chunks[2]));
        assert!(same(&value.chunks[2].items[0], &first.chunks[2].items[0]));
        assert_eq!(at(&first, CHUNK * 2 + 1), b"{\"b\":2,\"a\":1}");
        assert_eq!(at(&first, CHUNK * 2 + 3), b"100.0");
        // The original is untouched.
        assert_eq!(at(&value, CHUNK * 2 + 1), raw[1]);

        // A canonical value is its own canonical form.
        let again = Arc::clone(&first).into_canonical().unwrap();
        assert!(Arc::ptr_eq(&again, &first));

        // An item that is not JSON has no canonical form.
        let broken = Arc::new(StateItems::from_items([b"{".as_slice()].into_iter(), false));
        assert!(broken.into_canonical().is_none());
    }
}
