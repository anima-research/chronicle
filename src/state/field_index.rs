//! Searches on one JSON field of a list state's items: the ordinals whose
//! `/timestamp` is in a range, or whose `/metadata/channelId` is a value.
//!
//! A branch registers the fields it may search, and that is all a store
//! saves or a write maintains. The first search of a field reads the state's
//! items and keeps the field's values, chunk by chunk (see `StateItems`),
//! with the chunk they came from. While the list stays in the state cache, a
//! later search reads only the chunks that writes changed since, and branches
//! that share a chunk share its values.

use super::cache::CHUNK;
use crate::atomic_file::Checkpoint;
use crate::error::{Result, StoreError};
use crate::json::replace_lone_halves;
use crate::types::BranchId;
use parking_lot::Mutex;
use serde::de::{DeserializeOwned, IgnoredAny, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::value::RawValue;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;

const FIELD_INDEX_MAGIC: &[u8] = b"SFI\0";
const FIELD_INDEX_VERSION: u8 = 2;

/// The type of the values a registered field is searched by.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FieldIndexKind {
    /// JSON numbers as `f64`, for ranges. Integers above 2^53 lose
    /// precision, so two such ids can compare equal: index an id as a string.
    Number,
    /// JSON strings, for equality and counts.
    String,
}

/// A field's values in one chunk of items, each with its position there, in
/// value order and then position order. An item without the field, or with a
/// value of another type there, has no entry.
#[derive(Debug)]
pub(super) enum FieldValues {
    Numbers(Vec<(f64, u16)>),
    Strings(Vec<(Arc<str>, u16)>),
}

/// One field's values in a state, by chunk.
pub(super) type ChunkValues = Arc<[Arc<FieldValues>]>;

impl FieldValues {
    pub(super) fn read(items: &[Arc<[u8]>], pointer: &str, kind: FieldIndexKind) -> Self {
        fn values<T: DeserializeOwned + PartialOrd>(items: &[Arc<[u8]>], pointer: &str) -> Vec<(T, u16)> {
            let mut values: Vec<(T, u16)> = items
                .iter()
                .enumerate()
                .filter_map(|(at, item)| {
                    let read = |item: &str| -> serde_json::Result<Option<T>> {
                        at_pointer(item, pointer)?.map(serde_json::from_str).transpose()
                    };
                    // As `json::from_stored` reads a value: a lone surrogate
                    // half in the string, or in a key beside it, is U+FFFD.
                    let value = match read(std::str::from_utf8(item).ok()?) {
                        Err(error) if error.is_syntax() => {
                            read(std::str::from_utf8(&replace_lone_halves(item)?).ok()?)
                        }
                        read => read,
                    };
                    let value = value.ok()??;
                    Some((value, at as u16))
                })
                .collect();
            values.sort_by(|a, b| a.partial_cmp(b).expect("no JSON number is NaN"));
            values
        }
        match kind {
            FieldIndexKind::Number => Self::Numbers(values(items, pointer)),
            FieldIndexKind::String => {
                let mut shared: Vec<(Arc<str>, u16)> = Vec::new();
                for (value, at) in values::<String>(items, pointer) {
                    let value = match shared.last() {
                        Some((last, _)) if **last == *value => Arc::clone(last),
                        _ => Arc::from(value),
                    };
                    shared.push((value, at));
                }
                Self::Strings(shared)
            }
        }
    }
}

/// The JSON text at `pointer` (RFC 6901) in the JSON text `item`, found
/// without decoding the values beside it. `None` or a data error where the
/// item has nothing there, and a syntax error only where its text is at fault.
fn at_pointer<'a>(item: &'a str, pointer: &str) -> serde_json::Result<Option<&'a str>> {
    let mut value = item.trim_start();
    for token in pointer.split('/').skip(1) {
        let token = token.replace("~1", "/").replace("~0", "~");
        let inner: Option<&RawValue> = if value.starts_with('[') {
            // As serde_json reads an array index: digits, with no leading 0.
            if token.starts_with('+') || (token.starts_with('0') && token.len() > 1) {
                return Ok(None);
            }
            let items: Vec<&RawValue> = serde_json::from_str(value)?;
            token.parse::<usize>().ok().and_then(|at| items.get(at).copied())
        } else {
            let mut fields: HashMap<String, &RawValue> = serde_json::from_str(value)?;
            fields.remove(&token)
        };
        let Some(inner) = inner else { return Ok(None) };
        value = inner.get();
    }
    Ok(Some(value))
}

fn ordinal(chunk: usize, at: u16) -> u32 {
    (chunk * CHUNK) as u32 + u32::from(at)
}

/// The part of `values`, which are in order, that is neither `below` the
/// range asked for nor past its end.
fn between<T>(values: &[(T, u16)], below: impl Fn(&T) -> bool, not_above: impl Fn(&T) -> bool) -> &[(T, u16)] {
    let from = values.partition_point(|(value, _)| below(value));
    let to = values.partition_point(|(value, _)| not_above(value));
    values.get(from..to).unwrap_or_default()
}

/// Ordinals of the numbers in `[gte, lte]`, by value and then ordinal, or in
/// exactly the opposite order if `reverse`.
pub(super) fn in_range(chunks: &[Arc<FieldValues>], gte: Option<f64>, lte: Option<f64>, reverse: bool) -> Vec<u32> {
    let (low, high) = (gte.unwrap_or(f64::NEG_INFINITY), lte.unwrap_or(f64::INFINITY));
    let mut found: Vec<(f64, u32)> = Vec::new();
    for (chunk, values) in chunks.iter().enumerate() {
        if let FieldValues::Numbers(values) = &**values {
            let hits = between(values, |value| *value < low, |value| *value <= high);
            found.extend(hits.iter().map(|&(value, at)| (value, ordinal(chunk, at))));
        }
    }
    found.sort_by(|a, b| a.partial_cmp(b).expect("no JSON number is NaN"));
    if reverse {
        found.reverse();
    }
    found.into_iter().map(|(_, ordinal)| ordinal).collect()
}

/// Ordinals of the strings equal to `wanted`, ascending.
pub(super) fn equal_to(chunks: &[Arc<FieldValues>], wanted: &str) -> Vec<u32> {
    let mut found = Vec::new();
    for (chunk, values) in chunks.iter().enumerate() {
        if let FieldValues::Strings(values) = &**values {
            let hits = between(values, |value| **value < *wanted, |value| **value <= *wanted);
            found.extend(hits.iter().map(|&(_, at)| ordinal(chunk, at)));
        }
    }
    found
}

/// The distinct strings, sorted, each with how many items hold it.
pub(super) fn value_counts(chunks: &[Arc<FieldValues>]) -> Vec<(String, u32)> {
    let mut counts: BTreeMap<&str, u32> = BTreeMap::new();
    for values in chunks {
        if let FieldValues::Strings(values) = &**values {
            let mut rest = &values[..];
            while let Some((value, _)) = rest.first() {
                let same = rest.partition_point(|(other, _)| other <= value);
                *counts.entry(&**value).or_default() += same as u32;
                rest = &rest[same..];
            }
        }
    }
    counts.into_iter().map(|(value, count)| (value.to_string(), count)).collect()
}

pub(super) fn page(found: Vec<u32>, offset: Option<usize>, limit: Option<usize>) -> Vec<u32> {
    found.into_iter().skip(offset.unwrap_or(0)).take(limit.unwrap_or(usize::MAX)).collect()
}

/// A field that one branch may search in one state.
#[derive(Debug)]
pub(super) struct FieldIndex {
    pub(super) kind: FieldIndexKind,
    /// The values the last search found, and the state's head offset then.
    /// `None` is a state never written, which has no values.
    pub(super) found: Mutex<(Option<u64>, ChunkValues)>,
}

/// The fields every branch may search.
#[derive(Debug, Default)]
pub(super) struct FieldIndexes {
    by_branch: HashMap<BranchId, HashMap<(String, String), Arc<FieldIndex>>>,
    checkpoint: Checkpoint,
}

impl FieldIndexes {
    pub(super) fn get(&self, branch: BranchId, state_id: &str, pointer: &str) -> Option<Arc<FieldIndex>> {
        let key = (state_id.to_string(), pointer.to_string());
        self.by_branch.get(&branch)?.get(&key).cloned()
    }

    pub(super) fn insert(&mut self, branch: BranchId, state_id: String, pointer: String, kind: FieldIndexKind) {
        let index = FieldIndex { kind, found: Mutex::default() };
        self.by_branch.entry(branch).or_default().insert((state_id, pointer), Arc::new(index));
    }

    pub(super) fn remove_branch(&mut self, branch: BranchId) {
        self.by_branch.remove(&branch);
    }

    /// Save which fields are registered, unless the file already holds them
    /// at `version`. Returns whether it encoded them.
    ///
    /// Releases that saved each field's values too read this file as theirs:
    /// one entry per branch and field, here with no head offset and no
    /// values. Such a release drops the entry of a state that has been
    /// written, as its head offset doesn't match, and builds the index again
    /// when the field is next registered.
    pub(super) fn save_versioned(&self, path: &Path, version: u128) -> Result<bool> {
        if self.checkpoint.holds_version(path, version) {
            return Ok(false);
        }
        let encoded = rmp_serde::to_vec(&(self,)).map_err(|e| StoreError::Serialization(e.to_string()))?;
        let len = (encoded.len() as u64).to_le_bytes();
        self.checkpoint
            .save_versioned(path, Some(version), &[FIELD_INDEX_MAGIC, &[FIELD_INDEX_VERSION], &len, &encoded])?;
        Ok(true)
    }

    /// The registrations saved at `path`, by this release or by one that
    /// saved values too, which are skipped. `None` where there is no such
    /// file or it doesn't read: a search then finds the field unregistered.
    /// The file is read whole. It is small, as only registrations are saved,
    /// except at the first open after a release that saved values too.
    pub(super) fn load(path: &Path) -> Option<Self> {
        let bytes = std::fs::read(path).ok()?;
        let rest = bytes.strip_prefix(FIELD_INDEX_MAGIC)?.strip_prefix(&[FIELD_INDEX_VERSION])?;
        let (len, encoded) = rest.split_first_chunk::<8>()?;
        let encoded = encoded.get(..usize::try_from(u64::from_le_bytes(*len)).ok()?)?;
        let (indexes,) = rmp_serde::from_slice::<(Self,)>(encoded).ok()?;
        Some(indexes)
    }
}

impl Serialize for FieldIndexes {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let none: BTreeMap<u8, u8> = BTreeMap::new();
        let entries: Vec<_> = self
            .by_branch
            .iter()
            .flat_map(|(branch, fields)| {
                fields.iter().map(|(key, index)| (key, (index.kind, *branch, None::<u64>, [0u8; 0], &none, &none)))
            })
            .collect();
        serializer.collect_map(entries)
    }
}

impl<'de> Deserialize<'de> for FieldIndexes {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct Entries;

        impl<'de> Visitor<'de> for Entries {
            type Value = FieldIndexes;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a map of (state, field) to field index")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<FieldIndexes, A::Error> {
                type Entry = (FieldIndexKind, BranchId, IgnoredAny, IgnoredAny, IgnoredAny, IgnoredAny);
                let mut indexes = FieldIndexes::default();
                while let Some(((state_id, pointer), (kind, branch, ..))) = map.next_entry::<(String, String), Entry>()? {
                    indexes.insert(branch, state_id, pointer, kind);
                }
                Ok(indexes)
            }
        }

        deserializer.deserialize_map(Entries)
    }
}

#[cfg(test)]
mod tests {
    use super::super::cache::StateItems;
    use super::*;
    use serde_json::{json, Value};

    fn found(items: &[Value], pointer: &str, kind: FieldIndexKind) -> ChunkValues {
        let bytes: Vec<Vec<u8>> = items.iter().map(|item| serde_json::to_vec(item).unwrap()).collect();
        StateItems::from_items(bytes.iter().map(Vec::as_slice), true).field_values(pointer, kind)
    }

    #[test]
    fn a_range_is_in_value_order_and_ties_in_ordinal_order() {
        let items = [json!({"t": 3}), json!({"t": 1}), json!({}), json!({"t": 2.5}), json!({"t": 1}), json!({"t": "2"})];
        let numbers = found(&items, "/t", FieldIndexKind::Number);
        assert_eq!(in_range(&numbers, None, None, false), [1, 4, 3, 0]);
        assert_eq!(in_range(&numbers, None, None, true), [0, 3, 4, 1]);
        assert_eq!(in_range(&numbers, Some(1.0), Some(2.5), false), [1, 4, 3]);
        assert_eq!(in_range(&numbers, Some(2.0), Some(1.0), false), [0u32; 0]);
        assert_eq!(page(in_range(&numbers, None, None, false), Some(1), Some(2)), [4, 3]);
        assert_eq!(page(vec![1, 2], Some(5), None), [0u32; 0]);
    }

    #[test]
    fn negative_zero_is_zero() {
        let items = [json!({"t": -0.0}), json!({"t": 0}), json!({"t": 0.0})];
        let numbers = found(&items, "/t", FieldIndexKind::Number);
        assert_eq!(in_range(&numbers, Some(0.0), Some(0.0), false), [0, 1, 2]);
        assert_eq!(in_range(&numbers, Some(-0.0), Some(-0.0), true), [2, 1, 0]);
    }

    #[test]
    fn strings_match_exactly_across_chunks() {
        let items: Vec<Value> = (0..3 * CHUNK).map(|i| json!({"c": if i % CHUNK == 7 { "rare" } else { "x" }})).collect();
        let strings = found(&items, "/c", FieldIndexKind::String);
        let rare = [7, CHUNK as u32 + 7, 2 * CHUNK as u32 + 7];
        assert_eq!(equal_to(&strings, "rare"), rare);
        assert_eq!(equal_to(&strings, "rar"), [0u32; 0]);
        assert_eq!(value_counts(&strings), [("rare".to_string(), 3), ("x".to_string(), 3 * CHUNK as u32 - 3)]);
    }

    /// `at_pointer` finds what `Value::pointer` finds, and where that is
    /// nothing, gives no syntax error, which would have the item read twice.
    #[test]
    fn a_pointer_finds_what_serde_json_finds() {
        let item = r#" { "a" : {"b/c": [10, {"d~e": "x"}], "": null}, "sA": 1, "dup": 1, "dup": 2, "n": 7 } "#;
        let value: Value = serde_json::from_str(item).unwrap();
        for pointer in [
            "", "/", "/a", "/a/", "/a/b~1c", "/a/b~1c/0", "/a/b~1c/1/d~0e", "/a/b~1c/01", "/a/b~1c/+1", "/a/b~1c/2",
            "/a/b~1c/-", "/sA", "/dup", "/n", "/n/x", "/missing", "/a/b/c",
        ] {
            let found = at_pointer(item, pointer).or_else(|error| if error.is_data() { Ok(None) } else { Err(error) });
            let got = found.unwrap().map(|text| serde_json::from_str::<Value>(text).unwrap());
            assert_eq!(got.as_ref(), value.pointer(pointer), "{pointer:?}");
        }
    }

    /// A file of 0.8.1 and earlier: every entry holds a head offset and the
    /// field's values, each value twice.
    #[test]
    fn a_file_with_values_loads_as_registrations_and_the_saved_file_has_the_same_shape() {
        #[derive(Serialize, Deserialize)]
        enum OldValue {
            Number(f64),
            Str(String),
        }
        #[derive(Serialize, Deserialize)]
        struct OldIndex {
            kind: FieldIndexKind,
            branch_id: BranchId,
            head_offset: Option<u64>,
            by_ordinal: Vec<Option<OldValue>>,
            number_rev: HashMap<String, Vec<u32>>,
            string_rev: HashMap<String, Vec<u32>>,
        }
        #[derive(Serialize, Deserialize)]
        struct OldFile {
            indexes: BTreeMap<(String, String), OldIndex>,
        }
        let key = |field: &str| ("messages".to_string(), field.to_string());
        let old = OldFile {
            indexes: BTreeMap::from([
                (key("/t"), OldIndex {
                    kind: FieldIndexKind::Number,
                    branch_id: BranchId(1),
                    head_offset: Some(300),
                    by_ordinal: vec![Some(OldValue::Number(1.5)), None],
                    number_rev: HashMap::new(),
                    string_rev: HashMap::new(),
                }),
                (key("/c"), OldIndex {
                    kind: FieldIndexKind::String,
                    branch_id: BranchId(2),
                    head_offset: None,
                    by_ordinal: vec![Some(OldValue::Str("room".into()))],
                    number_rev: HashMap::new(),
                    string_rev: HashMap::from([("room".to_string(), vec![0])]),
                }),
            ]),
        };
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("state-indexes.bin");
        let body = rmp_serde::to_vec(&old).unwrap();
        let mut file = b"SFI\0\x02".to_vec();
        file.extend((body.len() as u64).to_le_bytes());
        file.extend(&body);
        std::fs::write(&path, &file).unwrap();

        let cut = dir.path().join("damaged");
        let mut too_long = file.clone();
        too_long[5..13].copy_from_slice(&(body.len() as u64 + 1).to_le_bytes());
        let damaged = (0..file.len()).map(|len| &file[..len]).chain([&too_long[..]]);
        for bytes in damaged.chain([&b"SFI\0\x01\0\0\0\0\0\0\0\0"[..], b"SFI\0\x02\xff\xff\xff\xff\xff\xff\xff\xff"]) {
            std::fs::write(&cut, bytes).unwrap();
            assert!(FieldIndexes::load(&cut).is_none(), "{} bytes", bytes.len());
        }

        let loaded = FieldIndexes::load(&path).unwrap();
        assert_eq!(loaded.get(BranchId(1), "messages", "/t").unwrap().kind, FieldIndexKind::Number);
        assert_eq!(loaded.get(BranchId(2), "messages", "/c").unwrap().kind, FieldIndexKind::String);
        assert!(loaded.get(BranchId(1), "messages", "/c").is_none());

        assert!(loaded.save_versioned(&path, 1).unwrap());
        assert!(!loaded.save_versioned(&path, 1).unwrap(), "an unchanged file isn't written again");
        let saved = std::fs::read(&path).unwrap();
        assert!(saved.len() < file.len());
        let read: OldFile = rmp_serde::from_slice(&saved[13..]).unwrap();
        let entry = &read.indexes[&key("/t")];
        assert_eq!((entry.kind, entry.branch_id, entry.head_offset), (FieldIndexKind::Number, BranchId(1), None));
        assert!(entry.by_ordinal.is_empty() && entry.number_rev.is_empty() && entry.string_rev.is_empty());
        assert!(FieldIndexes::load(&path).unwrap().get(BranchId(2), "messages", "/c").is_some());
    }
}
