//! Reads the items of a list state from its chain, keeping where the log
//! holds each one and not its bytes.

use super::cache::{reserialized, Item, StateItems};
use super::chain_walk::{ChainWalk, Reach, Step};
use crate::error::Result;
use crate::records::RecordLog;
use crate::types::{PayloadEncoding, Record};
use serde::Deserialize;
use serde_bytes::Bytes;
use serde_json::value::RawValue;
use std::sync::Arc;

/// What a list's `StateUpdateRecord` says, read by field name as `encode`
/// writes it, with the value bytes where they are in the record.
#[derive(Deserialize)]
struct Update<'a> {
    prev_update_offset: Option<u64>,
    #[serde(borrow)]
    operation: Operation<'a>,
}

#[derive(Deserialize)]
enum Operation<'a> {
    #[serde(borrow)]
    Set(&'a Bytes),
    Delta {
        #[serde(borrow)]
        new_value: &'a Bytes,
    },
    #[serde(borrow)]
    Append(&'a Bytes),
    #[serde(borrow)]
    AppendMany(Vec<&'a Bytes>),
    Redact {
        start: usize,
        end: usize,
    },
    Edit {
        index: usize,
        #[serde(borrow)]
        new_value: &'a Bytes,
    },
    #[serde(borrow)]
    Snapshot(&'a Bytes),
    #[serde(borrow)]
    DeltaSnapshot(&'a Bytes),
}

/// What an operation does to the list, with its items as they are kept.
enum Change {
    /// With whether joining the items gives the text they were read from.
    Whole(Vec<Item>, bool),
    Add(Vec<Item>),
    Remove(usize, usize),
    Replace(usize, Item),
}

/// The items of the state whose head is at `head_offset`, the same ones that
/// splitting the materialized value gives. `None` for a value that isn't a
/// list or doesn't materialize, and for a chain with a record in the older
/// JSON form. The caller then materializes the value, for its items or error.
pub(super) fn read(log: &Arc<RecordLog>, head_offset: u64) -> Result<Option<StateItems>> {
    // Whether an operation newer than the one being read changes the list. The
    // value is then serialized anew, each item in serde_json's own spelling.
    let mut changed = false;
    let walk = ChainWalk::decoding(log, head_offset, None, |record, offset, covered| {
        let update = match record.encoding {
            PayloadEncoding::MessagePack => rmp_serde::from_slice::<Update>(&record.payload).ok(),
            _ => None,
        };
        let Some(update) = update else {
            return Ok(Step { prev: None, reach: Reach::Whole, value: None });
        };
        let reach = match update.operation {
            Operation::Set(_) | Operation::Snapshot(_) => Reach::Whole,
            Operation::DeltaSnapshot(_) => Reach::SinceSnapshot,
            _ => Reach::Change,
        };
        // The walk leaves this one out: the newer snapshot holds its items.
        let left_out = covered && matches!(reach, Reach::Change);
        let step = |value| Step { prev: update.prev_update_offset, reach, value };
        if left_out {
            return Ok(step(None));
        }
        changed |= !matches!(update.operation, Operation::Set(_) | Operation::Snapshot(_) | Operation::Delta { .. });

        let payload = RecordLog::payload_offset(record, offset);
        let item = |text: &[u8]| -> Option<Item> {
            if changed {
                let own = reserialized(text)?;
                if own != text {
                    return Some(Item::Held(own.into()));
                }
            }
            let into = text.as_ptr() as usize - record.payload.as_ptr() as usize;
            Some(Item::Logged {
                offset: payload + into as u64,
                len: text.len() as u32,
                crc: crc32fast::hash(text),
            })
        };
        let list = |text: &[u8]| -> Option<Vec<Item>> {
            let items: Vec<&RawValue> = serde_json::from_slice(text).ok()?;
            items.iter().map(|raw| item(raw.get().as_bytes())).collect()
        };
        Ok(step(match update.operation {
            Operation::Set(text) | Operation::Snapshot(text) | Operation::Delta { new_value: text } => {
                let items = if text.is_empty() { Some(Vec::new()) } else { list(text) };
                items.map(|items| {
                    // Between items a list has only commas and spaces.
                    let joined = 1 + items.iter().map(|item| item.len() + 1).sum::<usize>();
                    Change::Whole(items, joined == text.len())
                })
            }
            Operation::DeltaSnapshot(text) => list(text).map(Change::Add),
            Operation::Append(text) => item(text).map(|item| Change::Add(vec![item])),
            Operation::AppendMany(texts) if !texts.is_empty() => {
                texts.iter().map(|text| item(text)).collect::<Option<_>>().map(Change::Add)
            }
            Operation::AppendMany(_) => None,
            Operation::Redact { start, end } => Some(Change::Remove(start, end)),
            Operation::Edit { index, new_value } => item(new_value).map(|item| Change::Replace(index, item)),
        }))
    });
    let mut changes = Vec::new();
    for change in walk {
        match change? {
            Some(change) => changes.push(change),
            None => return Ok(None),
        }
    }

    let mut items = StateItems::in_log(log);
    for change in changes.into_iter().rev() {
        items.canonical = !matches!(change, Change::Whole(..));
        items.joins_exactly = !matches!(change, Change::Whole(_, false));
        match change {
            Change::Whole(whole, _) => {
                items.remove_range(0, usize::MAX);
                whole.into_iter().for_each(|item| items.push(item));
            }
            Change::Add(added) => added.into_iter().for_each(|item| items.push(item)),
            Change::Remove(start, end) => items.remove_range(start, end),
            Change::Replace(index, item) => {
                if !items.set(index, item) {
                    return Ok(None);
                }
            }
        }
    }
    Ok(Some(items))
}
