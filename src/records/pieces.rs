//! A payload stored as pieces: ranges of the log that already hold some of its
//! bytes, and the bytes that none holds.
//!
//! On disk, little endian: the payload's length and CRC-32 (`u32` each), then
//! steps up to the end. A step copies `len` (`u32`) bytes at offset `from`
//! (`u64`) of the log file, then inserts the `n` (`u32`) bytes that follow it.
//! `from` names raw bytes inside an earlier record, never a payload that has to
//! be put together first, so however many values came between, a read takes the
//! ranges and nothing else.

use crate::error::{Result, StoreError};

/// A range of the log file that holds a payload's next bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Run {
    pub offset: u64,
    pub len: usize,
}

const HEADER: usize = 8;
const STEP: usize = 16;

/// The most steps a payload is stored in, so a read makes at most this many
/// small reads.
const MAX_STEPS: usize = 1 << 14;

/// The shortest range that is looked for. Rows of a table share shorter ones,
/// such as their keys, and copying those breaks a value into more steps, which
/// the values after it repeat.
const MIN_BLOCK: usize = 64;

/// About the most blocks of the earlier payload that are indexed, so comparing
/// a large value takes at most 2 MiB beyond the two values.
const MAX_BLOCKS: usize = 1 << 16;

const PRIME: u32 = 0x0100_0193;

/// `payload` in pieces, given an earlier payload and where the log holds it, or
/// `None` where it is better stored whole.
pub(crate) fn split(earlier: &[u8], runs: &[Run], payload: &[u8]) -> Option<Vec<u8>> {
    let limit = payload.len() / 2;
    let block = (earlier.len() / MAX_BLOCKS).max(MIN_BLOCK);
    if earlier.len() < block || payload.len() < block {
        return None;
    }
    // Every value repeats the steps of the ones before it, so once they are
    // many a whole one costs less. For values that each change in one place,
    // this many runs is within a quarter of the least the log can grow by.
    if runs.len().pow(2) > 4 * earlier.len() {
        return None;
    }
    let mut out =
        Out { bytes: Vec::new(), steps: 0, inserted_at: 0, earlier, runs, ends: Vec::with_capacity(runs.len()) };
    out.bytes.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.bytes.extend_from_slice(&crc32fast::hash(payload).to_le_bytes());
    let mut end = 0;
    for run in runs {
        end += run.len;
        out.ends.push(end);
    }

    // Where a block of `earlier` starts, plus one, by the block's hash.
    let bits = (earlier.len() / block * 2).next_power_of_two().trailing_zeros();
    let slot = |hash: u32| (u64::from(hash.wrapping_mul(0x9E37_79B1)) >> (32 - bits)) as usize;
    let mut starts = vec![0usize; 1 << bits];
    for (i, bytes) in earlier.chunks_exact(block).enumerate() {
        starts[slot(hash(bytes))] = i * block + 1;
    }

    let leaving = PRIME.wrapping_pow(block as u32);
    let mut rolling = hash(&payload[..block]);
    // `payload[..done]` is in `out`, but for the range copied last.
    let (mut at, mut done, mut copied) = (0, 0, (0, 0));
    while at + block <= payload.len() {
        let here = &payload[at..at + block];
        // The bytes after the last copy, as many on, then the indexed block.
        let onward = copied.0 + copied.1 + (at - done);
        let found = [Some(onward), starts[slot(rolling)].checked_sub(1)]
            .into_iter()
            .flatten()
            .find(|&from| earlier.get(from..from + block) == Some(here));
        if let Some(from) = found {
            let back = payload[done..at]
                .iter()
                .rev()
                .zip(earlier[..from].iter().rev())
                .take_while(|(a, b)| a == b)
                .count();
            let ahead = same_start(&earlier[from + block..], &payload[at + block..]);
            out.copy(copied);
            out.insert(&payload[done..at - back]);
            copied = (from - back, back + block + ahead);
            at += block + ahead;
            done = at;
            if let Some(next) = payload.get(at..at + block) {
                rolling = hash(next);
            }
        } else {
            if let Some(&entering) = payload.get(at + block) {
                rolling = rolling
                    .wrapping_mul(PRIME)
                    .wrapping_add(u32::from(entering))
                    .wrapping_sub(u32::from(payload[at]).wrapping_mul(leaving));
            }
            at += 1;
        }
        if out.bytes.len() + (at - done) > limit || out.steps > MAX_STEPS {
            return None;
        }
    }
    out.copy(copied);
    out.insert(&payload[done..]);
    (out.bytes.len() <= limit && out.steps <= MAX_STEPS).then_some(out.bytes)
}

/// Where the log holds each byte of the payload that `stored` gives in pieces,
/// in order. `at` is the log offset of `stored`'s own first byte.
pub(crate) fn runs(stored: &[u8], at: u64) -> Result<Vec<Run>> {
    let mut runs = Vec::new();
    let mut next = HEADER;
    while next < stored.len() {
        let step = stored.get(next..next + STEP).ok_or_else(malformed)?;
        let from = u64::from_le_bytes(step[..8].try_into().unwrap());
        let len = u32::from_le_bytes(step[8..12].try_into().unwrap()) as usize;
        let inserted = u32::from_le_bytes(step[12..].try_into().unwrap()) as usize;
        next += STEP;
        let ends = from.checked_add(len as u64).filter(|&end| end <= at);
        if ends.is_none() || inserted > stored.len() - next {
            return Err(malformed());
        }
        runs.push(Run { offset: from, len });
        runs.push(Run { offset: at + next as u64, len: inserted });
        next += inserted;
    }
    runs.retain(|run| run.len > 0);
    Ok(runs)
}

/// Whether `payload` is the one `stored` was made from.
pub(super) fn check(stored: &[u8], payload: &[u8]) -> Result<()> {
    let header = stored.get(..HEADER).ok_or_else(malformed)?;
    if header[..4] == (payload.len() as u32).to_le_bytes()
        && header[4..] == crc32fast::hash(payload).to_le_bytes()
    {
        Ok(())
    } else {
        Err(StoreError::Corruption(
            "a payload stored in pieces doesn't match its checksum: an earlier record it takes bytes from is damaged".into(),
        ))
    }
}

fn malformed() -> StoreError {
    StoreError::Corruption("a payload stored in pieces has a malformed step".into())
}

struct Out<'a> {
    bytes: Vec<u8>,
    steps: usize,
    /// Where `bytes` counts the bytes that the last step inserts.
    inserted_at: usize,
    earlier: &'a [u8],
    runs: &'a [Run],
    /// Where each run ends in the earlier payload.
    ends: Vec<usize>,
}

impl Out<'_> {
    /// Copy `len` bytes at `from` of the earlier payload.
    fn copy(&mut self, (mut from, mut len): (usize, usize)) {
        let mut i = self.ends.partition_point(|&end| end <= from);
        while len > 0 {
            let run = self.runs[i];
            let into = from - (self.ends[i] - run.len);
            let taken = len.min(run.len - into);
            if taken > STEP {
                self.step(run.offset + into as u64, taken);
            } else {
                let earlier = self.earlier;
                self.insert(&earlier[from..from + taken]);
            }
            from += taken;
            len -= taken;
            i += 1;
        }
    }

    fn insert(&mut self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        if self.steps == 0 {
            self.step(0, 0);
        }
        self.bytes.extend_from_slice(bytes);
        let inserted = (self.bytes.len() - self.inserted_at - 4) as u32;
        self.bytes[self.inserted_at..self.inserted_at + 4].copy_from_slice(&inserted.to_le_bytes());
    }

    fn step(&mut self, offset: u64, len: usize) {
        self.steps += 1;
        self.bytes.extend_from_slice(&offset.to_le_bytes());
        self.bytes.extend_from_slice(&(len as u32).to_le_bytes());
        self.inserted_at = self.bytes.len();
        self.bytes.extend_from_slice(&0u32.to_le_bytes());
    }
}

fn hash(bytes: &[u8]) -> u32 {
    bytes.iter().fold(0u32, |hash, &byte| hash.wrapping_mul(PRIME).wrapping_add(u32::from(byte)))
}

/// How many bytes `a` and `b` start with alike.
fn same_start(a: &[u8], b: &[u8]) -> usize {
    const WIDE: usize = 256;
    let wide = a.chunks_exact(WIDE).zip(b.chunks_exact(WIDE)).take_while(|(a, b)| a == b).count() * WIDE;
    wide + a[wide..].iter().zip(&b[wide..]).take_while(|(a, b)| a == b).count()
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    /// A log that holds each value in turn, as the store writes them.
    #[derive(Default)]
    struct Log {
        bytes: Vec<u8>,
        last: Option<(Vec<u8>, Vec<Run>)>,
        whole: usize,
    }

    impl Log {
        fn write(&mut self, value: &[u8]) -> usize {
            let at = self.bytes.len() as u64;
            let pieces = self.last.as_ref().and_then(|(earlier, runs)| split(earlier, runs, value));
            let stored = pieces.as_deref().unwrap_or(value);
            self.bytes.extend_from_slice(stored);
            let found = match &pieces {
                Some(pieces) => runs(pieces, at).unwrap(),
                None => {
                    self.whole += 1;
                    vec![Run { offset: at, len: value.len() }]
                }
            };
            let read: Vec<u8> = found
                .iter()
                .flat_map(|run| &self.bytes[run.offset as usize..run.offset as usize + run.len])
                .copied()
                .collect();
            assert!(read == value, "the runs give the value back");
            if let Some(pieces) = &pieces {
                check(pieces, &read).unwrap();
            }
            self.last = Some((value.to_vec(), found));
            stored.len()
        }
    }

    fn table(rows: usize) -> Vec<Vec<u8>> {
        (0..rows).map(|i| format!("{{\"id\":\"{}\",\"seen\":{},\"open\":false}},", i * 7919, i * i).into_bytes()).collect()
    }

    #[test]
    fn a_small_change_to_a_large_value_costs_a_few_steps() {
        let mut log = Log::default();
        let mut rows = table(20_000);
        let whole = log.write(&rows.concat());
        rows[9_000] = b"{\"changed\":true},".to_vec();
        rows.remove(15_000);
        rows.push(b"{\"id\":\"new\"},".to_vec());
        let stored = log.write(&rows.concat());
        assert!(stored < 300, "{stored} bytes for three changes to {whole}");
        assert!(log.write(&rows.concat()) <= HEADER + 6 * STEP, "an equal value costs only steps");
    }

    #[test]
    fn a_value_with_too_little_in_common_is_stored_whole() {
        let mut log = Log::default();
        log.write(&table(2_000).concat());
        log.write(&(0..40_000u32).flat_map(|i| i.wrapping_mul(2_654_435_761).to_le_bytes()).collect::<Vec<_>>());
        assert_eq!(log.whole, 2);

        let mut rows = table(100_000);
        log.write(&rows.concat());
        for i in (0..rows.len()).step_by(5) {
            rows[i] = b"{},".to_vec();
        }
        log.write(&rows.concat());
        assert_eq!(log.whole, 4, "more than {MAX_STEPS} steps");
    }

    #[test]
    fn many_changes_in_one_place_each_cost_little_and_now_and_then_a_whole_value() {
        let mut log = Log::default();
        let mut rows = table(1_500);
        let whole = log.write(&rows.concat());
        let writes = 2_000;
        let stored: usize = (0..writes)
            .map(|n| {
                rows[n * 7919 % 1_500] = format!("{{\"changed\":{n}}},").into_bytes();
                log.write(&rows.concat())
            })
            .sum();
        assert!(log.whole > 2, "whole values: {}", log.whole);
        assert!(stored / writes < whole / 10, "{} bytes a write of {whole}", stored / writes);
    }

    #[test]
    fn a_wrong_byte_in_an_earlier_record_is_an_error() {
        let rows = table(100);
        let earlier = rows.concat();
        let value = rows[1..].concat();
        let pieces = split(&earlier, &[Run { offset: 0, len: earlier.len() }], &value).unwrap();
        let mut damaged = value.clone();
        damaged[40] ^= 1;
        assert!(check(&pieces, &value).is_ok());
        assert!(matches!(check(&pieces, &damaged), Err(StoreError::Corruption(_))));
    }

    proptest! {
        #[test]
        fn every_value_of_a_changing_state_reads_back(
            seed in proptest::collection::vec(0u8..4, 0..2_000),
            edits in proptest::collection::vec((0usize..2_000, 0usize..200, proptest::collection::vec(any::<u8>(), 0..100)), 0..40),
        ) {
            let mut log = Log::default();
            let mut value = seed;
            log.write(&value);
            for (at, removed, inserted) in edits {
                let at = at.min(value.len());
                let end = (at + removed).min(value.len());
                drop(value.splice(at..end, inserted));
                log.write(&value);
            }
        }
    }
}
