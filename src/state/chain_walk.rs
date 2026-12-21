use crate::error::Result;
use crate::records::RecordLog;
use crate::types::{Record, Sequence, StateOperation, StateUpdateRecord};

/// How a record bears on the ones before it in its chain.
pub(crate) enum Reach {
    /// It holds the whole value, so the walk ends with it.
    Whole,
    /// It holds every change since the snapshot before it, so the walk goes
    /// on to that snapshot.
    SinceSnapshot,
    /// It changes the value before it.
    Change,
}

/// What a walk reads from a record.
pub(crate) struct Step<T> {
    /// The offset of the record before it in the chain.
    pub(crate) prev: Option<u64>,
    pub(crate) reach: Reach,
    pub(crate) value: T,
}

type DecodeOperation = fn(&Record, u64, bool) -> Result<Step<StateOperation>>;

/// What it takes to rebuild a state at `head_offset`, newest first.
///
/// `decode` reads each record, given its offset and whether a newer snapshot
/// covers it, in which case a `Change` is left out.
pub(crate) struct ChainWalk<'a, F = DecodeOperation> {
    log: &'a RecordLog,
    next: Option<u64>,
    at: Option<Sequence>,
    first: Option<u64>,
    covered: bool,
    decode: F,
}

impl<'a> ChainWalk<'a> {
    pub(crate) fn new(log: &'a RecordLog, head_offset: u64, at: Option<Sequence>) -> Self {
        Self::decoding(log, head_offset, at, |record, _, _| {
            let update = StateUpdateRecord::decode(record)?;
            let reach = match &update.operation {
                StateOperation::Snapshot(_) | StateOperation::Set(_) => Reach::Whole,
                StateOperation::DeltaSnapshot(_) | StateOperation::TreeDeltaSnapshot(_) => {
                    Reach::SinceSnapshot
                }
                _ => Reach::Change,
            };
            Ok(Step { prev: update.prev_update_offset, reach, value: update.operation })
        })
    }
}

impl<'a, F> ChainWalk<'a, F> {
    pub(crate) fn decoding<T>(
        log: &'a RecordLog,
        head_offset: u64,
        at: Option<Sequence>,
        decode: F,
    ) -> Self
    where
        F: FnMut(&Record, u64, bool) -> Result<Step<T>>,
    {
        Self { log, next: Some(head_offset), at, first: None, covered: false, decode }
    }

    pub(crate) fn first_offset(&self) -> Option<u64> {
        self.first
    }
}

impl<T, F: FnMut(&Record, u64, bool) -> Result<Step<T>>> Iterator for ChainWalk<'_, F> {
    type Item = Result<T>;

    fn next(&mut self) -> Option<Self::Item> {
        while let Some(offset) = self.next.take() {
            let read = self
                .log
                .read_at(offset)
                .and_then(|record| Ok((record.sequence, (self.decode)(&record, offset, self.covered)?)));
            let (sequence, step) = match read {
                Ok(read) => read,
                Err(e) => return Some(Err(e)),
            };
            self.next = step.prev;
            if self.at.is_some_and(|at| sequence > at) {
                continue;
            }
            self.first.get_or_insert(offset);
            match step.reach {
                Reach::Whole => self.next = None,
                Reach::SinceSnapshot => self.covered = true,
                Reach::Change if self.covered => continue,
                Reach::Change => {}
            }
            return Some(Ok(step.value));
        }
        None
    }
}
