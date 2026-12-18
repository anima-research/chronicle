//! Record indices for efficient lookups.
//!
//! They are kept in memory. `records.idx` holds a copy, in blocks that are
//! only appended, so that an open reads just the log after the last block.
//! The file is derived from the log: without it, an open reads the whole log,
//! and a log long enough gets the file again.

use crate::error::{Result, StoreError};
use crate::records::RecordLog;
use crate::types::{BranchId, Record, RecordId, Sequence};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::fs::{File, OpenOptions};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// Starts each block of `records.idx`, before the length and the CRC-32 of
/// the [`Block`] in MessagePack. The last byte is the version.
const BLOCK_MAGIC: &[u8; 4] = b"RIX\x02";

/// The index rows of one stretch of the log.
#[derive(Default, Serialize, Deserialize)]
struct Block {
    start: u64,
    end: u64,
    /// The last record's, to tell this log from another one.
    timestamp: i64,
    /// Length of the longest record up to `end`.
    longest: u64,
    rows: Vec<Row>,
}

impl Block {
    /// Whether it goes on from `last` as every save does: with a row for each
    /// record, in log order, and the longest record up to its end.
    fn follows(&self, last: &Block) -> bool {
        let ends = self.rows.iter().skip(1).map(|row| row.offset).chain([self.end]);
        let mut lens = self.rows.iter().zip(ends).map(|(row, end)| end.checked_sub(row.offset).filter(|len| *len > 0));
        self.start == last.end
            && self.rows.first().is_some_and(|row| row.offset == self.start)
            && last.rows.last().into_iter().chain(&self.rows).is_sorted_by(|a, b| a.id.0 < b.id.0)
            && lens.try_fold(last.longest, |longest, len| Some(longest.max(len?))) == Some(self.longest)
    }
}

#[derive(Serialize, Deserialize)]
struct Row {
    id: RecordId,
    branch: BranchId,
    sequence: Sequence,
    offset: u64,
    record_type: String,
    caused_by: Vec<RecordId>,
    linked_to: Vec<RecordId>,
}

/// What `records.idx` lacks.
#[derive(Default)]
struct Unsaved {
    /// `None` for an index that isn't saved, or no longer can be.
    path: Option<PathBuf>,
    /// Where the file's last good block ends.
    file_len: u64,
    block: Block,
}

/// Index mapping sequence numbers to file offsets.
pub struct RecordIndex {
    /// In-memory index: (branch, sequence) -> offset.
    /// Uses BTreeMap for O(log n) range queries and ordered iteration.
    entries: RwLock<BTreeMap<(BranchId, Sequence), u64>>,

    /// Record ID to offset.
    id_to_offset: RwLock<HashMap<RecordId, u64>>,

    /// Record type to record IDs, in log order, which is ascending ID order:
    /// an append takes the next ID and adds it here under the store's write
    /// lock, and a rebuild at open reads the log in order. After a torn tail
    /// the log issues IDs again from just above the last surviving record, so
    /// the order holds. The records the tail dropped are gone, though, and
    /// their IDs are issued again to new records: a last ID taken before the
    /// crash can name a different record afterwards, possibly of another type,
    /// and a count taken then can skip new ones.
    type_index: RwLock<HashMap<String, Vec<RecordId>>>,

    /// caused_by index: record_id -> records that have it in caused_by.
    caused_by_index: RwLock<HashMap<RecordId, Vec<RecordId>>>,

    /// linked_to index: record_id -> records that have it in linked_to.
    linked_to_index: RwLock<HashMap<RecordId, Vec<RecordId>>>,

    unsaved: Mutex<Unsaved>,
}

impl RecordIndex {
    /// A block is saved once it has this many rows or covers this much log.
    const BLOCK_ROWS: usize = 8 * 1024;
    pub(crate) const BLOCK_LOG_BYTES: u64 = 64 * 1024 * 1024;

    /// A closing store saves its last rows if they cover this much log, so
    /// every open still checks the whole log of a small store.
    pub(crate) const CLOSE_LOG_BYTES: u64 = 1024 * 1024;

    /// Create a new empty index, which isn't saved.
    pub fn new(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();

        let _path = path;
        Ok(Self {
            entries: RwLock::new(BTreeMap::new()),
            id_to_offset: RwLock::new(HashMap::new()),
            type_index: RwLock::new(HashMap::new()),
            caused_by_index: RwLock::new(HashMap::new()),
            linked_to_index: RwLock::new(HashMap::new()),
            unsaved: Mutex::default(),
        })
    }

    /// Create index by rebuilding from the record log.
    ///
    /// This scans the entire log sequentially and builds all indexes.
    /// For a store with 1M records, this typically takes 1-3 seconds on SSD.
    pub fn rebuild_from_log(path: impl AsRef<Path>, log: &RecordLog) -> Result<Self> {
        let index = Self::new(path)?;

        log.for_each_buffered(|offset, record| {
            // Add to all indexes
            index.add(
                record.id,
                record.branch,
                record.sequence,
                offset,
                &record.record_type,
                &record.caused_by,
                &record.linked_to,
            );
            Ok(())
        })?;

        Ok(index)
    }

    /// The index saved at `path`, for a log of `log_len` bytes. `record_at`
    /// reads the log's record at an offset, and says where it ends.
    ///
    /// Blocks count up to the first one that is damaged or past the log's
    /// end. A log only grows, so if the last row's record is in its place,
    /// the rows before it are right too; if not, no row is used. That holds
    /// for the tools as well: `trim-records-log.py` cuts only the log's end,
    /// and `compact-set-states.py` moves every record after its first change.
    pub(crate) fn load(
        path: PathBuf,
        log_len: u64,
        record_at: impl FnOnce(u64) -> Result<(Record, u64)>,
    ) -> Result<Self> {
        let mut index = Self::new(&path)?;
        let (mut file_len, mut last) = (0, Block::default());
        if let Ok(file) = File::open(&path) {
            let mut file = BufReader::new(file);
            while let Some((block, len)) = Self::read_block(&mut file) {
                if !block.follows(&last) || block.end > log_len {
                    break;
                }
                for row in &block.rows {
                    index.add(
                        row.id,
                        row.branch,
                        row.sequence,
                        row.offset,
                        &row.record_type,
                        &row.caused_by,
                        &row.linked_to,
                    );
                }
                file_len += len;
                last = block;
            }
        }
        if let Some(row) = last.rows.last() {
            let is_there = record_at(row.offset).is_ok_and(|(record, end)| {
                record.id == row.id
                    && record.branch == row.branch
                    && record.sequence == row.sequence
                    && record.timestamp.0 == last.timestamp
                    && end == last.end
            });
            if !is_there {
                tracing::warn!(
                    path = %path.display(),
                    "the saved record index describes another log; reading the whole log"
                );
                (index, file_len, last) = (Self::new(&path)?, 0, Block::default());
            }
        }
        *index.unsaved.get_mut() = Unsaved {
            path: Some(path),
            file_len,
            block: Block { start: last.end, end: last.end, longest: last.longest, ..Block::default() },
        };
        Ok(index)
    }

    /// The next block of `records.idx` and its length, if it is whole.
    fn read_block(file: &mut impl Read) -> Option<(Block, u64)> {
        let mut header = [0; 12];
        file.read_exact(&mut header).ok()?;
        let (magic, rest) = header.split_at(4);
        let (len, checksum) = rest.split_at(4);
        if magic != BLOCK_MAGIC {
            return None;
        }
        let len = u32::from_le_bytes(len.try_into().ok()?) as u64;
        let mut body = Vec::new();
        file.take(len).read_to_end(&mut body).ok()?;
        // The checksum doesn't cover the length, and the file can end first.
        if body.len() as u64 != len || crc32fast::hash(&body).to_le_bytes() != checksum {
            return None;
        }
        Some((rmp_serde::from_slice(&body).ok()?, header.len() as u64 + len))
    }

    /// Append the rows that `records.idx` lacks, once they fill a block or
    /// cover `log_bytes` of the log. The log must be on disk up to the last
    /// of them. A failure ends the saving until the next open, which then
    /// reads more of the log: each retry would encode ever more rows.
    pub(crate) fn save(&self, log_bytes: u64) {
        let mut unsaved = self.unsaved.lock();
        let Unsaved { path: Some(path), file_len, block } = &mut *unsaved else {
            return;
        };
        if block.rows.is_empty() || (block.rows.len() < Self::BLOCK_ROWS && block.end - block.start < log_bytes) {
            return;
        }
        match Self::write_block(path, *file_len, block) {
            Ok(len) => {
                *file_len += len;
                *block = Block { start: block.end, end: block.end, longest: block.longest, ..Block::default() };
            }
            Err(error) => {
                tracing::warn!(
                    %error,
                    path = %path.display(),
                    "cannot save the record index; the next open will read the log from here on"
                );
                block.rows = Vec::new();
                unsaved.path = None;
            }
        }
    }

    fn write_block(path: &Path, at: u64, block: &Block) -> Result<u64> {
        let body = rmp_serde::to_vec(block).map_err(|e| StoreError::Serialization(e.to_string()))?;
        let len = u32::try_from(body.len()).map_err(|e| StoreError::Serialization(e.to_string()))?;
        let mut bytes = BLOCK_MAGIC.to_vec();
        bytes.extend_from_slice(&len.to_le_bytes());
        bytes.extend_from_slice(&crc32fast::hash(&body).to_le_bytes());
        bytes.extend_from_slice(&body);
        let mut file = OpenOptions::new().write(true).create(true).truncate(false).open(path)?;
        // Cuts off what a save that stopped part way left.
        file.set_len(at)?;
        file.seek(SeekFrom::Start(at))?;
        file.write_all(&bytes)?;
        Ok(bytes.len() as u64)
    }

    /// Index the log's next record, which lies at `offset..end`.
    pub(crate) fn add_record(&self, record: &Record, offset: u64, end: u64) {
        self.add(
            record.id,
            record.branch,
            record.sequence,
            offset,
            &record.record_type,
            &record.caused_by,
            &record.linked_to,
        );
        let mut unsaved = self.unsaved.lock();
        unsaved.block.end = end;
        unsaved.block.longest = unsaved.block.longest.max(end - offset);
        if unsaved.path.is_none() {
            return;
        }
        unsaved.block.timestamp = record.timestamp.0;
        unsaved.block.rows.push(Row {
            id: record.id,
            branch: record.branch,
            sequence: record.sequence,
            offset,
            record_type: record.record_type.clone(),
            caused_by: record.caused_by.clone(),
            linked_to: record.linked_to.clone(),
        });
    }

    /// Where the indexed part of the log ends.
    pub(crate) fn log_end(&self) -> u64 {
        self.unsaved.lock().block.end
    }

    /// How much of `records.idx` holds saved rows.
    pub(crate) fn saved_len(&self) -> u64 {
        self.unsaved.lock().file_len
    }

    /// Length of the longest record.
    pub(crate) fn longest(&self) -> u64 {
        self.unsaved.lock().block.longest
    }

    /// Highest record ID, 0 for an empty log.
    pub(crate) fn max_id(&self) -> u64 {
        self.id_to_offset.read().keys().map(|id| id.0).max().unwrap_or(0)
    }

    /// Highest sequence of each branch.
    pub(crate) fn max_sequences(&self) -> HashMap<BranchId, Sequence> {
        // In ascending order, so a branch's last sequence is the one kept.
        self.entries.read().keys().copied().collect()
    }

    /// Offsets of a type's records after `offset`, in log order.
    pub(crate) fn offsets_of_type_after(&self, record_type: &str, offset: Option<u64>) -> Vec<u64> {
        let type_index = self.type_index.read();
        let id_to_offset = self.id_to_offset.read();
        let ids = type_index.get(record_type).into_iter().flatten().rev();
        let mut offsets: Vec<u64> =
            ids.map(|id| id_to_offset[id]).take_while(|at| offset.is_none_or(|offset| *at > offset)).collect();
        offsets.reverse();
        offsets
    }

    /// Add an entry to the index.
    ///
    /// Within a record type, IDs must be added in ascending order, as every
    /// store path does (see `type_index`), since `get_by_type` returns them in
    /// the order added. A debug build asserts it.
    pub fn add(
        &self,
        id: RecordId,
        branch: BranchId,
        sequence: Sequence,
        offset: u64,
        record_type: &str,
        caused_by: &[RecordId],
        linked_to: &[RecordId],
    ) {
        self.entries.write().insert((branch, sequence), offset);
        self.id_to_offset.write().insert(id, offset);

        {
            let mut type_index = self.type_index.write();
            let ids = type_index.entry(record_type.to_string()).or_default();
            debug_assert!(
                ids.last().is_none_or(|last| last.0 < id.0),
                "type {record_type:?}: record {} added after {}, out of ascending order",
                id.0,
                ids.last().map_or(0, |last| last.0),
            );
            ids.push(id);
        }

        for &cause in caused_by {
            self.caused_by_index
                .write()
                .entry(cause)
                .or_default()
                .push(id);
        }

        for &link in linked_to {
            self.linked_to_index
                .write()
                .entry(link)
                .or_default()
                .push(id);
        }
    }

    /// Get offset for a sequence on a branch.
    pub fn get_offset(&self, branch: BranchId, sequence: Sequence) -> Option<u64> {
        self.entries.read().get(&(branch, sequence)).copied()
    }

    /// Get offset for a record ID.
    pub fn get_offset_by_id(&self, id: RecordId) -> Option<u64> {
        self.id_to_offset.read().get(&id).copied()
    }

    /// The offsets of several record IDs, in the order given, `None` for an
    /// ID with no record. One lookup of the ID map for them all.
    pub fn get_offsets_by_id(&self, ids: &[RecordId]) -> Vec<Option<u64>> {
        let id_to_offset = self.id_to_offset.read();
        ids.iter().map(|id| id_to_offset.get(id).copied()).collect()
    }

    /// Get all record IDs of a given type, in ascending ID order (see
    /// `type_index`).
    pub fn get_by_type(&self, record_type: &str) -> Vec<RecordId> {
        self.type_index
            .read()
            .get(record_type)
            .cloned()
            .unwrap_or_default()
    }

    /// Get records that have `id` in their caused_by.
    pub fn get_caused_by(&self, id: RecordId) -> Vec<RecordId> {
        self.caused_by_index
            .read()
            .get(&id)
            .cloned()
            .unwrap_or_default()
    }

    /// Get records that have `id` in their linked_to.
    pub fn get_linked_to(&self, id: RecordId) -> Vec<RecordId> {
        self.linked_to_index
            .read()
            .get(&id)
            .cloned()
            .unwrap_or_default()
    }

    /// Rebuild causation indexes for a record (used when reopening store).
    pub fn rebuild_causation_for(&self, id: RecordId, caused_by: &[RecordId], linked_to: &[RecordId]) {
        for &cause in caused_by {
            self.caused_by_index
                .write()
                .entry(cause)
                .or_default()
                .push(id);
        }

        for &link in linked_to {
            self.linked_to_index
                .write()
                .entry(link)
                .or_default()
                .push(id);
        }
    }

    /// Get the highest sequence for a branch.
    pub fn max_sequence(&self, branch: BranchId) -> Option<Sequence> {
        let entries = self.entries.read();
        // With BTreeMap, we can efficiently find the max by ranging to the end
        let end_key = (branch, Sequence(u64::MAX));
        entries
            .range(..=end_key)
            .rev()
            .find(|((b, _), _)| *b == branch)
            .map(|((_, s), _)| *s)
    }

    /// Query records in a sequence range with efficient O(log n + k) lookup.
    ///
    /// Returns offsets for records on `branch` with sequences in [from, to].
    /// If `reverse` is true, returns offsets in descending sequence order.
    /// `limit` caps the number of results.
    pub fn query_range(
        &self,
        branch: BranchId,
        from: Option<Sequence>,
        to: Option<Sequence>,
        limit: usize,
        reverse: bool,
    ) -> Vec<(Sequence, u64)> {
        let entries = self.entries.read();

        let start = (branch, from.unwrap_or(Sequence(0)));
        let end = (branch, to.unwrap_or(Sequence(u64::MAX)));

        if reverse {
            // Iterate backwards from `end` to `start`
            entries
                .range(start..=end)
                .rev()
                .filter(|((b, _), _)| *b == branch)
                .take(limit)
                .map(|((_, seq), offset)| (*seq, *offset))
                .collect()
        } else {
            // Iterate forwards from `start` to `end`
            entries
                .range(start..=end)
                .filter(|((b, _), _)| *b == branch)
                .take(limit)
                .map(|((_, seq), offset)| (*seq, *offset))
                .collect()
        }
    }

    /// Get count of records.
    pub fn count(&self) -> usize {
        self.id_to_offset.read().len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{PayloadEncoding, RecordInput, Timestamp};
    use tempfile::TempDir;

    /// The `n`th record of a log whose records are 100 bytes each.
    fn record(n: u64) -> Record {
        Record {
            id: RecordId(n + 1),
            sequence: Sequence(n + 1),
            branch: BranchId(1),
            timestamp: Timestamp(n as i64),
            record_type: "message".into(),
            payload: Vec::new(),
            encoding: PayloadEncoding::Raw,
            caused_by: vec![RecordId(n)],
            linked_to: Vec::new(),
        }
    }

    fn load(path: &Path, records: u64) -> RecordIndex {
        RecordIndex::load(path.into(), records * 100, |at| Ok((record(at / 100), at + 100))).unwrap()
    }

    /// Adds these records and saves a block after every tenth.
    fn add_and_save(index: &RecordIndex, records: std::ops::Range<u64>) {
        for n in records {
            index.add_record(&record(n), n * 100, (n + 1) * 100);
            if n % 10 == 9 {
                index.save(0);
            }
        }
    }

    #[test]
    fn a_damaged_or_cut_file_gives_the_blocks_before_the_damage() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("records.idx");
        let index = load(&path, 30);
        let ends = [10, 20, 30].map(|end| {
            add_and_save(&index, end - 10..end);
            std::fs::metadata(&path).unwrap().len() as usize
        });
        let whole = std::fs::read(&path).unwrap();

        for at in 0..whole.len() {
            let good = ends.iter().filter(|end| **end <= at).count();
            let mut flipped = whole.clone();
            flipped[at] ^= 0x10;
            for bytes in [&flipped[..], &whole[..at]] {
                std::fs::write(&path, bytes).unwrap();
                assert_eq!(load(&path, 30).count(), good * 10, "byte {at}");
            }
        }

        // The next save writes over what the damage left.
        std::fs::write(&path, &whole[..whole.len() - 1]).unwrap();
        add_and_save(&load(&path, 30), 20..30);
        assert_eq!(std::fs::read(&path).unwrap(), whole);
        let index = load(&path, 30);
        assert_eq!((index.count(), index.log_end(), index.max_id()), (30, 3000, 30));
        assert_eq!(index.get_caused_by(RecordId(7)), [RecordId(8)]);
        assert_eq!(index.offsets_of_type_after("message", Some(2700)), [2800, 2900]);
    }

    #[test]
    fn a_block_that_does_not_go_on_from_the_one_before_is_not_used() {
        let changes: [fn(&mut Block); 8] = [
            |block| block.rows.clear(),
            |block| block.rows[0].offset += 1,
            |block| block.rows[1].offset = 0,
            |block| block.rows[2].offset = u64::MAX,
            |block| block.rows[1].id = RecordId(9),
            |block| block.rows[0].id = RecordId(10),
            |block| block.longest -= 1,
            |block| block.longest += 1,
        ];
        for (n, change) in changes.into_iter().enumerate() {
            let dir = TempDir::new().unwrap();
            let path = dir.path().join("records.idx");
            let index = load(&path, 30);
            add_and_save(&index, 0..10);
            add_and_save(&index, 10..13);
            let mut unsaved = index.unsaved.lock();
            change(&mut unsaved.block);
            RecordIndex::write_block(&path, unsaved.file_len, &unsaved.block).unwrap();
            assert_eq!(load(&path, 30).log_end(), 1000, "change {n}");
        }
    }

    #[test]
    fn the_longest_record_of_an_older_block_still_counts() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("records.idx");
        let add_and_save = |index: &RecordIndex, n: u64, end: u64| {
            index.add_record(&record(n), n * 100, end);
            index.save(0);
        };
        let index = load(&path, 12);
        add_and_save(&index, 0, 1000);
        add_and_save(&index, 10, 1100);
        add_and_save(&load(&path, 12), 11, 1200);
        let index = load(&path, 12);
        assert_eq!((index.count(), index.longest()), (3, 1000));
    }

    // As on a full disk, where each retry would take longer than the last.
    #[test]
    fn after_a_failed_save_the_index_works_and_is_not_saved_again() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("records.idx");
        let index = load(&path, 30);
        add_and_save(&index, 0..10);
        let saved = std::fs::read(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
        add_and_save(&index, 10..20);

        std::fs::remove_dir(&path).unwrap();
        std::fs::write(&path, &saved).unwrap();
        add_and_save(&index, 20..30);
        assert_eq!((index.count(), index.log_end()), (30, 3000));
        assert_eq!(std::fs::read(&path).unwrap(), saved);
        assert_eq!(load(&path, 30).log_end(), 1000);
    }

    #[test]
    fn an_index_of_another_log_is_not_used() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("records.idx");
        add_and_save(&load(&path, 30), 0..30);

        // An older copy of the log lacks what the last block covers.
        assert_eq!(load(&path, 25).count(), 20);

        let another = |at: u64| Ok((Record { timestamp: Timestamp(-1), ..record(at / 100) }, at + 100));
        assert_eq!(RecordIndex::load(path.clone(), 3000, another).unwrap().count(), 0);
        let unreadable = |_| Err(StoreError::InvalidFormat("no record".into()));
        assert_eq!(RecordIndex::load(path, 3000, unreadable).unwrap().count(), 0);
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "out of ascending order")]
    fn adding_a_type_out_of_ascending_order_panics_in_a_debug_build() {
        let dir = TempDir::new().unwrap();
        let index = RecordIndex::new(dir.path().join("index.bin")).unwrap();
        let branch = BranchId(1);
        index.add(RecordId(2), branch, Sequence(1), 0, "message", &[], &[]);
        index.add(RecordId(1), branch, Sequence(2), 100, "message", &[], &[]);
    }

    #[test]
    fn test_add_and_lookup() {
        let dir = TempDir::new().unwrap();
        let index = RecordIndex::new(dir.path().join("index.bin")).unwrap();

        let id = RecordId(1);
        let branch = BranchId(1);
        let seq = Sequence(1);

        index.add(id, branch, seq, 0, "test", &[], &[]);

        assert_eq!(index.get_offset(branch, seq), Some(0));
        assert_eq!(index.get_offset_by_id(id), Some(0));
    }

    #[test]
    fn test_type_index() {
        let dir = TempDir::new().unwrap();
        let index = RecordIndex::new(dir.path().join("index.bin")).unwrap();

        let branch = BranchId(1);

        index.add(RecordId(1), branch, Sequence(1), 0, "message", &[], &[]);
        index.add(RecordId(2), branch, Sequence(2), 100, "message", &[], &[]);
        index.add(RecordId(3), branch, Sequence(3), 200, "code", &[], &[]);

        let messages = index.get_by_type("message");
        assert_eq!(messages.len(), 2);

        let code = index.get_by_type("code");
        assert_eq!(code.len(), 1);
    }

    #[test]
    fn test_caused_by_index() {
        let dir = TempDir::new().unwrap();
        let index = RecordIndex::new(dir.path().join("index.bin")).unwrap();

        let branch = BranchId(1);
        let cause = RecordId(1);

        index.add(cause, branch, Sequence(1), 0, "cause", &[], &[]);
        index.add(
            RecordId(2),
            branch,
            Sequence(2),
            100,
            "effect",
            &[cause],
            &[],
        );
        index.add(
            RecordId(3),
            branch,
            Sequence(3),
            200,
            "effect",
            &[cause],
            &[],
        );

        let effects = index.get_caused_by(cause);
        assert_eq!(effects.len(), 2);
    }

    #[test]
    fn test_rebuild_from_log() {
        let dir = TempDir::new().unwrap();
        let log_path = dir.path().join("records.log");
        let index_path = dir.path().join("index.bin");

        // Create log with some records
        let log = RecordLog::open(&log_path).unwrap();
        let branch = BranchId(1);

        log.append(
            RecordInput::raw("message", b"hello".to_vec()),
            branch,
            Sequence(1),
        )
        .unwrap();
        log.append(
            RecordInput::raw("message", b"world".to_vec()),
            branch,
            Sequence(2),
        )
        .unwrap();
        log.append(
            RecordInput::raw("code", b"fn main() {}".to_vec()),
            branch,
            Sequence(3),
        )
        .unwrap();

        // Rebuild index from log
        let index = RecordIndex::rebuild_from_log(&index_path, &log).unwrap();

        // Verify all records are indexed
        assert_eq!(index.count(), 3);
        assert_eq!(index.get_by_type("message").len(), 2);
        assert_eq!(index.get_by_type("code").len(), 1);

        // Verify sequence lookups work
        assert!(index.get_offset(branch, Sequence(1)).is_some());
        assert!(index.get_offset(branch, Sequence(2)).is_some());
        assert!(index.get_offset(branch, Sequence(3)).is_some());
    }

    #[test]
    fn test_rebuild_from_empty_log() {
        let dir = TempDir::new().unwrap();
        let log_path = dir.path().join("records.log");
        let index_path = dir.path().join("index.bin");

        let log = RecordLog::open(&log_path).unwrap();
        let index = RecordIndex::rebuild_from_log(&index_path, &log).unwrap();

        assert_eq!(index.count(), 0);
    }

    #[test]
    fn test_query_range_forward() {
        let dir = TempDir::new().unwrap();
        let index = RecordIndex::new(dir.path().join("index.bin")).unwrap();
        let branch = BranchId(1);

        // Add records with sequences 1-10
        for i in 1..=10u64 {
            index.add(RecordId(i), branch, Sequence(i), i * 100, "test", &[], &[]);
        }

        // Query range [3, 7] forward
        let results = index.query_range(branch, Some(Sequence(3)), Some(Sequence(7)), 100, false);
        assert_eq!(results.len(), 5);
        assert_eq!(results[0].0, Sequence(3)); // First result is seq 3
        assert_eq!(results[4].0, Sequence(7)); // Last result is seq 7
    }

    #[test]
    fn test_query_range_reverse() {
        let dir = TempDir::new().unwrap();
        let index = RecordIndex::new(dir.path().join("index.bin")).unwrap();
        let branch = BranchId(1);

        // Add records with sequences 1-10
        for i in 1..=10u64 {
            index.add(RecordId(i), branch, Sequence(i), i * 100, "test", &[], &[]);
        }

        // Query range [3, 7] reverse
        let results = index.query_range(branch, Some(Sequence(3)), Some(Sequence(7)), 100, true);
        assert_eq!(results.len(), 5);
        assert_eq!(results[0].0, Sequence(7)); // First result is seq 7 (highest)
        assert_eq!(results[4].0, Sequence(3)); // Last result is seq 3 (lowest)
    }

    #[test]
    fn test_query_range_with_limit() {
        let dir = TempDir::new().unwrap();
        let index = RecordIndex::new(dir.path().join("index.bin")).unwrap();
        let branch = BranchId(1);

        // Add records with sequences 1-100
        for i in 1..=100u64 {
            index.add(RecordId(i), branch, Sequence(i), i * 100, "test", &[], &[]);
        }

        // Query all with limit 10, forward
        let results = index.query_range(branch, None, None, 10, false);
        assert_eq!(results.len(), 10);
        assert_eq!(results[0].0, Sequence(1)); // Starts at seq 1

        // Query all with limit 10, reverse
        let results = index.query_range(branch, None, None, 10, true);
        assert_eq!(results.len(), 10);
        assert_eq!(results[0].0, Sequence(100)); // Starts at seq 100 (newest)
    }

    #[test]
    fn test_query_range_open_ended() {
        let dir = TempDir::new().unwrap();
        let index = RecordIndex::new(dir.path().join("index.bin")).unwrap();
        let branch = BranchId(1);

        // Add records with sequences 1-10
        for i in 1..=10u64 {
            index.add(RecordId(i), branch, Sequence(i), i * 100, "test", &[], &[]);
        }

        // Query from seq 5 to end
        let results = index.query_range(branch, Some(Sequence(5)), None, 100, false);
        assert_eq!(results.len(), 6); // 5,6,7,8,9,10
        assert_eq!(results[0].0, Sequence(5));

        // Query from beginning to seq 5
        let results = index.query_range(branch, None, Some(Sequence(5)), 100, false);
        assert_eq!(results.len(), 5); // 1,2,3,4,5
        assert_eq!(results[4].0, Sequence(5));
    }
}
