- Opening a store no longer reads all of `records.log`, twice. The record
  index is saved in `records.idx` as the log grows, and an open reads only
  the log after that. The first open of a store without the file reads the
  log once and writes it. Damage to an older record no longer refuses the
  open: reading that record fails instead. Delete `records.idx` before an
  open to have the whole log checked.
- **Rust callers:** `RecordLog::max_sequences` is gone, and so are
  `RecordIndex::load` and `save`, which were deprecated and did nothing.
