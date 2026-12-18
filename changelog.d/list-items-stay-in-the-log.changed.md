- Reading an append-log state no longer keeps its value in memory. The store
  keeps where the log holds each item, about 24 bytes, and reads an item when
  it is asked for. Items that lie alone in the log, that were written since, or
  that the log spells another way than the value, stay in memory. So does all
  of a list with a record from before 0.3.0, or a `Delta`, at or after its last
  full snapshot, until `compactState` writes it a new one.
- Each full snapshot the store writes of a list, by its schedule or by
  `compactState`, reads the whole list from the log. So does the first append,
  edit or redaction after a list was read whose newest record is a full
  snapshot or a `Set`.
- An item whose bytes in the log changed after the list was read gives
  `ChecksumMismatch`.
