- Reading an append-log state no longer keeps its value in memory. The store
  keeps where the log holds each item, about 24 bytes, and reads an item when
  it is asked for. Items that lie alone in the log, that were written since, or
  that the log spells another way than the value, stay in memory.
- An item whose bytes in the log changed after the list was read gives
  `ChecksumMismatch`.
