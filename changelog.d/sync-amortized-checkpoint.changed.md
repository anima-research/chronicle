- Once `state.bin` and `state-indexes.bin` pass 1 MiB together, `sync()`
  saves the metadata files only when the log has grown by their size, or by
  64 MiB, since the last save, after a field index was registered, or when one
  of the files is gone or replaced. Before, a sync after any state write
  rewrote them whole. `sync()` still flushes the log each time, and the next
  open replays the state changes the files lack, as it did after a crash
  between syncs. `close()` always saves, as does `Store::checkpoint()`, which
  is new. After a crash, open the store with 0.5.0 or later: earlier releases
  don't replay.
