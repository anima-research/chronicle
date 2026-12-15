- Once `state.bin` and `state-indexes.bin` pass 1 MiB together, `sync()`
  saves the metadata files only when the log has grown by their size since the
  last save. Before, a sync after any state write rewrote them whole. `sync()`
  still flushes the log each time, and the next open replays the state changes
  the files lack, as it did after a crash between syncs. A field index
  registered since the last save is lost in a crash even after a `sync()`, and
  its caller registers it again. `close()` always saves, as does
  `Store::checkpoint()`, which is new. After a crash, open the store with
  0.5.0 or later: earlier releases don't replay.
