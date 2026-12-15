- A sync leaves `state.bin` and `state-indexes.bin` as they are, once they
  reach 1 MiB together, until the log has grown by their size (at most 64 MiB)
  or by 10,000 state updates since their last save. It used to rewrite both in
  full after any state update. The log that every sync flushes holds those
  updates, and an open after a crash replays them, as it already did for
  updates after the last sync. `close()`, dropping the store, a metadata call
  and a new field index still save both files. `Store::checkpoint()` in Rust
  saves them on request.
  - **On-disk format:** unchanged. A store that wasn't closed needs release
    0.5.0 or later to open it, since earlier ones don't replay.
