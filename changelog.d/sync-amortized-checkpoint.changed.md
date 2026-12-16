- `sync()` rewrites `state.bin`, `state-indexes.bin` and `branches.bin` only
  when the log has grown by the size of the first two, or by 10,000 state
  updates, once those two pass 1 MiB together. Until then an open replays the
  log. `close()` always saves, as does the new `Store::checkpoint()` in Rust.
  After a crash, don't open the store with a release before 0.5.0.
