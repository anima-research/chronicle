- `sync()` rewrites `state.bin` and `state-indexes.bin` only when the log has
  grown by their size, or by 10,000 state updates, once the two pass 1 MiB
  together. Until then an open replays the log. `branches.bin` is still saved
  by every `sync()`. It then also names the newest state change that
  `state.bin` lacks, so an open still refuses if the log has lost it. Earlier
  releases ignore that name. `close()` always saves, as does the new
  `Store::checkpoint()` in Rust. After a crash, don't open the store with a
  release before 0.5.0.
