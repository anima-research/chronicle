- `sync()` rewrites `state.bin` and `state-indexes.bin` only when the log has
  grown by their size, once they pass 1 MiB together. Until then an open
  replays the log. `close()` and the new `Store::checkpoint()` always save.
  After a crash, don't open the store with a release before 0.5.0.
