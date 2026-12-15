- **Rust callers of `StateItems`:** `get` returns `Result<Option<Vec<u8>>>`
  and `iter` yields `Result<Vec<u8>>`, since an item can come from the log.
  `StateItems::to_json(start, end)` replaces `range`, and indexing is gone.
  The Node API is unchanged.
