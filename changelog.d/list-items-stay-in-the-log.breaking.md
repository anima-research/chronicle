- **Rust callers of `StateItems`:** `get` returns `Result<Option<Vec<u8>>>`,
  since an item can come from the log. `StateItems::to_json(start, end)`
  replaces `iter`, `range` and indexing. The Node API is unchanged.
