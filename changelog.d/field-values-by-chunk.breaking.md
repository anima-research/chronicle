- **Rust callers of field queries:** `Store::query_state_index_range`,
  `query_state_index_eq` and `get_state_index_value_counts`, their `_on`
  forms, and the `StateManager` methods behind them return
  `Result<Option<_>>`, since a query can now read the log.
  `FieldIndexManager` is no longer exported. In the Node API the three
  queries throw where that read fails, and are otherwise unchanged.
