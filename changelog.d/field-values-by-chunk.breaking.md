- **Rust callers of field queries:** `Store::query_state_index_range`,
  `query_state_index_eq` and `get_state_index_value_counts`, their `_on`
  forms, and the `StateManager` methods behind them return
  `Result<Option<_>>`, since a query can now read the log.
  `FieldIndexManager` is no longer exported.
- **Node callers of field queries:** the three queries throw where the log
  can't be read, and `queryStateIndexRange()` throws for a NaN bound.
  `registerStateFieldIndex()` no longer throws for a state that isn't a list
  of JSON items. The queries return `null` for one, and registering the field
  again doesn't change that.
