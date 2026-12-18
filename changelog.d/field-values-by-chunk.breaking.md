- **Rust callers of field queries:** `Store::query_state_index_range`,
  `query_state_index_eq` and `get_state_index_value_counts`, their `_on`
  forms, and the `StateManager` methods behind them return
  `Result<Option<_>>`, since a query can now read the log.
  `FieldIndexManager` is no longer exported.
- **Node callers of field queries:** the three queries throw where the log
  can't be read.
- **Both:** a range query with a NaN bound is an error. Registering a field no
  longer fails for a state that isn't a list of JSON items. The queries return
  `None` (`null` in Node) for one, and registering the field again doesn't
  change that.
