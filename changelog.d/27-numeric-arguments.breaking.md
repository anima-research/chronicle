- **Node callers that pass a negative, fractional or non-finite limit, offset,
  count, index or sequence:** in `query`, `getStateSlice`, `getStateTail`,
  `redactStateItems`, `queryStateIndexRange` and `queryStateIndexEq`, each
  limit, offset, count, index and sequence must now be a whole number of zero
  or more. Otherwise the call throws `InvalidOperation`, naming the argument,
  and does nothing (#27). Before, `query({ limit: -1 })` aborted the Node
  process, and elsewhere the number wrapped, was cut to a whole one or read as
  0: `getStateTail('log', -1)` and `getStateSlice('log', 0, -1)` returned every
  item, and `redactStateItems('log', 0, -1)` removed every item.
  `getStateItemJson` and `getStateItemsJson` refuse an index that isn't whole,
  including `NaN` and `Infinity`.
  - **Migration:** a caller that passed -1 for "all" passes a large number such
    as `Number.MAX_SAFE_INTEGER`, or leaves out an optional argument whose
    default suits it. `query` without a `limit` returns at most 10,000 records.
  - **Unchanged:** a limit larger than what there is returns all of it,
    `getStateItemJson` and `getStateItemsJson` still answer `null` for a
    negative whole index, and the type declarations and the store format are
    the same, so existing stores open as before.
