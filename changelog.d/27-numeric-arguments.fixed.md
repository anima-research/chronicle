- A very large `limit` or `offset` in `query` no longer aborts the process, and
  `query` returns `[]` where `fromSequence` is past `toSequence`, which aborted
  too (#27). `queryStateIndexRange` and `queryStateIndexEq` read a `limit` or
  `offset` past 32 bits as itself, where 4294967297 was 1.
