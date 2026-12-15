- `Store::open` and `Store::open_or_create` (`open` and `openOrCreate` in the
  Node API) refuse with `Corruption` a store that has branches besides main and
  has lost its `branches.bin`. They used to open it with main alone and say
  nothing, and the next save made that the store's branch list. The error says
  what to restore, and how to keep main when no copy exists.
