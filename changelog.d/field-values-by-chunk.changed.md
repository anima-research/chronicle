- `state-indexes.bin` names the registered fields only, not their values, so an
  append to an indexed list no longer makes the next sync write them all.
- `registerStateFieldIndex()` reads nothing: the first query of a field reads
  the list. Stores open both ways with older releases, which build their
  indexes again when a field is next registered.
