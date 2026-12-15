- A field index no longer keeps a copy of its values in `state-indexes.bin`.
  That file now names the registered fields only, and a sync writes it only
  after a registration changes. Before, each append to an indexed list made
  the next sync write every value of every index again.
- `registerStateFieldIndex()` reads nothing. The first query of a field reads
  the list, and a later one reads only the parts that writes changed since.
  Branches share the values of the parts of a list they share.
- A query after a reopen works without a new registration, also where the
  last close lost the end of a sync. A list that holds an item that isn't JSON
  still gives `null`, and registering a field on it no longer throws.
- Stores open both ways: this release reads the registrations in an older
  file, and an older release reads this one's file. It drops the entries of
  the states that hold a value and builds those indexes when they are next
  registered.
