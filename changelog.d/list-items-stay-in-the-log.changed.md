- Reading an append-log state no longer keeps its value in memory. For each
  item the store keeps where the log holds it, about 24 bytes, and reads the
  item when it is asked for. Before, a list that was read whole and by item
  was held twice. Items written since the list was read stay in memory, as do
  items that the log spells in another way than the value does.
- A cold read of a list decodes one item at a time, not the whole value.
- The cache of whole state values holds at most 64 MiB. A larger value that
  isn't a list, or a list replaced whole, is read from the log each time.
- An item whose bytes in the log changed after the list was read gives
  `ChecksumMismatch`.
