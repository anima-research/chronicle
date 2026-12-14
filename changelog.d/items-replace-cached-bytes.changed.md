- An append-log slot's per-item cache no longer sits beside a cached copy of
  the slot's full bytes: when a lookup builds canonical items from a full
  read, the full bytes are dropped from the byte cache, and a later full
  read re-joins the items (as it already did after a write). A large slot
  was held twice in memory.
