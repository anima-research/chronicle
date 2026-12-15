- A store opens again after a power loss that took a page of the log written
  since the last `sync()` and kept a later one. The open cuts the log at the
  first bad record, as it does for a torn tail, and `recovery()` reports it. It
  used to refuse the store for good with `Corruption`. Damage to what a `sync()`
  saved, or with 100 or more whole records after it, is still refused and
  nothing is cut.
