- Opening a store no longer reads all of `records.log`, twice. The record
  index is saved in the new file `records.idx` as the log grows, and an open
  reads only the log after it. A store without the file has its log read
  once. A store with under 1 MiB of log and fewer than 8,192 records doesn't
  get the file. In Rust, `StoreStats::index_size_bytes`, which was always 0, gives the
  file's size.
