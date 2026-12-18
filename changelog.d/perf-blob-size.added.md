- `getBlobLen(hash)` (Rust: `Store::blob_len`) gives a blob's length without
  reading its content, so a caller that only weighs its blobs, such as
  context-manager counting a history's images at start, doesn't read them all.
  Null for a blob that isn't stored. A damaged length throws, as in `getBlob`;
  damaged content shows only there. The store format is unchanged.
