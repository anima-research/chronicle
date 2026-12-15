- `getStateJson`, `getStateJsonAt`, `getStateItemJson` and `getStateItemsJson`
  parse with the JavaScript engine's own `JSON.parse` instead of building a
  native value tree and then each field with its own call. A long array is
  parsed about 4 MiB at a time, so the read holds no second form of the whole
  state beside the result.
- An integer past 2^53 now reads as the nearest number, as `JSON.parse` gives
  it. It was a `BigInt`.
