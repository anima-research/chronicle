- `getStateJson`, `getStateJsonAt`, `getStateItemJson` and `getStateItemsJson`
  read with the JavaScript engine's own `JSON.parse`, which takes less time and
  memory on a large state. An integer past 2^53 now reads as the nearest
  number, as `JSON.parse` gives it. It was a `BigInt`.
