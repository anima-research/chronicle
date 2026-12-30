- A state reads again after `editStateItem`, `appendToState` or `setState`
  stored JSON that escapes half of a surrogate pair (`"\ud800"`, as
  `JSON.stringify` writes one). Such a record made every read that replays it
  throw a `Deserialization` error, for good (#52). Reads now take the escape as
  U+FFFD, which is what the JSON setters store for one in a string value, so a
  store that already holds such a record reads again as it is. The raw writes
  still store the bytes they're given, and records keep their format.
  - The checks of lists' counts that earlier releases saved in `state.bin` are
    dropped, since those releases couldn't count such a list. So the first
    `getStateLen`, edit or batch on each `append_log`, or a point lookup of one,
    reads the list whole once, as it did when the checks were new. An earlier
    release that opens the store afterwards counts its lists again too.
