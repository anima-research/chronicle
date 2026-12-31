- A state reads again after `editStateItem`, `appendToState` or `setState`
  stored JSON that escapes half of a surrogate pair (`"\ud800"`, as
  `JSON.stringify` writes one). Rebuilding a list through such an edit or
  append threw a `Deserialization` error, even after another edit replaced the
  item, and so did the JSON getters on a value set with such an escape (#52).
  A read that decodes the escape now takes it as U+FFFD, which is what the JSON
  setters store for one in a string value, so a store that already holds such a
  record reads again as it is. The raw writes still store the bytes they're
  given, and records keep their format.
  - The checks of lists' counts that 0.8.0 to 0.9.0 saved in `state.bin` are
    dropped, since those releases couldn't count every such list. So the first
    `getStateLen`, edit or batch on each `append_log`, or a point lookup of one,
    reads the list whole once, as it did when the checks were new. Those
    releases drop this one's checks too, and count their lists again.
