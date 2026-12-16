- A state write no longer copies its value to make a subscriber event, and a
  full snapshot no longer parses the whole value into memory to count its items.
  A large state write needs less memory; the format is unchanged.
