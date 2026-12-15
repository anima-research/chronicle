- A write no longer copies its value for subscribers when there are none, and a
  full snapshot no longer parses the whole value into memory to count its items.
  A large state write needs less memory and time; what is stored is unchanged.
