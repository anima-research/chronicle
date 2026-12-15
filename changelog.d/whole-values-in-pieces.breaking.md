- **On-disk format:** a whole value (`setState`, `setStateJson`, or a full
  snapshot of any strategy) of 4 KiB or more that shares most of its bytes
  with the state's last whole value is stored in pieces: the bytes that
  changed, and where in `records.log` the others are. A caller that sets a
  large table for each small change to it now grows the log by the changes,
  not by the table. Reads, history and branches give the same bytes as before.
  Existing stores open unchanged and keep the records they have.
  The first value in pieces makes the `MANIFEST` name a new format feature, so
  earlier releases then refuse to open the store: copy a store before its first
  open with this release if you may need to go back. `compact-set-states.py`
  refuses such a store too, so run it before the upgrade.
