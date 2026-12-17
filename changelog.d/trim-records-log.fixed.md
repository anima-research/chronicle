- `tools/trim-records-log.py` took a record with a payload over 200 MB, such as
  the full snapshot of a long list, for damage, and with `--apply` it cut off
  that record and everything after it. It also cut off whole records that follow
  a damaged one. It now reads payloads of any size, and where whole records
  follow the damage it changes nothing and exits 1. A second cut no longer
  overwrites what the first one saved, and what is cut off is on the disk before
  the log is shortened. If the log has grown meanwhile, nothing is cut.
