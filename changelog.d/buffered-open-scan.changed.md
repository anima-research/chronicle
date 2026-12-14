- Opening a store reads `records.log` through a 4 MiB buffer in both of its
  whole-log passes (the validation scan and the record index rebuild),
  instead of a seek and a dozen small reads per record. Validation is
  unchanged: every record's framing and checksum are still checked.
