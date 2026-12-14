- A sync no longer encodes and hashes `state.bin` and `state-indexes.bin`
  when neither changed since the last save. The three locks behind them count
  their write guards, and a checkpoint that saved the same count in a file
  that is still unchanged is skipped before encoding. On a store with large
  field indexes this was most of every sync's cost.
  `Store::checkpoint_encode_count()` reports how many encodes ran.
