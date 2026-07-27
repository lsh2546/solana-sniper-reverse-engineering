# Temporal leakage policy

`t_decision` is the deployment transaction time/slot. Historical state is
defined as records satisfying:

```sql
history.block_time < deployment.block_time
OR (
  history.block_time = deployment.block_time
  AND history.block_slot < deployment.block_slot
)
```

For deterministic same-slot ordering, transaction index is required and the
history predicate becomes lexicographic on
`(block_slot, transaction_index)`. If transaction index is unavailable, same-slot
history is excluded rather than guessed.

The feature builder emits `max_source_time` and asserts
`max_source_time <= t_decision` for every row. Outcome tables are inaccessible
to the feature module and are joined only in the backtest module.

