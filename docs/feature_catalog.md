# Feature catalog

Every entry feature has an explicit availability rule. `ASOF` history joins use
strict `< t_decision`; deployment-transaction fields use `<= t_decision`.

| Feature | Grain | Availability | Streaming computation | Leakage |
|---|---|---|---|---|
| `deploy_hour_sin/cos` | token | at decision | projection from deployment time | safe |
| `deploy_dow` | token | at decision | projection | safe |
| `creator_prior_deploys` | token | before decision | ordered cumulative count excluding current row | safe |
| `creator_prior_activity_count` | token | before decision | ASOF prefix aggregate | safe |
| `creator_wallet_age_s` | token | before decision | decision minus first prior activity | safe |
| `creator_inactive_s` | token | before decision | decision minus latest prior activity | safe |
| `creator_prior_volume_sol` | token | before decision | ASOF prefix sum | safe |
| `creator_deploys_1h/24h/7d` | token | before decision | bounded range windows | safe |
| `creator_mean_interdeploy_s` | token | before decision | lagged deployment intervals | safe |
| `creator_prior_close_rate` | token | before decision | prefix numerator/denominator | safe |
| `dev_buy_sol` | token | deployment transaction | JSON transaction parser | safe |
| `signer_balance_delta_sol` | token | deployment transaction | pre/post lamport delta | safe |
| `signer_token_amount` | token | deployment transaction | signer post-token balance | safe |
| `priority_fee_sol` | token | deployment transaction | JSON transaction parser | safe |
| `compute_unit_limit/price` | token | deployment transaction | compute-budget decode | safe |
| `instruction_count` | token | deployment transaction | JSON projection | safe |
| `compute_units` | token | deployment transaction | JSON transaction parser | safe |
| `jito_bundle_present` | token | deployment block | transaction-to-bundle semi-join | safe if observable by entry |
| `jito_tip_sol` | token | deployment block | bundle/tipper join | safe if observable by entry |
| `name_length/ticker_length` | token | at decision | metadata projection | safe |
| `has_twitter/telegram/website` | token | at decision | metadata null/pattern flags | safe |
| `name_prior_reuse_count` | token | before decision | prefix count by normalized name | safe |
| `ticker_prior_reuse_count` | token | before decision | prefix count by normalized ticker | safe |
| `future_price`, `future_mcap` | token | after decision | outcome table | forbidden as feature |
| `future_creator_behavior` | token | after decision | any untruncated history | forbidden |
| `bot_buy_label` | token | after decision | target label | label only |

## Scalable physical plan

1. Scan Parquet directly with DuckDB `read_parquet`; project only required columns.
2. Normalize activity once into date-partitioned ZSTD Parquet.
3. Build creator prefix-state tables ordered by `(creator, event_time, tx_hash)`.
4. Join each deployment to the latest prefix state strictly before
   `t_decision`.
5. Write token feature shards by deployment month/day.
6. Train from shards using sampled negatives for tuning, then score all rows in
   batches. Metrics are computed over the complete held-out chronological test.
7. Keep outcomes in a physically separate relation and join only after scores
   and entry decisions have been frozen.

The canonical implementation unions positive and negative deployer activities,
deduplicates `(wallet, timestamp, tx_hash, event_type, token_address)`, and only
then computes prefix state. This prevents history loss or double counting when a
deployer appears in both classes.
