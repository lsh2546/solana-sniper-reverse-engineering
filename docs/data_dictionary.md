# Data dictionary

## `5brv79e_activity.parquet`

Validated: 87,007 rows, one row per wallet activity.

| Column | Type | Meaning / handling |
|---|---|---|
| `wallet` | string | Target wallet |
| `chain` | string | Chain code (`sol`) |
| `timestamp` | int64 | Unix seconds; canonical event time |
| `event_type` | string | `buy`, `sell`, `burn`, or `launch` |
| `tx_hash` | string | Transaction signature; 87,006 unique |
| `launchpad` | string | Normalized launchpad identifier |
| `launchpad_platform` | string | Display name |
| `is_open_or_close` | int64 | Position boundary flag; interpret with `event_type` |
| `from_address`, `to_address` | string | Transfer endpoints when available |
| `token_address` | string | Mint address; token-level join key |
| `token_symbol`, `token_logo` | string | Display metadata |
| `token_total_supply` | string | Decimal encoded as string |
| `token_amount` | string | Base token amount; cast with `try_cast` |
| `quote_address` | string | Quote mint |
| `quote_amount` | string | Quote amount, primarily WSOL |
| `quote_token_*` | mixed | Quote-token metadata |
| `price`, `price_usd` | string | Observed event price; outcome/accounting only |
| `cost_usd`, `buy_cost_usd` | string | Event valuation; accounting only |
| `gas_native`, `gas_usd` | string | Inclusive network fee; observed values include priority/tip components |
| `dex_native`, `dex_usd` | string | DEX fee/amount reported by source |
| `priority_fee`, `tip_fee` | string | Components of `gas_native`; do not add twice |

## `5brv79e_activity_txs_index.parquet`

Validated: 87,006 rows.

| Column | Type | Meaning |
|---|---|---|
| `tx_hash` | string | Join key to activity and JSONL |
| `line_number` | int64 | 1-based JSONL row |
| `blockTime` | int64 | Unix seconds |
| `blockSlot` | int64 | Solana slot |

## `5brv79e_activity_txs.jsonl.gz`

Validated: 87,006 valid JSON rows, zero parse failures. Top-level fields are
`blockTime`, `meta`, `slot`, `transaction`, `transactionIndex`, and `version`.
This file is streamed line-by-line; random access uses the index.

## `bought_deploy_txs_index.parquet`

Validated: 15,927 rows. Columns are `tx_hash`, `line_number`, `blockTime`,
`blockSlot`, `token_address`, `tx_signer`, and `creator_address`.
`line_number` is 1-based. `creator_address` may be null.

## `bought_deploy_txs.jsonl.gz`

Validated: 15,927 valid JSON rows and zero parse failures. Top-level fields match
the wallet JSONL: `blockTime`, `meta`, `slot`, `transaction`,
`transactionIndex`, and `version`.

The streaming deployment parser decoded name/symbol/URI for 15,906 of 15,927
rows. Positive-class medians: fee 0.00015731 SOL, 200,473 compute units,
289,410-unit compute limit, 3.0397 SOL signer balance delta, 1,000,000-lamport
outer system transfer, name length 12, and symbol length 5.

## `bought_deployers_activity.parquet`

Validated: 4,912,125 rows in 309 row groups. Its 33-column schema is identical
to `5brv79e_activity.parquet`; `wallet` is the deployer address. The file is
scanned by row group and never loaded wholesale.

## June remote schemas

Schemas were read from Parquet footers via HTTP Range without downloading the
large bodies.

- `pumpfun_trades.parquet`: keys include `token_address`, `block_slot`,
  `tx_index`, `event_index`, `tx_hash`, `block_time`, `user_address`, `side`,
  `price_usd`, `price_sol`, `amount_sol`, `base_amount`, and deployment slot,
  transaction, signer, and creator columns.
- `mcap_candles.parquet`: `token_address`, resolution/deploy/candle timestamps,
  OHLC market cap, volume, and amount.
- `jito_bundles.parquet`: bundle, slot, UTC timestamp, validator, landed tip,
  landed compute units, and block index.
- `jito_bundle_transactions.parquet`: bundle/slot to transaction signature.
- `jito_bundle_tippers.parquet`: bundle/slot to tipper address.
- `june_slots_index.parquet`: slot, batch filename, line number, block time, and
  full/kept/dropped/failed transaction counts.
