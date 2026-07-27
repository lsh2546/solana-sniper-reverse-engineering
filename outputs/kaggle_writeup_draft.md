# Zero-Block DNA: Reverse-Engineering a Solana Sniper

![Zero-Block DNA cover](media/cover.png)

Repository:
[lsh2546/solana-sniper-reverse-engineering](https://github.com/lsh2546/solana-sniper-reverse-engineering)

## Objective

We reverse-engineered wallet
`5brv79eFZ2rGprXNvqgVJBkBptkkw8GJX1XydJyZLyAr`, which buys selected pump.fun
tokens near deployment. The task is unusually strict: at `t_decision`, no
post-launch price or market-cap history exists. A useful model must therefore
learn from the creator's prior on-chain history and fields already visible in
the deployment transaction.

The completed dataset contains 15,927 selected deployments and 5,060,494
non-selected deployments. The negative creator history contains 177,398,788
rows. We process it with Parquet scans and bounded-memory DuckDB queries rather
than loading it into pandas.

## Part 1: observed bot behavior

The wallet activity dataset contains 87,007 rows and 87,006 unique
transactions from 12 March through 30 June 2026. It bought 16,163 unique tokens
across the observed launchpads; 15,927 match the supplied pump.fun deployment
index.

The median gross entry is 2.4691 SOL and the mean is 9.3426 SOL, showing a
strong right tail. The median deployment-to-entry delay is zero seconds and
zero slots; 79.63% of matched entries occur in the deployment slot. Median
holding time is six seconds, while 96.58% of bought tokens have multiple sell
transactions. The target is therefore best described as a same-block selector
with rapid, frequently partial exits.

These behavioral statistics describe the target wallet. They are not used as
admission features for newly deployed tokens.

![Entry-size distribution](media/entry_size_distribution.png)
![Holding-time distribution](media/hold_time_distribution.png)
![Entry-latency distribution](media/latency_distribution.png)
![Observed P&L distribution](media/pnl_distribution.png)
![Observed equity and drawdown](media/equity_drawdown.png)

## Leakage-safe data architecture

The decision boundary is enforced mechanically. Every model row stores both
`t_decision` and `max_source_time`; the pipeline fails if
`max_source_time >= t_decision`. The final matrix contains 5,076,421 unique
deployments and the temporal audit found zero violations.

Raw deployment JSONL is decoded in 10,000-row batches and written to ZSTD
Parquet. The negative parser produced 5,059,880 rows. Parquet metadata verified
5,060,494 negative index rows and 177,398,788 negative activity rows. Extracted
files were byte-compared with their local TAR members and matched exactly:

- JSONL SHA-256:
  `da05d8d402fb410c368d9c09fb579053ec46ba0e48ab4d659f534996368ba6ea`
- index SHA-256:
  `cdd7844e244079e48189a37a3a7a7cd5c35b63ec51bc6a89b2cb7be6c189f683`
- activity SHA-256:
  `04f06dc498a544e2a4c9c04f0f3423e1c76197191f41af70883322c340d3db61`

Creator activity is canonicalized with negative-history precedence and
positive-only wallets added by an anti-join. This prevents histories for
creators appearing in both classes from being counted twice without requiring
a 182-million-row hash aggregation. Ordered prefix features are then computed
per wallet. An ASOF join attaches only the latest creator state strictly before
deployment.

## Features

The model uses eight pre-decision feature families:

1. creator experience: prior deploys and prior activities;
2. recency: wallet age, inactivity, and inter-deployment time;
3. behavior: historical buy, sell, launch, volume, and gas totals;
4. deployment economics: signer balance delta and token allocation;
5. transaction construction: fees, compute budget, and instruction counts;
6. metadata: name and symbol lengths plus URI form;
7. timing: weekday and cyclic hour encoding;
8. bundle fields when Jito mappings are available.

The deployment parser recovered embedded metadata for 15,906 of 15,927
positive deployments (99.87%). Selected-token descriptive medians include a
0.00015731 SOL fee, 200,473 compute units, a 289,410 compute-unit limit, and a
3.0397 SOL signer balance change. These statistics alone do not establish
preference; the negative comparison and out-of-time model do.

Future price, future market cap, later creator behavior, realized P&L, and the
target label are forbidden by the feature contract. The trade and market-cap
tables are opened only after scores and entry decisions are frozen.

## Chronological modeling

We train LightGBM and XGBoost with all positives and a deterministic 10% hash
sample of training negatives. Class weights correct for negative sampling.
Validation and test sets are never downsampled.

The split is chronological:

- training through 14 June;
- validation from 15–21 June;
- final test from 22–30 June.

The classification threshold is selected once on validation by maximum F1 and
then frozen. Accuracy is deliberately omitted because rejecting every token
would exceed 99% accuracy.

### Final out-of-time metrics

| Model | PR-AUC | Precision | Recall | F1 |
|---|---:|---:|---:|---:|
| LightGBM | 0.09443 | 0.12839 | **0.33489** | 0.18562 |
| XGBoost | **0.10054** | **0.14515** | 0.27350 | **0.18966** |

The test prevalence is 0.494%. XGBoost improves PR-AUC by roughly 20 times over
the prevalence baseline, although absolute precision remains modest. This is a
ranking model for an extremely rare decision, not a perfect clone.

### Interpretation

The XGBoost mean-absolute SHAP top ten are:

| Rank | Feature | Mean \|SHAP\| |
|---:|---|---:|
| 1 | creator_interdeploy_s | 1.2613 |
| 2 | inner_instruction_count | 0.9207 |
| 3 | compute_unit_limit | 0.6849 |
| 4 | creator_wallet_age_s | 0.6397 |
| 5 | creator_prior_launch_count | 0.6253 |
| 6 | creator_prior_volume_sol | 0.6222 |
| 7 | signer_token_amount | 0.6084 |
| 8 | creator_prior_sell_count | 0.4422 |
| 9 | compute_unit_price_micro_lamports | 0.4253 |
| 10 | signer_balance_delta_sol | 0.4051 |

Gain importance independently ranks creator inter-deployment time first,
followed by inner-instruction count, IPFS/HTTPS URI flags, signer token amount,
creator inactivity, compute-unit limit, prior launches, instruction count, and
outer system-transfer value.

The agreement between SHAP and gain supports a compact reconstruction:
creator cadence and maturity are primary gates, while transaction construction,
compute-budget choices, developer allocation, and metadata form provide a
deployment fingerprint. This is stronger evidence than positive-only
descriptive statistics because it is measured against five million rejected
deployments and evaluated out of time.

![XGBoost SHAP summary](model/xgboost/shap_summary.png)
![XGBoost gain importance](model/xgboost/feature_importance.png)
![Out-of-time precision-recall curve](model/xgboost/precision_recall_curve.png)

## Frozen-entry backtest

XGBoost selected 2,425 test-period tokens. Entries are frozen before the
133,978,933-row trade table is opened. Each scenario uses a 1 SOL position, a
0.0003 SOL priority fee, a 0.0002 SOL tip, and a 60-second exit horizon.
Slippage rises from 1% at zero delay to 3% at two slots.

| Delay | Trades | Mean ROI | Hit rate | P&L (SOL) | Max drawdown (SOL) |
|---:|---:|---:|---:|---:|---:|
| 0 slots | 2,425 | **0.556%** | 31.63% | **12.282** | 95.094 |
| 1 slot | 2,423 | -3.077% | 28.93% | -75.760 | 143.510 |
| 2 slots | 2,422 | -4.358% | 28.03% | -106.758 | 168.677 |

The headline is execution fragility. The frozen strategy is slightly
profitable only at zero-slot latency and becomes decisively negative after one
slot. Median ROI is negative in every scenario, and drawdown is large relative
to total return.

The target bot bought 1,287 tokens in the test interval. The replica overlaps
352, giving bot-selection precision of 14.52% and recall of 27.35%. Under the
same fixed-horizon execution assumptions, the bot set has mean ROI of -2.07%
at zero delay and -4.21% at one slot. This does not estimate the bot's actual
realized P&L—its real partial-exit policy differs—but it provides a controlled
selection comparison.

## Conclusion

The model recovers a meaningful fraction of the bot's choices using only
deployment-time information, with zero detected temporal leakage. The most
consistent signature combines creator cadence, creator history, compute-budget
and instruction structure, signer allocation, and metadata form.

The replica is not production-ready as a latency-tolerant strategy. Its
positive zero-slot result disappears after one slot, which is precisely why
slot-aware evaluation matters. The reproducible contribution is therefore both
the inferred selection rule and the evidence that copying the rule without the
same execution position is insufficient.
