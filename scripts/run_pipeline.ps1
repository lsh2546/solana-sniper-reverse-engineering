param(
    [string]$Config = "configs/local.yaml",
    [string]$DataRoot = "work/data",
    [double]$NegativeKeepRate = 0.1
)

$ErrorActionPreference = "Stop"

python scripts/preflight.py --data-root $DataRoot --stage all
python scripts/validate_data.py --data-root $DataRoot

$artifactRoot = "work/artifacts"
New-Item -ItemType Directory -Path $artifactRoot -Force | Out-Null

python -m sniperbot.deploy_parser `
    --input (Join-Path $DataRoot "bought_deploy_txs.jsonl.gz") `
    --output (Join-Path $artifactRoot "bought_deploy_tx_features.parquet")

python -m sniperbot.deploy_parser `
    --input (Join-Path $DataRoot "not_bought_deploy_txs.jsonl.gz") `
    --output (Join-Path $artifactRoot "not_bought_deploy_tx_features.parquet")

python -m sniperbot.part1 --config $Config
python -m sniperbot.features --config $Config --class-name full
python -m sniperbot.model --config $Config --model lightgbm `
    --negative-keep-rate $NegativeKeepRate
python -m sniperbot.model --config $Config --model xgboost `
    --negative-keep-rate $NegativeKeepRate

$metrics = Get-Content "outputs/model/lightgbm/metrics.json" -Raw |
    ConvertFrom-Json
python -m sniperbot.backtest --config $Config --model lightgbm `
    --threshold $metrics.threshold
