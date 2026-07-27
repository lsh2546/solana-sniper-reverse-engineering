param(
    [Parameter(Mandatory=$true)]
    [string]$DataRoot,
    [ValidateSet("wallet", "core", "june", "all")]
    [string]$Tier = "wallet"
)

$ErrorActionPreference = "Stop"
$resolvedParent = [System.IO.Path]::GetFullPath((Split-Path -Parent $DataRoot))
if (-not (Test-Path $resolvedParent)) {
    throw "Parent directory does not exist: $resolvedParent"
}

New-Item -ItemType Directory -Path $DataRoot -Force | Out-Null

$wallet = @(
    @("5brv79e_activity.parquet", "http://154.12.118.112:48114/5brv79e_activity.parquet"),
    @("5brv79e_activity_txs.jsonl.gz", "http://154.12.118.112:48114/5brv79e_activity_txs.jsonl.gz"),
    @("5brv79e_activity_txs_index.parquet", "http://154.12.118.112:48114/5brv79e_activity_txs_index.parquet")
)
$core = @(
    @("half_year_dataset.tar", "http://65.21.203.147:48102/half_year_dataset.tar")
)
$june = @(
    @("june_slots_index.parquet", "http://154.12.118.112:48110/june_slots_index.parquet"),
    @("jito_bundles.parquet", "http://154.12.118.112:48111/jito_bundles.parquet"),
    @("jito_bundle_transactions.parquet", "http://154.12.118.112:48111/jito_bundle_transactions.parquet"),
    @("jito_bundle_tippers.parquet", "http://154.12.118.112:48111/jito_bundle_tippers.parquet"),
    @("pumpfun_trades.parquet", "http://154.12.118.112:48112/pumpfun_trades.parquet"),
    @("mcap_candles.parquet", "http://154.12.118.112:48113/mcap_candles.parquet")
)

$selected = switch ($Tier) {
    "wallet" { $wallet }
    "core" { $core }
    "june" { $june }
    "all" { $wallet + $core + $june }
}

foreach ($item in $selected) {
    $target = Join-Path $DataRoot $item[0]
    Write-Host "Downloading/resuming $($item[0])"
    & curl.exe -L --fail --retry 20 --retry-delay 5 -C - -o $target $item[1]
    if ($LASTEXITCODE -ne 0) { throw "Download failed: $($item[0])" }
}

