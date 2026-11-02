# scripts/dataset-run.ps1
# ────────────────────────
# Run shaper + processor in virtual-clock mode, export features to Parquet.
# AGENTS.md §8 "make dataset-run RUN=<name> SEED=<seed>"
#
# Usage:
#   .\scripts\dataset-run.ps1 -Run baseline_train -Seed 1
#   .\scripts\dataset-run.ps1 -Run test_mix       -Seed 3 -Scenarios config\scenarios\test_mix.yaml

param(
    [Parameter(Mandatory=$true)]
    [string]$Run,

    [int]$Seed        = 42,
    [int]$SimDays     = 300,
    [int]$ActiveSkus  = 200,
    [string]$Scenarios = "",
    [switch]$Clean                         # disables fault injection
)

$ErrorActionPreference = "Stop"
$Root = Split-Path $PSScriptRoot -Parent

Write-Host "=== Dataset run: $Run (seed=$Seed, sim_days=$SimDays) ===" -ForegroundColor Cyan

# Activate venv if available
$venvPy = Join-Path $Root "venv\Scripts\python.exe"
$py = if (Test-Path $venvPy) { $venvPy } else { "python" }

# 1. Reset (optionally): skip for baseline runs, only for test_mix
Write-Host "[1/4] Starting virtual-clock shaper..." -ForegroundColor Yellow
$shaperArgs = @(
    "-m", "src.producer.shaper",
    "--source", "local",
    "--clock",  "virtual",
    "--seed",   $Seed,
    "--sim-days", $SimDays,
    "--active-skus", $ActiveSkus,
    "--replenishment", "policy"
)
if ($Scenarios) {
    $shaperArgs += @("--scenarios", $Scenarios)
}
if ($Clean) {
    $shaperArgs += "--clean"
}

Push-Location $Root
try {
    # Run shaper
    & $py @shaperArgs
    if ($LASTEXITCODE -ne 0) { throw "Shaper exited with code $LASTEXITCODE" }

    # 2. Run processor (short window for virtual-clock runs)
    Write-Host "[2/4] Running processor (5s flush timeout)..." -ForegroundColor Yellow
    $procEnv = $env:PROCESSOR_FLUSH_TIMEOUT
    $env:PROCESSOR_FLUSH_TIMEOUT = "5"
    & $py -m src.processor.main --one-shot
    $env:PROCESSOR_FLUSH_TIMEOUT = $procEnv

    # 3. Export features
    Write-Host "[3/4] Exporting features to Parquet..." -ForegroundColor Yellow
    & $py -m src.ml.export --run $Run --output data/ml --idle-timeout 10
    if ($LASTEXITCODE -ne 0) { throw "Export exited with code $LASTEXITCODE" }

    # 4. Summary
    $parquet = Join-Path $Root "data\ml\${Run}_features.parquet"
    if (Test-Path $parquet) {
        Write-Host "[4/4] Done. Features: $parquet" -ForegroundColor Green
    } else {
        Write-Host "[4/4] WARNING: expected parquet not found at $parquet" -ForegroundColor Red
    }
} finally {
    Pop-Location
}
