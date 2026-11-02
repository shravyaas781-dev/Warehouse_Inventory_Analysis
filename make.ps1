# make.ps1 — PowerShell equivalent of Makefile
# ──────────────────────────────────────────────
# All targets from AGENTS.md §9.
#
# Usage:
#   .\make.ps1 <target> [args...]
# Examples:
#   .\make.ps1 check-env
#   .\make.ps1 kafka-format
#   .\make.ps1 kafka-start
#   .\make.ps1 create-topics
#   .\make.ps1 db-up
#   .\make.ps1 calibrate
#   .\make.ps1 build-datagen
#   .\make.ps1 shaper
#   .\make.ps1 processor
#   .\make.ps1 ml-scorer
#   .\make.ps1 dataset-run -Run baseline_train -Seed 1
#   .\make.ps1 ml-train
#   .\make.ps1 ml-eval
#   .\make.ps1 agent
#   .\make.ps1 verify
#   .\make.ps1 reset
#   .\make.ps1 stop-all

param(
    [Parameter(Position=0)]
    [string]$Target = "help",

    [string]$Run      = "baseline_train",
    [int]$Seed        = 42,
    [int]$SimDays     = 300,
    [string]$Scenarios = "",
    [switch]$Clean
)

$ErrorActionPreference = "Stop"
$Root = $PSScriptRoot

# Detect Python
$venvPy = Join-Path $Root "venv\Scripts\python.exe"
$py = if (Test-Path $venvPy) { $venvPy } else { "python" }

function Invoke-Script([string]$Script, [string[]]$Args = @()) {
    $scriptPath = Join-Path $Root "scripts\$Script"
    if (-not (Test-Path $scriptPath)) {
        Write-Error "Script not found: $scriptPath"
        return
    }
    & $scriptPath @Args
}

switch ($Target) {

    "help" {
        Write-Host @"
make.ps1 — Inventory Stream Pipeline (Windows/PowerShell)

Targets:
  check-env         Verify Java, Kafka, Python, datasets, and tools
  kafka-format      One-time: generate cluster ID and format 3 log dirs
  kafka-start       Start brokers 1-3 in background
  kafka-stop        Gracefully stop all brokers
  kafka-kill        Kill -9 one broker (for failure demo)
  create-topics     Idempotent: create all required topics
  connect-start     Start Kafka Connect + 3 Datagen connectors
  connect-stop      Stop Kafka Connect
  db-up             Start TimescaleDB (native or Docker based on DEPLOY_MODE)
  db-down           Stop TimescaleDB
  db-check          Verify DB, extension, and hypertables
  calibrate         Run calibrate.py on 3 datasets -> config/params.json
  build-datagen     Generate Datagen connector configs from params.json
  shaper            Start shaper (wall clock, live demo)
  simulate          Start shaper (--source local, no Connect needed)
  processor         Start stream processor
  ml-scorer         Start ML scorer consumer
  dataset-run       Virtual-clock run -> Parquet features (-Run, -Seed, -SimDays)
  ml-export         Export features to Parquet (-Run)
  ml-train          Train anomaly + forecast models
  ml-eval           Evaluate ML models against test run + labels
  agent             Start agent orchestrator
  agent-eval        Run A/B evaluation of agent vs policy vs none
  grafana           Start Grafana (native)
  verify            Run all correctness checks
  reset             Delete topic data + DB data (NOT models or ledger)
  stop-all          Stop processor + shaper + scorer + connect
  test              Run pytest unit tests
  fidelity          Run fidelity check (generated vs source distributions)
"@
    }

    "check-env" {
        Invoke-Script "check-env.ps1"
    }

    "kafka-format" {
        Invoke-Script "kafka-format.ps1"
    }

    "kafka-start" {
        Invoke-Script "kafka-start.ps1"
    }

    "kafka-stop" {
        Invoke-Script "kafka-stop.ps1"
    }

    "kafka-kill" {
        Invoke-Script "kafka-kill.ps1"
    }

    "create-topics" {
        Invoke-Script "create-topics.ps1"
    }

    "connect-start" {
        Invoke-Script "connect-start.ps1"
    }

    "connect-stop" {
        Invoke-Script "connect-stop.ps1"
    }

    "db-up" {
        $mode = $env:DEPLOY_MODE
        if ($mode -eq "docker") {
            Write-Host "Starting TimescaleDB + Grafana via Docker Compose..." -ForegroundColor Cyan
            docker compose up -d timescaledb grafana
        } else {
            Write-Host "Native mode: ensure PostgreSQL is running, then apply schema..." -ForegroundColor Cyan
            Invoke-Script "db-native-setup.ps1"
        }
    }

    "db-down" {
        $mode = $env:DEPLOY_MODE
        if ($mode -eq "docker") {
            docker compose down
        } else {
            Write-Host "Native mode: stop PostgreSQL manually if needed." -ForegroundColor Yellow
        }
    }

    "db-check" {
        & $py -c @"
import psycopg
from config.settings import settings as s
conn = psycopg.connect(s.database_url)
cur = conn.cursor()
cur.execute("SELECT extname FROM pg_extension WHERE extname='timescaledb'")
assert cur.fetchone(), 'timescaledb extension not found'
cur.execute("SELECT hypertable_name FROM timescaledb_information.hypertables")
tables = [r[0] for r in cur.fetchall()]
required = ['stock_levels','window_metrics','alerts','pipeline_metrics','anomaly_scores','demand_forecasts','stockout_risk']
missing = [t for t in required if t not in tables]
assert not missing, f'Missing hypertables: {missing}'
print(f'DB OK: {len(tables)} hypertables: {tables}')
conn.close()
"@
    }

    "calibrate" {
        Write-Host "Calibrating datasets -> config/params.json ..." -ForegroundColor Cyan
        & $py -m src.tools.calibrate
    }

    "build-datagen" {
        Write-Host "Building Datagen connector configs ..." -ForegroundColor Cyan
        & $py scripts/build_datagen.py
    }

    "shaper" {
        Write-Host "Starting shaper (wall clock, datagen source) ..." -ForegroundColor Cyan
        $shaperArgs = @("-m", "src.producer.shaper", "--source", "datagen", "--clock", "wall")
        if ($Scenarios) { $shaperArgs += @("--scenarios", $Scenarios) }
        if ($Clean)      { $shaperArgs += "--clean" }
        & $py @shaperArgs
    }

    "simulate" {
        Write-Host "Starting shaper (wall clock, local pools, no Connect needed) ..." -ForegroundColor Cyan
        $shaperArgs = @("-m", "src.producer.shaper", "--source", "local", "--clock", "wall",
                        "--scenarios", "config/scenarios/demo.yaml")
        & $py @shaperArgs
    }

    "processor" {
        Write-Host "Starting stream processor ..." -ForegroundColor Cyan
        & $py -m src.processor.main
    }

    "ml-scorer" {
        Write-Host "Starting ML scorer ..." -ForegroundColor Cyan
        & $py -m src.ml.scorer
    }

    "dataset-run" {
        Write-Host "Running virtual-clock dataset: $Run (seed=$Seed, days=$SimDays) ..." -ForegroundColor Cyan
        $dsArgs = @("-Run", $Run, "-Seed", $Seed, "-SimDays", $SimDays)
        if ($Scenarios) { $dsArgs += @("-Scenarios", $Scenarios) }
        if ($Clean)      { $dsArgs += "-Clean" }
        Invoke-Script "dataset-run.ps1" $dsArgs
    }

    "ml-export" {
        Write-Host "Exporting features for run: $Run ..." -ForegroundColor Cyan
        & $py -m src.ml.export --run $Run --output data/ml
    }

    "ml-train" {
        Write-Host "Training anomaly + forecast models ..." -ForegroundColor Cyan
        & $py -m src.ml.train_anomaly `
            --train data/ml/baseline_train_features.parquet `
            --val   data/ml/baseline_val_features.parquet
        & $py -m src.ml.train_forecast `
            --train data/ml/baseline_train_features.parquet `
            --val   data/ml/baseline_val_features.parquet
    }

    "ml-eval" {
        Write-Host "Evaluating ML models ..." -ForegroundColor Cyan
        & $py -m src.ml.evaluate `
            --test-features data/ml/test_mix_features.parquet `
            --labels        data/truth/scenario_labels.jsonl
    }

    "agent" {
        Write-Host "Starting agent orchestrator ..." -ForegroundColor Cyan
        & $py -m src.agents.orchestrator
    }

    "agent-eval" {
        Write-Host "Running agent A/B evaluation ..." -ForegroundColor Cyan
        & $py -m src.agents.evaluate
    }

    "grafana" {
        Invoke-Script "grafana-native-start.ps1"
    }

    "verify" {
        Write-Host "Running correctness checks ..." -ForegroundColor Cyan
        & $py -m src.tools.verify
    }

    "fidelity" {
        Write-Host "Running fidelity check ..." -ForegroundColor Cyan
        & $py -m src.tools.fidelity
    }

    "reset" {
        Write-Host "Resetting topics and DB data (NOT models or token ledger)..." -ForegroundColor Red
        $topics = @("inventory-events","inventory-features","inventory-alerts","inventory-dlq",
                    "inventory-actions","inventory-action-acks","gen-retail","gen-bulk","gen-festive")
        $kafkaBin = Join-Path $env:KAFKA_HOME "bin\windows\kafka-topics.bat"
        foreach ($t in $topics) {
            & $kafkaBin --bootstrap-server localhost:9092 --delete --topic $t 2>$null
        }
        & $py -c @"
import psycopg; from config.settings import settings as s
conn = psycopg.connect(s.database_url)
cur = conn.cursor()
for t in ['stock_levels','window_metrics','alerts','pipeline_metrics','anomaly_scores','demand_forecasts','stockout_risk','agent_incidents','agent_orders','consumer_offsets']:
    cur.execute(f'TRUNCATE TABLE {t}')
conn.commit(); conn.close()
print('DB tables truncated.')
"@
        Write-Host "Topics deleted, DB truncated. Run create-topics to recreate topics." -ForegroundColor Green
    }

    "stop-all" {
        Write-Host "Stopping all pipeline processes..." -ForegroundColor Red
        # Stop Kafka Connect
        $connectPid = Join-Path $Root "kafka-data\connect.pid"
        if (Test-Path $connectPid) { Invoke-Script "connect-stop.ps1" }
        # Nothing else to stop since shaper/processor/scorer are foreground processes
        Write-Host "Done. Stop foreground processes with Ctrl+C." -ForegroundColor Yellow
    }

    "test" {
        Write-Host "Running unit tests ..." -ForegroundColor Cyan
        & $py -m pytest tests/ -v --tb=short
    }

    default {
        Write-Error "Unknown target: $Target. Run '.\make.ps1 help' for available targets."
    }
}
