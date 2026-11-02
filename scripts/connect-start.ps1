# scripts/connect-start.ps1
# ──────────────────────────
# Start the Kafka Connect standalone worker with all three Datagen connectors.
# AGENTS.md §5.5.4
#
# Prerequisites:
#   - KAFKA_HOME env var set (e.g. C:\kafka\kafka_3.9.1-scala_2.13)
#   - Java 17+ on PATH
#   - Datagen plugin unzipped under $KAFKA_HOME\plugins\
#   - Brokers 1-3 running (kafka-start.ps1)
#   - config/datagen/ generated (build_datagen.py)
#
# Usage:
#   .\scripts\connect-start.ps1

param(
    [string]$WorkerConfig = "$PSScriptRoot\..\config\connect\connect-standalone.properties",
    [string]$RetailProps  = "$PSScriptRoot\..\config\datagen\retail.properties",
    [string]$BulkProps    = "$PSScriptRoot\..\config\datagen\bulk.properties",
    [string]$FestiveProps = "$PSScriptRoot\..\config\datagen\festive.properties"
)

$ErrorActionPreference = "Stop"

$KafkaHome = $env:KAFKA_HOME
if (-not $KafkaHome) {
    Write-Error "KAFKA_HOME env var not set. Example: $env:KAFKA_HOME = 'C:\kafka\kafka_3.9.1-scala_2.13'"
    exit 1
}

$ConnectBat = Join-Path $KafkaHome "bin\windows\connect-standalone.bat"
if (-not (Test-Path $ConnectBat)) {
    Write-Error "connect-standalone.bat not found at: $ConnectBat"
    exit 1
}

# Set plugin path so Connect can find the Datagen connector
$env:CONNECT_OFFSET_FILE = "$PSScriptRoot\..\kafka-data\connect.offsets"

# Ensure offset dir exists
New-Item -ItemType Directory -Force -Path (Split-Path $env:CONNECT_OFFSET_FILE) | Out-Null

Write-Host "Starting Kafka Connect (standalone) with 3 Datagen connectors..." -ForegroundColor Cyan
Write-Host "Worker config : $WorkerConfig"
Write-Host "Retail props  : $RetailProps"
Write-Host "Bulk props    : $BulkProps"
Write-Host "Festive props : $FestiveProps"

$connectArgs = @(
    $WorkerConfig,
    $RetailProps,
    $BulkProps,
    $FestiveProps
)

$proc = Start-Process -FilePath $ConnectBat `
    -ArgumentList $connectArgs `
    -PassThru -NoNewWindow

$proc.Id | Out-File "$PSScriptRoot\..\kafka-data\connect.pid" -Encoding ascii
Write-Host "Connect PID: $($proc.Id)  (saved to kafka-data\connect.pid)" -ForegroundColor Green
Write-Host ""
Write-Host "Verify connectors at: http://localhost:8083/connectors"
Write-Host "Gen topics    : gen-retail, gen-bulk, gen-festive"
