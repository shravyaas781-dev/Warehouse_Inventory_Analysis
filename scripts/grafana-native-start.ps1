# scripts/grafana-native-start.ps1
# ─────────────────────────────────
# Start Grafana OSS (native install) with repo provisioning.
# AGENTS.md §2.2 "Native mode"
#
# Usage:
#   .\scripts\grafana-native-start.ps1
#
# The script sets env vars so Grafana reads provisioning from the repo
# and stores its own data inside grafana-data\ (gitignored).

param(
    [string]$GrafanaExe    = "grafana-server",
    [string]$GrafanaPort   = $env:GRAFANA_PORT,
    [string]$TsdbHost      = $env:TSDB_HOST,
    [string]$TsdbPort      = $env:TSDB_PORT
)

$ErrorActionPreference = "Stop"
$Root = Split-Path $PSScriptRoot -Parent

# Defaults from .env if not supplied
if (-not $GrafanaPort) { $GrafanaPort = "3000" }
if (-not $TsdbHost)    { $TsdbHost    = "localhost" }
if (-not $TsdbPort)    { $TsdbPort    = "5432" }

$ProvisioningDir = Join-Path $Root "grafana\provisioning"
$DashboardDir    = Join-Path $Root "grafana\dashboards"
$DataDir         = Join-Path $Root "grafana-data"

New-Item -ItemType Directory -Force -Path $DataDir | Out-Null

Write-Host "Starting Grafana (native) on port $GrafanaPort..." -ForegroundColor Cyan
Write-Host "  Provisioning : $ProvisioningDir"
Write-Host "  Data dir     : $DataDir"
Write-Host "  TSDB         : ${TsdbHost}:${TsdbPort}"

# Env vars Grafana reads at startup
$env:GF_PATHS_PROVISIONING = $ProvisioningDir
$env:GF_PATHS_DATA         = $DataDir
$env:GF_SERVER_HTTP_PORT   = $GrafanaPort
$env:TSDB_HOST             = $TsdbHost
$env:TSDB_PORT             = $TsdbPort
$env:GRAFANA_DASHBOARD_PATH = $DashboardDir

# Find grafana-server binary
$grafanaBin = Get-Command $GrafanaExe -ErrorAction SilentlyContinue
if (-not $grafanaBin) {
    # Try common install locations
    $candidates = @(
        "C:\Program Files\GrafanaLabs\grafana\bin\grafana-server.exe",
        "C:\Program Files (x86)\GrafanaLabs\grafana\bin\grafana-server.exe"
    )
    foreach ($c in $candidates) {
        if (Test-Path $c) { $GrafanaExe = $c; break }
    }
}

$proc = Start-Process -FilePath $GrafanaExe `
    -ArgumentList "server" `
    -PassThru -NoNewWindow

$proc.Id | Out-File (Join-Path $Root "grafana-data\grafana.pid") -Encoding ascii
Write-Host "Grafana PID: $($proc.Id)" -ForegroundColor Green
Write-Host "Dashboard: http://localhost:$GrafanaPort (admin/admin)" -ForegroundColor Green
