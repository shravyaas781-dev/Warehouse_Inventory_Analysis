# scripts/connect-stop.ps1
# ─────────────────────────
# Stop the Kafka Connect standalone worker.
# AGENTS.md §5.5.4

$PidFile = "$PSScriptRoot\..\kafka-data\connect.pid"

if (-not (Test-Path $PidFile)) {
    Write-Host "connect.pid not found — Connect may not be running." -ForegroundColor Yellow
    exit 0
}

$pid = Get-Content $PidFile -Raw | ForEach-Object { $_.Trim() }

try {
    $proc = Get-Process -Id $pid -ErrorAction Stop
    Stop-Process -Id $pid -Force
    Write-Host "Kafka Connect (PID $pid) stopped." -ForegroundColor Green
} catch {
    Write-Host "Process $pid not found — already stopped." -ForegroundColor Yellow
}

Remove-Item $PidFile -ErrorAction SilentlyContinue
