# Agora Terminal - Startup Script
# Run after laptop wake or reboot
# Usage: .\scripts\startup.ps1

$projectRoot = "C:\Projects\agora-terminal\agora-terminal"

Write-Host "Starting Agora Terminal..." -ForegroundColor Cyan

# Step 1 - Bring up containers
Write-Host "[1/3] Starting containers..." -ForegroundColor Yellow
Set-Location $projectRoot
docker compose -f infra/docker/docker-compose.yml up -d
Start-Sleep -Seconds 5

# Step 1.5 - Start Cloudflare Tunnel
Write-Host "[1.5/3] Starting Cloudflare Tunnel..." -ForegroundColor Yellow
Start-Job -ScriptBlock { & 'C:\Users\Sweetan Bandodkar\cloudflared.exe' tunnel run agora-api } | Out-Null
Start-Sleep -Seconds 3

# Step 2 - Start dashboard server
Write-Host "[2/3] Starting dashboard server..." -ForegroundColor Yellow
Start-Job -ScriptBlock { 
    Set-Location "C:\Projects\agora-terminal\agora-terminal\dashboard\src\modules"
    python -m http.server 8080 
} | Out-Null

# Step 3 - Rebuild dbt Gold and publish the API read snapshot.
# Runs inside the Dagster container; the API reads a separate snapshot file,
# so it keeps serving throughout and no longer needs to be stopped.
Write-Host "[3/3] Refreshing Gold + API snapshot..." -ForegroundColor Yellow
docker exec -w /app agora-dagster-user-code dagster job execute -f /app/definitions.py -j gold_refresh | Out-Null
if ($LASTEXITCODE -ne 0) {
    Write-Host "Gold refresh failed - check: docker logs agora-dagster-user-code" -ForegroundColor Red
}

Write-Host ""
Write-Host "Done! Open: http://localhost:8080/market_overview/index.html" -ForegroundColor Green