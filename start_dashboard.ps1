$ErrorActionPreference = "Stop"

$root = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location -LiteralPath $root

$pythonExe = "C:\Users\EDY\.cache\codex-runtimes\codex-primary-runtime\dependencies\python\python.exe"
$url = "http://127.0.0.1:8765"

if (-not (Test-Path -LiteralPath $pythonExe)) {
    Write-Host "[ERROR] Python runtime not found:" -ForegroundColor Red
    Write-Host $pythonExe
    Read-Host "Press Enter to exit"
    exit 1
}

$serverArgs = @("run_dashboard.py", "--sector-type", "industry", "--top", "8")

Write-Host "Starting dashboard service..." -ForegroundColor Cyan
$server = Start-Process -FilePath $pythonExe -ArgumentList $serverArgs -WorkingDirectory $root -PassThru

$ready = $false
for ($i = 0; $i -lt 15; $i++) {
    Start-Sleep -Milliseconds 700
    try {
        $response = Invoke-WebRequest -UseBasicParsing "$url/api/dashboard?sector_type=industry&top=3" -TimeoutSec 5
        if ($response.StatusCode -eq 200) {
            $ready = $true
            break
        }
    } catch {
    }
    if ($server.HasExited) {
        break
    }
}

if (-not $ready) {
    Write-Host "[ERROR] Dashboard did not become ready." -ForegroundColor Red
    if ($server -and -not $server.HasExited) {
        Stop-Process -Id $server.Id -Force
    }
    Read-Host "Press Enter to exit"
    exit 1
}

Write-Host "Dashboard is ready at $url" -ForegroundColor Green
Start-Process $url | Out-Null

Write-Host ""
Write-Host "Keep this window open while using the dashboard." -ForegroundColor Yellow
Write-Host "Close this window to stop the service." -ForegroundColor Yellow
Write-Host ""

try {
    Wait-Process -Id $server.Id
} finally {
    if ($server -and -not $server.HasExited) {
        Stop-Process -Id $server.Id -Force
    }
}
