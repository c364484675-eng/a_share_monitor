$ErrorActionPreference = "Stop"

$root = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location -LiteralPath $root

$url = "http://127.0.0.1:8765"

# Auto-locate Python (portable): local venv -> original codex runtime -> py launcher -> python on PATH.
# Returns @{ Exe=path; Pre=prefix args }.
function Resolve-Python {
    $venv = Join-Path $root ".venv\Scripts\python.exe"
    if (Test-Path -LiteralPath $venv) { return @{ Exe = $venv; Pre = @() } }
    $codex = "C:\Users\EDY\.cache\codex-runtimes\codex-primary-runtime\dependencies\python\python.exe"
    if (Test-Path -LiteralPath $codex) { return @{ Exe = $codex; Pre = @() } }
    $pyLauncher = Get-Command py -ErrorAction SilentlyContinue
    if ($pyLauncher) { return @{ Exe = $pyLauncher.Source; Pre = @("-3") } }
    $python = Get-Command python -ErrorAction SilentlyContinue
    if ($python) { return @{ Exe = $python.Source; Pre = @() } }
    return $null
}

$pythonInfo = Resolve-Python
if (-not $pythonInfo) {
    Write-Host "[ERROR] Python not found. Please install Python 3.10+ (check 'Add to PATH'), then re-run." -ForegroundColor Red
    Write-Host "Download: https://www.python.org/downloads/"
    Read-Host "Press Enter to exit"
    exit 1
}
$pythonExe = $pythonInfo.Exe
Write-Host "Using Python: $pythonExe $($pythonInfo.Pre -join ' ')" -ForegroundColor DarkGray

# If a dashboard is already running on this port, just open the browser (avoid a second
# process failing to bind the port and leaving you stuck at "Starting...").
# Probe the lightweight root page (instant) rather than /api/dashboard (cold start ~5s).
try {
    $probe = Invoke-WebRequest -UseBasicParsing "$url/" -TimeoutSec 3
    if ($probe.StatusCode -eq 200) {
        Write-Host "Dashboard already running. Opening browser..." -ForegroundColor Green
        Start-Process $url | Out-Null
        Write-Host "Opened $url" -ForegroundColor Green
        Read-Host "Press Enter to exit (this does NOT stop the running dashboard)"
        exit 0
    }
} catch {
}

$serverArgs = $pythonInfo.Pre + @("run_dashboard.py", "--sector-type", "industry", "--top", "8")

Write-Host "Starting dashboard service..." -ForegroundColor Cyan
$server = Start-Process -FilePath $pythonExe -ArgumentList $serverArgs -WorkingDirectory $root -PassThru

$ready = $false
for ($i = 0; $i -lt 20; $i++) {
    Start-Sleep -Milliseconds 700
    try {
        # Probe the instant root page; /api/dashboard is heavy on cold start (~5s) and would
        # make this loop falsely time out.
        $response = Invoke-WebRequest -UseBasicParsing "$url/" -TimeoutSec 4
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
