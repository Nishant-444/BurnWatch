<#
.SYNOPSIS
  Start the Burnwatch processes (simulator, collector, executor, UI), each in its own window.

.DESCRIPTION
  Run from anywhere:  .\scripts\run_all.ps1
  The Flink statements (flink/*.sql) and Lightning Tables must already be set up (see README).

  -Only        start just these components, e.g. -Only executor  or  -Only ui,simulator
  -ExecuteReal start the executor with EXECUTE_REAL_ACTIONS=true for that window only
               (approving an allowlisted REAL incident then really stops the statement)
  -Port        UI port (default 8080)
  -DryRun      print what would be started, start nothing

  Stop a component by closing its window (or Ctrl+C in it).
#>
param(
    [string[]]$Only = @('simulator', 'collector', 'executor', 'ui'),
    [switch]$ExecuteReal,
    [int]$Port = 8080,
    [switch]$DryRun
)

$ErrorActionPreference = 'Stop'
$Root = Split-Path -Parent $PSScriptRoot
$Py = Join-Path $Root '.venv\Scripts\python.exe'

$commands = [ordered]@{
    simulator = "& '$Py' simulator.py"
    collector = "& '$Py' collector.py"
    executor  = "& '$Py' executor.py"
    ui        = "& '$Py' -m uvicorn ui.app:app --port $Port"
}

# -File passes "ui,simulator" as one string; accept both forms.
$wanted = @($Only | ForEach-Object { $_ -split ',' } | ForEach-Object { $_.Trim().ToLower() } | Where-Object { $_ })
foreach ($name in $wanted) {
    if (-not $commands.Contains($name)) {
        throw "Unknown component '$name'. Choose from: $($commands.Keys -join ', ')"
    }
}

if (-not $DryRun) {
    if (-not (Test-Path $Py)) { throw "Missing $Py - create the venv first (see README)." }
    if (-not (Test-Path (Join-Path $Root '.env'))) { throw "Missing .env - copy .env.example and fill it in." }
}

foreach ($name in $commands.Keys) {
    if ($wanted -notcontains $name) { continue }
    $cmd = $commands[$name]
    if ($name -eq 'executor' -and $ExecuteReal) {
        # A process env var overrides .env for this window only.
        $cmd = "`$env:EXECUTE_REAL_ACTIONS='true'; $cmd"
    }
    $full = "`$Host.UI.RawUI.WindowTitle = 'burnwatch $name'; Set-Location '$Root'; $cmd"
    if ($DryRun) {
        Write-Output "WOULD START $name $full"
        continue
    }
    Start-Process powershell -WorkingDirectory $Root -ArgumentList @('-NoExit', '-NoProfile', '-Command', $full) | Out-Null
    Write-Output "started $name"
}

if (-not $DryRun -and $wanted -contains 'ui') {
    Write-Output "UI: http://localhost:$Port"
}
if (-not $DryRun -and $wanted -contains 'executor') {
    if ($ExecuteReal) {
        Write-Output 'executor: REAL ACTIONS ENABLED - approving an allowlisted REAL incident stops the statement.'
    } else {
        Write-Output 'executor: real actions follow EXECUTE_REAL_ACTIONS in .env (default false = dry run).'
    }
}
