param(
  [Parameter(Mandatory = $true, Position = 0)]
  [ValidateRange(2021, 9999)]
  [int]$Season,

  [Parameter(Mandatory = $true, Position = 1)]
  [ValidateRange(1, 99)]
  [int]$Round,

  [ValidateSet("Race", "Sprint", "Both", "None")]
  [string]$Session = "Race",

  [switch]$SkipSmoke,
  [switch]$SkipSeasonRefresh,
  [string]$PythonExecutable
)

$ErrorActionPreference = "Stop"

$root = Split-Path -Parent $MyInvocation.MyCommand.Path
$backendDir = Join-Path $root "backend"
$venvDir = Join-Path $backendDir ".venv"
$venvPython = if ([System.IO.Path]::DirectorySeparatorChar -eq '\') {
  Join-Path $venvDir "Scripts/python.exe"
} else {
  Join-Path $venvDir "bin/python"
}
$builder = Join-Path $backendDir "scripts/build_season_dataset.py"

function Invoke-Step {
  param(
    [string]$Label,
    [scriptblock]$Action
  )

  Write-Host ""
  Write-Host "==> $Label"
  & $Action
}

function Ensure-BackendVenv {
  if (-not (Test-Path $venvPython)) {
    Write-Host "Creating backend virtualenv..."
    if ([System.IO.Path]::DirectorySeparatorChar -eq '\') {
      py -3 -m venv $venvDir
    } else {
      python3 -m venv $venvDir
    }
    if ($LASTEXITCODE -ne 0) { throw "Virtual environment creation failed." }
  }

  & $venvPython -m pip install -r (Join-Path $backendDir "requirements.txt") | Out-Null
  if ($LASTEXITCODE -ne 0) { throw "Backend dependency installation failed." }
}

function Get-SessionsToWarm {
  if ($Session -eq "None") { return }
  if ($Session -eq "Both") {
    return @("race", "sprint")
  }
  return @($Session.ToLowerInvariant())
}

if ($PythonExecutable) {
  $venvPython = $PythonExecutable
} else {
  Invoke-Step "Preparing backend Python environment" {
    Ensure-BackendVenv
  }
}

if (-not $SkipSeasonRefresh) {
  Invoke-Step "Refreshing season $Season from Jolpica/Ergast" {
    & $venvPython $builder --season $Season --force-refresh
    if ($LASTEXITCODE -ne 0) { throw "Season refresh failed." }
  }
}

Push-Location $backendDir
try {
  $sessions = Get-SessionsToWarm
  $sessionsCsv = $sessions -join ","

  Invoke-Step "Validating season data and warming round $Round position cache ($sessionsCsv)" {
    $env:UPDATE_GP_SEASON = [string]$Season
    $env:UPDATE_GP_ROUND = [string]$Round
    $env:UPDATE_GP_SESSIONS = $sessionsCsv

@'
import os

from app.season_data import load_or_build_season, validate_dataset

season = int(os.environ["UPDATE_GP_SEASON"])
round_no = int(os.environ["UPDATE_GP_ROUND"])
sessions = [
    item.strip().lower()
    for item in os.environ.get("UPDATE_GP_SESSIONS", "").split(",")
    if item.strip()
]

data = load_or_build_season(season)
validate_dataset(data)

round_payload = next(
    (item for item in data.get("rounds", []) if int(item.get("round", 0) or 0) == round_no),
    None,
)
if not round_payload:
    raise SystemExit(f"Round {round_no} was not found for season {season}.")

summary = round_payload.get("summary", {})
print(f"Round: {summary.get('race_name') or round_payload.get('race')} ({summary.get('date')})")
print(f"Winner: {summary.get('winner') or 'not available yet'}")
print(f"Pole: {summary.get('pole') or 'not available yet'}")
print(f"Race results: {len(round_payload.get('results') or [])}")
print(f"Qualifying rows: {len(round_payload.get('qualifying') or [])}")

if sessions:
    from app.main import build_round_positions

    for session in sessions:
        payload = build_round_positions(season, round_no, session)
        print(
            f"{session} positions: source={payload.get('source')}, "
            f"laps={len(payload.get('laps') or [])}"
        )
'@ | & $venvPython -

    if ($LASTEXITCODE -ne 0) {
      throw "Validation/cache warming failed."
    }
  }

  if (-not $SkipSmoke) {
    Invoke-Step "Running endpoint smoke checks" {
      $env:UPDATE_GP_SEASON = [string]$Season
      $env:UPDATE_GP_ROUND = [string]$Round
      $env:UPDATE_GP_SESSIONS = $sessionsCsv

@'
import os

from fastapi.testclient import TestClient

from app.main import app

season = int(os.environ["UPDATE_GP_SEASON"])
round_no = int(os.environ["UPDATE_GP_ROUND"])
sessions = [
    item.strip().lower()
    for item in os.environ.get("UPDATE_GP_SESSIONS", "").split(",")
    if item.strip()
]

client = TestClient(app)

results = client.get(f"/api/casual/results/{round_no}?season={season}")
if results.status_code != 200:
    raise SystemExit(f"Casual results check failed: HTTP {results.status_code}")
results_payload = results.json()
print(
    f"casual results: HTTP {results.status_code}, "
    f"results={len(results_payload.get('results') or [])}"
)

for session in sessions:
    positions = client.get(
        f"/api/engineering/positions/{round_no}?season={season}&session={session}"
    )
    if positions.status_code != 200:
        raise SystemExit(f"{session} positions check failed: HTTP {positions.status_code}")
    positions_payload = positions.json()
    print(
        f"{session} positions: HTTP {positions.status_code}, "
        f"source={positions_payload.get('source')}, "
        f"laps={len(positions_payload.get('laps') or [])}"
    )
'@ | & $venvPython -

      if ($LASTEXITCODE -ne 0) {
        throw "Endpoint smoke checks failed."
      }
    }
  }
}
finally {
  Pop-Location
  Remove-Item Env:\UPDATE_GP_SEASON -ErrorAction SilentlyContinue
  Remove-Item Env:\UPDATE_GP_ROUND -ErrorAction SilentlyContinue
  Remove-Item Env:\UPDATE_GP_SESSIONS -ErrorAction SilentlyContinue
}

Write-Host ""
Write-Host "Done. Review the changed files with:"
Write-Host "  git status --short"
Write-Host "  git diff --stat"
