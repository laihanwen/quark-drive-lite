$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$report = Join-Path $root '.work\queue-persistence-benchmark.json'

$oldPreference = $ErrorActionPreference
$ErrorActionPreference = 'Continue'
$output = & cargo test --locked -p quark-transfer benchmark_queue_persistence_scaling -- --ignored --nocapture 2>&1
$exitCode = $LASTEXITCODE
$ErrorActionPreference = $oldPreference
$output | ForEach-Object { Write-Host $_ }
if ($exitCode -ne 0) {
  throw "queue persistence benchmark failed with exit code $exitCode"
}

$rows = @()
foreach ($line in $output) {
  if ("$line" -match '^\s*QUEUE_BENCH\s+(.+)$') {
    $rows += ($Matches[1] | ConvertFrom-Json)
  }
}
if ($rows.Count -ne 3) {
  throw "expected 3 benchmark rows, got $($rows.Count)"
}

New-Item -ItemType Directory -Force -Path (Split-Path -Parent $report) | Out-Null
$rows | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $report -Encoding UTF8
"Queue persistence benchmark report: $report"
