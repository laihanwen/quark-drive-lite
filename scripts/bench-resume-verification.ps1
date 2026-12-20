param(
  [int]$MiB = 4096
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$tempRoot = Join-Path $root '.work\resume-verify-benchmark-temp'
$report = Join-Path $root '.work\resume-verification-benchmark.json'
New-Item -ItemType Directory -Force -Path $tempRoot | Out-Null

$oldTemp = $env:TEMP
$oldTmp = $env:TMP
$oldMiB = $env:QDL_BENCH_VERIFY_MIB
try {
  $env:TEMP = $tempRoot
  $env:TMP = $tempRoot
  $env:QDL_BENCH_VERIFY_MIB = [string]$MiB
  $oldPreference = $ErrorActionPreference
  $ErrorActionPreference = 'Continue'
  $output = & cargo test --locked -p quark-transfer benchmark_resume_verification_large_file -- --ignored --nocapture 2>&1
  $exitCode = $LASTEXITCODE
  $ErrorActionPreference = $oldPreference
  $output | ForEach-Object { Write-Host $_ }
  if ($exitCode -ne 0) {
    throw "resume verification benchmark failed with exit code $exitCode"
  }
  $line = $output | Where-Object { "$_" -match '^\s*RESUME_VERIFY_BENCH\s+(.+)$' } | Select-Object -Last 1
  if (-not $line -or "$line" -notmatch '^\s*RESUME_VERIFY_BENCH\s+(.+)$') {
    throw 'resume verification benchmark did not emit a parseable result'
  }
  $result = $Matches[1] | ConvertFrom-Json
  $result | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $report -Encoding UTF8
  "Resume verification benchmark report: $report"
} finally {
  $env:TEMP = $oldTemp
  $env:TMP = $oldTmp
  $env:QDL_BENCH_VERIFY_MIB = $oldMiB
}
