[CmdletBinding()]
param(
  [ValidateRange(1, 1024)]
  [int]$MiB = 32,
  [ValidateRange(1, 20)]
  [int]$Repeat = 2
)

$ErrorActionPreference = 'Stop'
$root = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..'))
$cargo = (Get-Command cargo -ErrorAction Stop).Source
$records = @()

foreach ($concurrency in @(1, 2, 4)) {
  $output = [IO.Path]::GetTempFileName()
  $errorOutput = [IO.Path]::GetTempFileName()
  $env:QDL_BENCH_MIB = [string]$MiB
  $env:QDL_BENCH_REPEAT = [string]$Repeat
  $env:QDL_BENCH_CONCURRENCY = [string]$concurrency
  $startedAt = [DateTime]::UtcNow
  $started = [Diagnostics.Stopwatch]::StartNew()
  $cargoProcess = Start-Process -FilePath $cargo -ArgumentList @(
    'test', '--locked', '-p', 'quark-transfer',
    'benchmark_local_download_concurrency', '--', '--ignored', '--nocapture'
  ) -WorkingDirectory $root -WindowStyle Hidden -RedirectStandardOutput $output -RedirectStandardError $errorOutput -PassThru

  $benchmarkProcess = $null
  $peakWorkingSet = 0L
  $peakPrivateBytes = 0L
  $cpuMilliseconds = 0.0
  while (-not $cargoProcess.HasExited) {
    Start-Sleep -Milliseconds 20
    if (-not $benchmarkProcess) {
      $benchmarkProcess = Get-Process | Where-Object {
        $_.ProcessName -like 'quark_transfer-*' -and
        $_.StartTime.ToUniversalTime() -ge $startedAt.AddSeconds(-1)
      } | Select-Object -First 1
    }
    if ($benchmarkProcess) {
      try {
        $benchmarkProcess.Refresh()
        $peakWorkingSet = [Math]::Max($peakWorkingSet, [int64]$benchmarkProcess.WorkingSet64)
        $peakPrivateBytes = [Math]::Max($peakPrivateBytes, [int64]$benchmarkProcess.PrivateMemorySize64)
        $cpuMilliseconds = [Math]::Max($cpuMilliseconds, $benchmarkProcess.TotalProcessorTime.TotalMilliseconds)
      } catch {}
    }
  }
  $started.Stop()
  $cargoProcess.WaitForExit()
  $stdout = Get-Content -Raw -ErrorAction SilentlyContinue $output
  $stderr = Get-Content -Raw -ErrorAction SilentlyContinue $errorOutput
  Remove-Item -LiteralPath $output, $errorOutput -Force -ErrorAction SilentlyContinue
  if ($cargoProcess.ExitCode -or $stdout -notmatch 'test result: ok\.') {
    throw "Download benchmark failed for concurrency $concurrency.`n$stdout`n$stderr"
  }
  $records += [pscustomobject]@{
    concurrency = $concurrency
    fileMiB = $MiB
    repeat = $Repeat
    wallMs = [int64]$started.ElapsedMilliseconds
    cpuMs = [Math]::Round($cpuMilliseconds, 1)
    peakWorkingSetMiB = [Math]::Round($peakWorkingSet / 1MB, 1)
    peakPrivateMiB = [Math]::Round($peakPrivateBytes / 1MB, 1)
    results = @($stderr -split "`r?`n" | Where-Object { $_ -match '^download-bench ' })
  }
}

Remove-Item Env:QDL_BENCH_MIB, Env:QDL_BENCH_REPEAT, Env:QDL_BENCH_CONCURRENCY -ErrorAction SilentlyContinue
$work = Join-Path $root '.work'
New-Item -ItemType Directory -Force -Path $work | Out-Null
$report = Join-Path $work 'download-benchmark.json'
$records | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $report -Encoding UTF8
$records | ConvertTo-Json -Depth 5
Write-Host "Benchmark report: $report"
