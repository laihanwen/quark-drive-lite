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
$benchVariables = @('QDL_BENCH_MIB', 'QDL_BENCH_REPEAT', 'QDL_BENCH_CONCURRENCY')
$savedEnvironment = @{}
foreach ($name in $benchVariables) {
  $savedEnvironment[$name] = [Environment]::GetEnvironmentVariable($name, 'Process')
}

try {
  $buildOutput = [IO.Path]::GetTempFileName()
  $buildError = [IO.Path]::GetTempFileName()
  try {
    $cargoProcess = Start-Process -FilePath $cargo -ArgumentList @(
      'test', '--locked', '-p', 'quark-transfer', '--no-run', '--message-format=json'
    ) -WorkingDirectory $root -WindowStyle Hidden -RedirectStandardOutput $buildOutput -RedirectStandardError $buildError -PassThru -Wait
    if ($cargoProcess.ExitCode -ne 0) {
      $buildText = Get-Content -Raw -ErrorAction SilentlyContinue $buildOutput
      $buildErrorText = Get-Content -Raw -ErrorAction SilentlyContinue $buildError
      throw "Unable to build the download benchmark:`n$buildText`n$buildErrorText"
    }
    $buildLines = Get-Content -ErrorAction SilentlyContinue $buildOutput
  } finally {
    Remove-Item -LiteralPath $buildOutput, $buildError -Force -ErrorAction SilentlyContinue
  }
  $testExecutable = $null
  foreach ($line in $buildLines) {
    $text = [string]$line
    if (-not $text.StartsWith('{')) { continue }
    $message = $text | ConvertFrom-Json
    if ($message.reason -eq 'compiler-artifact' -and
        $message.profile.test -and
        $message.target.name -eq 'quark_transfer' -and
        $message.executable) {
      $testExecutable = [string]$message.executable
      break
    }
  }
  if (-not $testExecutable -or -not (Test-Path -LiteralPath $testExecutable)) {
    throw 'Unable to locate the compiled quark-transfer benchmark test executable.'
  }

  foreach ($concurrency in @(1, 2, 4)) {
    $output = [IO.Path]::GetTempFileName()
    $errorOutput = [IO.Path]::GetTempFileName()
    $env:QDL_BENCH_MIB = [string]$MiB
    $env:QDL_BENCH_REPEAT = [string]$Repeat
    $env:QDL_BENCH_CONCURRENCY = [string]$concurrency
    $started = [Diagnostics.Stopwatch]::StartNew()
    $benchmarkProcess = Start-Process -FilePath $testExecutable -ArgumentList @(
      'benchmark_local_download_concurrency', '--ignored', '--nocapture'
    ) -WorkingDirectory $root -WindowStyle Hidden -RedirectStandardOutput $output -RedirectStandardError $errorOutput -PassThru

    $peakWorkingSet = 0L
    $peakPrivateBytes = 0L
    $cpuMilliseconds = 0.0
    $metricSamples = 0
    while (-not $benchmarkProcess.HasExited) {
      Start-Sleep -Milliseconds 20
      try {
        $benchmarkProcess.Refresh()
        $peakWorkingSet = [Math]::Max($peakWorkingSet, [int64]$benchmarkProcess.WorkingSet64)
        $peakPrivateBytes = [Math]::Max($peakPrivateBytes, [int64]$benchmarkProcess.PrivateMemorySize64)
        $cpuMilliseconds = [Math]::Max($cpuMilliseconds, $benchmarkProcess.TotalProcessorTime.TotalMilliseconds)
        $metricSamples += 1
      } catch {}
    }
    $started.Stop()
    $benchmarkProcess.WaitForExit()
    $stdout = Get-Content -Raw -ErrorAction SilentlyContinue $output
    $stderr = Get-Content -Raw -ErrorAction SilentlyContinue $errorOutput
    Remove-Item -LiteralPath $output, $errorOutput -Force -ErrorAction SilentlyContinue
    if ($benchmarkProcess.ExitCode -or $stdout -notmatch 'test result: ok\.') {
      throw "Download benchmark failed for concurrency $concurrency.`n$stdout`n$stderr"
    }
    $records += [pscustomobject]@{
      concurrency = $concurrency
      fileMiB = $MiB
      repeat = $Repeat
      wallMs = [int64]$started.ElapsedMilliseconds
      cpuMs = if ($metricSamples -gt 0) { [Math]::Round($cpuMilliseconds, 1) } else { 'unavailable' }
      peakWorkingSetMiB = if ($metricSamples -gt 0) { [Math]::Round($peakWorkingSet / 1MB, 1) } else { 'unavailable' }
      peakPrivateMiB = if ($metricSamples -gt 0) { [Math]::Round($peakPrivateBytes / 1MB, 1) } else { 'unavailable' }
      results = @($stderr -split "`r?`n" | Where-Object { $_ -match '^download-bench ' })
    }
  }
} finally {
  foreach ($name in $benchVariables) {
    if ($null -eq $savedEnvironment[$name]) {
      Remove-Item "Env:$name" -ErrorAction SilentlyContinue
    } else {
      Set-Item "Env:$name" -Value $savedEnvironment[$name]
    }
  }
}

$work = Join-Path $root '.work'
New-Item -ItemType Directory -Force -Path $work | Out-Null
$report = Join-Path $work 'download-benchmark.json'
$records | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $report -Encoding UTF8
$records | ConvertTo-Json -Depth 5
Write-Host "Benchmark report: $report"
