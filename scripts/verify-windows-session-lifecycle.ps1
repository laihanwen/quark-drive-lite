param(
  [Parameter(Mandatory = $true)]
  [string]$Executable
)

$ErrorActionPreference = 'Stop'
$resolved = (Resolve-Path -LiteralPath $Executable).Path
$root = Split-Path -Parent $PSScriptRoot
$runId = [Guid]::NewGuid().ToString('N')
$profile = Join-Path $root ".work\session-lifecycle-profile-$runId"
$report = Join-Path $root ".work\session-lifecycle-report-$runId.json"

Add-Type @'
using System;
using System.Runtime.InteropServices;
public static class QdlSessionProbe {
  [DllImport("user32.dll", SetLastError = true)]
  public static extern bool PostMessage(IntPtr hWnd, uint msg, UIntPtr wParam, IntPtr lParam);
}
'@

$oldProfile = $env:QK_PROFILE_DIR
$oldReport = $env:QDL_TEST_SESSION_SHUTDOWN_REPORT
$process = $null
try {
  $env:QK_PROFILE_DIR = $profile
  $env:QDL_TEST_SESSION_SHUTDOWN_REPORT = $report
  $process = Start-Process -FilePath $resolved -WorkingDirectory (Split-Path -Parent $resolved) -PassThru

  $deadline = [DateTime]::UtcNow.AddSeconds(30)
  do {
    Start-Sleep -Milliseconds 250
    $process.Refresh()
    if ($process.HasExited) { throw 'The application exited before the session-end probe.' }
  } while ($process.MainWindowHandle -eq 0 -and [DateTime]::UtcNow -lt $deadline)
  if ($process.MainWindowHandle -eq 0) { throw 'The main window handle was not found.' }
  Start-Sleep -Seconds 3

  $hwnd = $process.MainWindowHandle
  [QdlSessionProbe]::PostMessage($hwnd, 0x0011, [UIntPtr]::Zero, [IntPtr]::Zero) | Out-Null
  Start-Sleep -Milliseconds 300
  $process.Refresh()
  if ($process.HasExited) { throw 'WM_QUERYENDSESSION must not terminate the application.' }

  [QdlSessionProbe]::PostMessage($hwnd, 0x0016, [UIntPtr]::Zero, [IntPtr]::Zero) | Out-Null
  Start-Sleep -Milliseconds 500
  $process.Refresh()
  if ($process.HasExited) { throw 'A cancelled WM_ENDSESSION must not terminate the application.' }

  [QdlSessionProbe]::PostMessage($hwnd, 0x0011, [UIntPtr]::Zero, [IntPtr]::Zero) | Out-Null
  $accepted = [UIntPtr]([UInt64]1)
  [QdlSessionProbe]::PostMessage($hwnd, 0x0016, $accepted, [IntPtr]::Zero) | Out-Null
  if (-not $process.WaitForExit(8000)) {
    throw 'The accepted WM_ENDSESSION did not exit within the deadline.'
  }
  if ($process.ExitCode -ne 0) {
    throw "The session-end exit code was not zero: $($process.ExitCode)"
  }
  if (-not (Test-Path -LiteralPath $report)) {
    throw 'The bounded shutdown coordinator report was not created.'
  }
  $result = Get-Content -Raw -LiteralPath $report | ConvertFrom-Json
  if (-not $result.coordinatorCompleted -or $result.elapsedMs -gt 3500) {
    throw 'The shutdown coordinator did not finish within its 3.5 second budget.'
  }
  if ($result.pauseStatus -ne 'ok') {
    throw "Transfer pause did not complete during session end: $($result.pauseStatus)"
  }
  if ($result.flushStatus -ne 'ok') {
    throw "Checkpoint flush did not complete during session end: $($result.flushStatus)"
  }
  "Windows session lifecycle: passed; elapsed=$($result.elapsedMs)ms"
} finally {
  if ($process -and -not $process.HasExited) {
    Stop-Process -Id $process.Id -Force -ErrorAction SilentlyContinue
  }
  $env:QK_PROFILE_DIR = $oldProfile
  $env:QDL_TEST_SESSION_SHUTDOWN_REPORT = $oldReport
}
