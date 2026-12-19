param(
  [Parameter(Mandatory = $true)]
  [string]$Executable
)

$ErrorActionPreference = 'Stop'
$resolved = (Resolve-Path -LiteralPath $Executable).Path
$root = Split-Path -Parent $PSScriptRoot
$runId = [Guid]::NewGuid().ToString('N')
$profile = Join-Path $root ".work\single-instance-profile-$runId"

Add-Type @'
using System;
using System.Runtime.InteropServices;
public static class QdlSingleInstanceProbe {
  [DllImport("user32.dll")]
  public static extern bool ShowWindow(IntPtr hWnd, int command);
  [DllImport("user32.dll")]
  public static extern bool IsIconic(IntPtr hWnd);
  [DllImport("user32.dll")]
  public static extern bool IsWindowVisible(IntPtr hWnd);
}
'@

$oldProfile = $env:QK_PROFILE_DIR
$first = $null
$second = $null
try {
  $env:QK_PROFILE_DIR = $profile
  $first = Start-Process -FilePath $resolved -WorkingDirectory (Split-Path -Parent $resolved) -PassThru
  $deadline = [DateTime]::UtcNow.AddSeconds(30)
  do {
    Start-Sleep -Milliseconds 250
    $first.Refresh()
    if ($first.HasExited) { throw 'The first instance exited before creating its window.' }
  } while ($first.MainWindowHandle -eq 0 -and [DateTime]::UtcNow -lt $deadline)
  if ($first.MainWindowHandle -eq 0) { throw 'The first instance has no main window.' }

  [QdlSingleInstanceProbe]::ShowWindow($first.MainWindowHandle, 6) | Out-Null
  Start-Sleep -Milliseconds 400
  if (-not [QdlSingleInstanceProbe]::IsIconic($first.MainWindowHandle)) {
    throw 'Unable to minimize the first instance.'
  }

  $second = Start-Process -FilePath $resolved -WorkingDirectory (Split-Path -Parent $resolved) -PassThru
  if (-not $second.WaitForExit(10000)) {
    throw 'The second instance did not exit after delegating to the first.'
  }
  Start-Sleep -Milliseconds 500
  $restoreDeadline = [DateTime]::UtcNow.AddSeconds(10)
  do {
    $first.Refresh()
    if ($first.HasExited) { throw 'The second launch caused the first instance to exit.' }
    $hwnd = $first.MainWindowHandle
    if ($hwnd -ne [IntPtr]::Zero -and
        [QdlSingleInstanceProbe]::IsWindowVisible($hwnd) -and
        -not [QdlSingleInstanceProbe]::IsIconic($hwnd)) {
      break
    }
    Start-Sleep -Milliseconds 200
  } while ([DateTime]::UtcNow -lt $restoreDeadline)
  if ($hwnd -eq [IntPtr]::Zero -or
      -not [QdlSingleInstanceProbe]::IsWindowVisible($hwnd) -or
      [QdlSingleInstanceProbe]::IsIconic($hwnd)) {
    throw 'The second launch did not restore a visible, non-minimized main window.'
  }
  "Windows single instance: passed; secondExit=$($second.ExitCode)"
} finally {
  foreach ($process in @($second, $first)) {
    if ($process -and -not $process.HasExited) {
      Stop-Process -Id $process.Id -Force -ErrorAction SilentlyContinue
    }
  }
  $env:QK_PROFILE_DIR = $oldProfile
}
