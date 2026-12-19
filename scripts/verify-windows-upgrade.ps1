param(
  [string]$Installer,
  [switch]$DisposableEnvironment
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$runId = [Guid]::NewGuid().ToString('N')
$stage = Join-Path $root ".work\qdl-update-replacement-$runId"

try {
  if ($Installer -and -not $DisposableEnvironment) {
    $registrations = @()
    foreach ($registryRoot in @(
      'HKCU:\Software\Microsoft\Windows\CurrentVersion\Uninstall',
      'HKLM:\Software\Microsoft\Windows\CurrentVersion\Uninstall',
      'HKLM:\Software\WOW6432Node\Microsoft\Windows\CurrentVersion\Uninstall'
    )) {
      if (-not (Test-Path -LiteralPath $registryRoot)) { continue }
      $registrations += @(Get-ChildItem -LiteralPath $registryRoot -ErrorAction SilentlyContinue |
        Get-ItemProperty -ErrorAction SilentlyContinue |
        Where-Object {
          $_.DisplayName -eq '夸克网盘极简版' -or
          $_.DisplayName -eq 'Quark Drive Lite'
        })
    }
    if ($registrations.Count -gt 0) {
      throw 'Existing product registration found. Run the installer probe only in a disposable Windows user or VM, or pass -DisposableEnvironment after verifying that isolation.'
    }
  }
  New-Item -ItemType Directory -Force -Path $stage | Out-Null
  $oldStage = $env:QDL_REPLACEMENT_STAGE
  $env:QDL_REPLACEMENT_STAGE = $stage
  & node scripts/native-smoke.js
  if ($LASTEXITCODE -ne 0) {
    throw "replacement-boot native smoke failed with exit code $LASTEXITCODE"
  }
  $ready = Join-Path $stage 'ready'
  if (-not (Test-Path -LiteralPath $ready)) {
    throw 'replacement boot did not write its readiness receipt'
  }
  if (-not ((Get-Content -Raw -LiteralPath $ready).Trim() -match '^\d+$')) {
    throw 'replacement readiness receipt does not contain a PID'
  }

  & cargo test --locked -p quark-drive-lite-tauri update_receipt::tests -- --nocapture
  if ($LASTEXITCODE -ne 0) { throw 'update receipt rollback tests failed' }
  & cargo test --locked -p quark-drive-lite-tauri profile_location::tests -- --nocapture
  if ($LASTEXITCODE -ne 0) { throw 'profile migration tests failed' }

  if ($Installer) {
    $resolvedInstaller = (Resolve-Path -LiteralPath $Installer).Path
    $installDir = Join-Path $root ".work\installed-smoke-$runId"
    New-Item -ItemType Directory -Force -Path $installDir | Out-Null
    $install = Start-Process -FilePath $resolvedInstaller `
      -ArgumentList '/S', "/D=$installDir" `
      -PassThru -Wait
    if ($install.ExitCode -ne 0) {
      throw "installer failed with exit code $($install.ExitCode)"
    }
    $installedExe = Get-ChildItem -LiteralPath $installDir -Filter 'quark-drive-lite-tauri.exe' -Recurse |
      Select-Object -First 1
    if (-not $installedExe) { throw 'installer did not place the application executable' }
    $uninstaller = Get-ChildItem -LiteralPath $installDir -Filter 'uninstall.exe' -Recurse |
      Select-Object -First 1
    if (-not $uninstaller) { throw 'installer did not place an uninstaller' }
    $uninstall = Start-Process -FilePath $uninstaller.FullName -ArgumentList '/S' -PassThru -Wait
    if ($uninstall.ExitCode -ne 0) {
      throw "uninstaller failed with exit code $($uninstall.ExitCode)"
    }
    if (Test-Path -LiteralPath $installedExe.FullName) {
      throw 'uninstaller left the application executable behind'
    }
    'Installer install/uninstall smoke passed'
  }
  'Windows upgrade/replacement and profile migration verification passed'
} finally {
  $env:QDL_REPLACEMENT_STAGE = $oldStage
}
