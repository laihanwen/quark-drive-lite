$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot

$hostLine = (& rustc -vV | Select-String -Pattern '^host:' | Select-Object -First 1).Line
if ($hostLine -notmatch 'x86_64-pc-windows-msvc') {
  throw 'Run this script with stable-x86_64-pc-windows-msvc (rustup override/toolchain and Visual Studio Build Tools or equivalent MSVC SDK).'
}

$vsWhere = Join-Path ${env:ProgramFiles(x86)} 'Microsoft Visual Studio\Installer\vswhere.exe'
$vsPath = if (Test-Path -LiteralPath $vsWhere) {
  & $vsWhere -latest -products * -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -property installationPath
}
if (-not $vsPath) {
  throw 'Visual Studio Build Tools with MSVC x64 tools and Windows SDK are required.'
}

$toolchain = [ordered]@{
  rustc = (& rustc -vV)
  cargo = (& cargo --version)
  visualStudio = $vsPath.Trim()
}
$toolchainPath = Join-Path $root '.work\windows-msvc-toolchain.json'
New-Item -ItemType Directory -Force -Path (Split-Path -Parent $toolchainPath) | Out-Null
$toolchain | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $toolchainPath -Encoding UTF8

Push-Location $root
try {
  & node scripts/tauri.js build --no-bundle -- --locked
  if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
  "MSVC toolchain record: $toolchainPath"
} finally {
  Pop-Location
}
