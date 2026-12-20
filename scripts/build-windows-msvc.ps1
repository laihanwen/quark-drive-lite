$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
Push-Location -LiteralPath $root
try {
  $targetDir = (& node -e "process.stdout.write(require('./scripts/build-env').target)")
  $targetStatus = $LASTEXITCODE
} finally {
  Pop-Location
}
if ($targetStatus -ne 0 -or -not $targetDir) {
  throw 'Unable to resolve the Rust target directory from scripts/build-env.js.'
}
$env:CARGO_TARGET_DIR = $targetDir

$hostLine = (& rustc -vV | Select-String -Pattern '^host:' | Select-Object -First 1).Line
if ($hostLine -notmatch 'x86_64-pc-windows-msvc') {
  throw 'Run this script with stable-x86_64-pc-windows-msvc (rustup override/toolchain and a local MSVC SDK).'
}

$rustcInfo = (& rustc -vV) -join "`n"
$cargoVersion = (& cargo --version)
$toolchainPath = Join-Path $root '.work\windows-msvc-toolchain.json'
New-Item -ItemType Directory -Force -Path (Split-Path -Parent $toolchainPath) | Out-Null

$vsWhere = Join-Path ${env:ProgramFiles(x86)} 'Microsoft Visual Studio\Installer\vswhere.exe'
$vsPath = if (Test-Path -LiteralPath $vsWhere) {
  & $vsWhere -latest -products * -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -property installationPath
}

if ($vsPath) {
  $toolchain = [ordered]@{
    backend = 'visual-studio-build-tools'
    rustc = $rustcInfo
    cargo = $cargoVersion
    visualStudio = $vsPath.Trim()
    targetDirectory = $targetDir
  }
  $toolchain | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $toolchainPath -Encoding UTF8

  Push-Location $root
  try {
    & node scripts/tauri.js build --no-bundle --target x86_64-pc-windows-msvc -- --locked
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    $binary = Join-Path $targetDir 'x86_64-pc-windows-msvc\release\quark-drive-lite-tauri.exe'
    if (-not (Test-Path -LiteralPath $binary)) {
      throw "MSVC build completed without the expected binary: $binary"
    }
    "MSVC binary: $binary"
    "MSVC toolchain record: $toolchainPath"
  } finally {
    Pop-Location
  }
  exit 0
}

# A user-level LLVM installation can link MSVC binaries without a machine-wide
# Visual Studio installation. cargo-xwin downloads the Microsoft CRT/SDK
# libraries into a user cache; no installer or system configuration changes.
$clangCl = Get-Command 'clang-cl.exe' -ErrorAction SilentlyContinue
$clang = Get-Command 'clang.exe' -ErrorAction SilentlyContinue
$lldLink = Get-Command 'lld-link.exe' -ErrorAction SilentlyContinue
$llvmAr = Get-Command 'llvm-ar.exe' -ErrorAction SilentlyContinue
if (-not $clangCl -or -not $clang -or -not $lldLink -or -not $llvmAr) {
  throw 'Install Visual Studio Build Tools with MSVC and Windows SDK, or a user-level LLVM toolchain plus cargo-xwin.'
}

$cargoXwinVersion = ''
try {
  $cargoXwin = Get-Command 'cargo-xwin.exe' -ErrorAction Stop
  $cargoXwinVersion = (& $cargoXwin.Source xwin --version 2>$null)
  if ($LASTEXITCODE -ne 0) { throw 'cargo-xwin unavailable' }
} catch {
  throw 'cargo-xwin is required for the portable LLVM MSVC backend: cargo install cargo-xwin --locked.'
}

$xwinCache = $env:XWIN_CACHE_DIR
if (-not $xwinCache) {
  $xwinCache = Join-Path $env:LOCALAPPDATA 'cargo-xwin'
}
$env:XWIN_CACHE_DIR = $xwinCache
$sysrootRoot = Join-Path $xwinCache 'windows-msvc-sysroot'
$sysrootCandidates = @(
  (Join-Path $sysrootRoot 'windows-msvc-sysroot'),
  $sysrootRoot
)
$msvcSysroot = $null
foreach ($candidate in $sysrootCandidates) {
  if (Test-Path -LiteralPath (Join-Path $candidate 'include')) {
    $msvcSysroot = $candidate
    break
  }
}
$sysLib = if ($msvcSysroot) {
  Join-Path $msvcSysroot 'lib\x86_64-unknown-windows-msvc'
}
if (-not $sysLib -or -not (Test-Path -LiteralPath (Join-Path $sysLib 'kernel32.lib'))) {
  throw "MSVC sysroot is missing. Run 'cargo xwin build --cross-compiler clang --target x86_64-pc-windows-msvc' once with network access to populate $xwinCache."
}

$clangDir = Split-Path -Parent $clangCl.Source
$env:PATH = "$clangDir;$env:PATH"
$env:LIB = if ($env:LIB) { "$sysLib;$env:LIB" } else { $sysLib }
$llvmRc = Join-Path $clangDir 'llvm-rc.exe'
if (-not (Test-Path -LiteralPath $llvmRc)) {
  throw "llvm-rc.exe is required for Windows resources: $llvmRc"
}
$rcWrapper = Join-Path $PSScriptRoot 'llvm-rc-utf8.cmd'
$env:RC_x86_64_pc_windows_msvc = $rcWrapper
$env:RC = $rcWrapper

$cargoHome = if ($env:CARGO_HOME) { $env:CARGO_HOME } else { Join-Path $env:USERPROFILE '.cargo' }
$remapDirs = @(
  @($root, '/src'),
  @($cargoHome, '/cargo'),
  @($targetDir, '/build')
)
$userFlags = @()
if ($env:CARGO_ENCODED_RUSTFLAGS) {
  $userFlags = @($env:CARGO_ENCODED_RUSTFLAGS -split [char]0x1f | Where-Object { $_ })
} elseif ($env:RUSTFLAGS) {
  $userFlags = @($env:RUSTFLAGS -split '\s+' | Where-Object { $_ })
}
$remapFlags = $remapDirs | ForEach-Object { "--remap-path-prefix=$($_[0])=$($_[1])" }
$env:CARGO_ENCODED_RUSTFLAGS = (@($userFlags) + @($remapFlags)) -join [char]0x1f

$toolchain = [ordered]@{
  backend = 'cargo-xwin-clang'
  rustc = $rustcInfo
  cargo = $cargoVersion
  cargoXwin = $cargoXwinVersion
  cargoXwinPath = $cargoXwin.Source
  clang = (& $clang.Source --version | Select-Object -First 1)
  clangCl = $clangCl.Source
  lldLink = $lldLink.Source
  llvmAr = $llvmAr.Source
  llvmRc = $llvmRc
  msvcSysroot = $msvcSysroot
  xwinCache = $xwinCache
  targetDirectory = $targetDir
}
$toolchain | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $toolchainPath -Encoding UTF8

Push-Location $root
try {
  & $cargoXwin.Source xwin build --cross-compiler clang --release --locked --target x86_64-pc-windows-msvc -p quark-drive-lite-tauri
  if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
} finally {
  Pop-Location
}

$binary = Join-Path $targetDir 'x86_64-pc-windows-msvc\release\quark-drive-lite-tauri.exe'
if (-not (Test-Path -LiteralPath $binary)) {
  throw "MSVC build completed without the expected binary: $binary"
}
"MSVC binary: $binary"
"MSVC toolchain record: $toolchainPath"
