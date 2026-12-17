[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'
$root = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..'))

Push-Location $root
try {
  & cargo fmt --all -- --check
  if ($LASTEXITCODE -ne 0) { throw "cargo fmt check failed with exit code $LASTEXITCODE" }

  & node scripts/rust.js clippy --all-targets -- -D warnings
  if ($LASTEXITCODE -ne 0) { throw "Clippy failed with exit code $LASTEXITCODE" }

  & node scripts/rust.js test
  if ($LASTEXITCODE -ne 0) { throw "Workspace tests failed with exit code $LASTEXITCODE" }
} finally {
  Pop-Location
}
