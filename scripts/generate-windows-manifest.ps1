param(
  [Parameter(Mandatory = $true)]
  [string[]]$Path,
  [Parameter(Mandatory = $true)]
  [string]$Version,
  [Parameter(Mandatory = $true)]
  [string]$Output
)

$ErrorActionPreference = 'Stop'
$artifacts = @()
foreach ($item in $Path) {
  $resolved = (Resolve-Path -LiteralPath $item).Path
  $file = Get-Item -LiteralPath $resolved
  $signature = $null
  if ($file.Extension.ToLowerInvariant() -in @('.exe', '.msi', '.dll')) {
    $sig = Get-AuthenticodeSignature -LiteralPath $resolved
    $signature = if ($sig.SignerCertificate) {
      [ordered]@{
        status = [string]$sig.Status
        subject = $sig.SignerCertificate.Subject
        thumbprint = $sig.SignerCertificate.Thumbprint
        signingAlgorithm = if ($sig.SignerCertificate.SignatureAlgorithm) {
          [string]$sig.SignerCertificate.SignatureAlgorithm.FriendlyName
        } else { '' }
        timestamped = [bool]$sig.TimeStamperCertificate
      }
    } else { $null }
  }
  $artifacts += [ordered]@{
    name = $file.Name
    bytes = $file.Length
    sha256 = (Get-FileHash -LiteralPath $resolved -Algorithm SHA256).Hash
    authenticode = $signature
  }
}

$cargo = (& cargo --version)
$rustc = (& rustc -vV)
$manifest = [ordered]@{
  schemaVersion = 1
  version = $Version
  generatedAt = [DateTime]::UtcNow.ToString('o')
  cargo = $cargo.Trim()
  rustc = @($rustc)
  artifacts = $artifacts
}
$outputPath = if ([IO.Path]::IsPathRooted($Output)) {
  $Output
} else {
  Join-Path (Get-Location).Path $Output
}
$outputParent = Split-Path -Parent $outputPath
if ($outputParent) {
  New-Item -ItemType Directory -Force -Path $outputParent | Out-Null
}
$manifest | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath $outputPath -Encoding UTF8
"Windows release manifest: $outputPath"
