param(
  [Parameter(Mandatory = $true)]
  [string[]]$Path,
  [string]$PfxPath = $env:QDL_WINDOWS_CERT_PFX,
  [string]$PfxPassword = $env:QDL_WINDOWS_CERT_PASSWORD,
  [string]$TimestampServer = 'http://timestamp.digicert.com',
  [switch]$RequireTrusted
)

$ErrorActionPreference = 'Stop'
if (-not $PfxPath -or -not (Test-Path -LiteralPath $PfxPath)) {
  throw 'QDL_WINDOWS_CERT_PFX must point to a code-signing PFX certificate.'
}
if (-not $PfxPassword) {
  throw 'QDL_WINDOWS_CERT_PASSWORD is required for non-interactive signing.'
}

$resolvedPfx = (Resolve-Path -LiteralPath $PfxPath).Path
$secure = ConvertTo-SecureString -String $PfxPassword -AsPlainText -Force
$existingThumbprints = @(Get-ChildItem -Path 'Cert:\CurrentUser\My' -ErrorAction SilentlyContinue |
  ForEach-Object { $_.Thumbprint })
$imported = @(Import-PfxCertificate `
  -FilePath $resolvedPfx `
  -Password $secure `
  -CertStoreLocation 'Cert:\CurrentUser\My')
$newPrivateKeys = @($imported | Where-Object {
  $_.HasPrivateKey -and $_.Thumbprint -notin $existingThumbprints
})
$codeSigningOid = '1.3.6.1.5.5.7.3.3'
$eligible = @($imported | Where-Object {
  if (-not $_.HasPrivateKey) { return $false }
  $oids = @($_.EnhancedKeyUsageList | ForEach-Object { $_.ObjectId.Value })
  return $oids.Count -eq 0 -or $oids -contains $codeSigningOid
})
if ($eligible.Count -ne 1) {
  foreach ($item in $newPrivateKeys) {
    Remove-Item -LiteralPath ("Cert:\CurrentUser\My\" + $item.Thumbprint) -Force -ErrorAction SilentlyContinue
  }
  throw "Expected exactly one eligible code-signing certificate with a private key; found $($eligible.Count)."
}
$certificate = $eligible[0]

try {
  foreach ($item in $Path) {
    $resolved = (Resolve-Path -LiteralPath $item).Path
    $extension = [IO.Path]::GetExtension($resolved).ToLowerInvariant()
    if ($extension -notin @('.exe', '.msi', '.ps1', '.dll')) {
      throw "Unsupported Authenticode artifact: $resolved"
    }
    $result = Set-AuthenticodeSignature `
      -FilePath $resolved `
      -Certificate $certificate `
      -HashAlgorithm SHA256 `
      -TimestampServer $TimestampServer
    if (-not $result.SignerCertificate -or
        $result.SignerCertificate.Thumbprint -ne $certificate.Thumbprint) {
      throw "Signature verification failed for $resolved"
    }
    if ($RequireTrusted -and $result.Status -ne 'Valid') {
      throw "Signature is not trusted for ${resolved}: $($result.Status)"
    }
    if (-not $result.TimeStamperCertificate) {
      throw "Timestamp is missing for $resolved"
    }
    "Signed: $resolved ($($result.Status))"
  }
} finally {
  foreach ($item in $newPrivateKeys) {
    Remove-Item -LiteralPath ("Cert:\CurrentUser\My\" + $item.Thumbprint) -Force -ErrorAction SilentlyContinue
  }
}
