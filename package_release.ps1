$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
$root = Split-Path -Parent $MyInvocation.MyCommand.Path
$dist = Join-Path $root 'dist\TemporalLoom-win64'
$zip = Join-Path $root 'dist\TemporalLoom-v1.1.0-alpha.3-win64.zip'

if (Test-Path $dist) { Remove-Item -Recurse -Force $dist }
if (Test-Path $zip) { Remove-Item -Force $zip }
New-Item -ItemType Directory -Force -Path $dist | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $dist 'relay') | Out-Null

$copyList = @(
  'target\release\temporal-loom.exe',
  'Start Temporal Loom.bat',
  'Install Temporal Loom.bat',
  'Uninstall Temporal Loom.bat',
  'install.ps1',
  'USER_GUIDE.md',
  'README.md',
  'ARCHITECTURE.md',
  'TRAFFIC_ARCHITECTURE.md'
)
foreach ($rel in $copyList) {
  Copy-Item (Join-Path $root $rel) $dist
}
Copy-Item (Join-Path $root 'relay\DEPLOY.md') (Join-Path $dist 'relay\DEPLOY.md')

Compress-Archive -Path "$dist\*" -DestinationPath $zip -Force
Write-Output "Created portable release package: $zip"
Get-Item $zip | Select-Object FullName, Length
