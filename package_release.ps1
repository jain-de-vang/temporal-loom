$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
$root = Split-Path -Parent $MyInvocation.MyCommand.Path
$dist = Join-Path $root 'dist\TemporalLoom-win64'
$zip = Join-Path $root 'dist\TemporalLoom-v1.0.0-alpha.2-win64.zip'

if (Test-Path $dist) { Remove-Item -Recurse -Force $dist }
if (Test-Path $zip) { Remove-Item -Force $zip }
New-Item -ItemType Directory -Force -Path $dist | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $dist 'relay') | Out-Null

Copy-Item (Join-Path $root 'target\release\temporal-loom.exe') $dist
Copy-Item (Join-Path $root 'Start Temporal Loom.bat') $dist
Copy-Item (Join-Path $root 'USER_GUIDE.md') $dist
Copy-Item (Join-Path $root 'README.md') $dist
Copy-Item (Join-Path $root 'ARCHITECTURE.md') $dist
Copy-Item (Join-Path $root 'relay\DEPLOY.md') (Join-Path $dist 'relay\DEPLOY.md')

Compress-Archive -Path "$dist\*" -DestinationPath $zip -Force
Write-Output "Created portable release package: $zip"
Get-Item $zip | Select-Object FullName, Length
