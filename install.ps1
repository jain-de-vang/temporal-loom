$ErrorActionPreference = 'Stop'
$src = Split-Path -Parent $MyInvocation.MyCommand.Path
$dest = Join-Path $env:LOCALAPPDATA 'Programs\TemporalLoom'

Write-Host "Installing Temporal Loom (per-user, no administrator rights required)..." -ForegroundColor Cyan
New-Item -ItemType Directory -Force -Path $dest | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $dest 'relay') | Out-Null

$files = @(
  'temporal-loom.exe',
  'Start Temporal Loom.bat',
  'USER_GUIDE.md',
  'README.md',
  'ARCHITECTURE.md',
  'Uninstall Temporal Loom.bat'
)
foreach ($f in $files) {
  $p = Join-Path $src $f
  if (Test-Path $p) {
    Copy-Item -Force $p (Join-Path $dest $f)
  }
}
$relayDoc = Join-Path $src 'relay\DEPLOY.md'
if (Test-Path $relayDoc) {
  Copy-Item -Force $relayDoc (Join-Path $dest 'relay\DEPLOY.md')
}

# Create Desktop and Start Menu shortcuts
$shell = New-Object -ComObject WScript.Shell
$exe = Join-Path $dest 'temporal-loom.exe'
$targets = @(
  (Join-Path ([Environment]::GetFolderPath('Desktop')) 'Temporal Loom.lnk'),
  (Join-Path ([Environment]::GetFolderPath('Programs')) 'Temporal Loom.lnk')
)
foreach ($lnkPath in $targets) {
  $lnk = $shell.CreateShortcut($lnkPath)
  $lnk.TargetPath = $exe
  $lnk.Arguments = 'tray'
  $lnk.WorkingDirectory = $dest
  $lnk.Description = 'Temporal Loom — Background Multi-WAN Manager (System Tray)'
  $lnk.Save()
}

Write-Host ""
Write-Host "Installed successfully to: $dest" -ForegroundColor Green
Write-Host "Shortcuts created on your Desktop and Start Menu."
Write-Host "To uninstall later, run: $dest\Uninstall Temporal Loom.bat"
