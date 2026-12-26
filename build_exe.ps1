$ErrorActionPreference = "Stop"
$Root = "D:\github\cocbot\QuotaSync"
$Py = "D:\github\new ai attck\BaseLens\.venv\Scripts\python.exe"

Set-Location $Root
Write-Host "Building standalone QuotaSync.exe ..."
& $Py -m PyInstaller `
  --noconfirm `
  --clean `
  --onefile `
  --windowed `
  --name QuotaSync `
  --add-data "ui;ui" `
  --collect-data certifi `
  app.py

if ($LASTEXITCODE -ne 0) {
  Write-Error "PyInstaller build failed with exit code $LASTEXITCODE"
  exit $LASTEXITCODE
}

$Exe = Join-Path $Root "dist\QuotaSync.exe"
if (-not (Test-Path $Exe)) {
  Write-Error "Expected output exe missing: $Exe"
  exit 1
}
$SizeMB = [Math]::Round((Get-Item $Exe).Length / 1MB, 2)
Write-Host "SUCCESS: $Exe ($SizeMB MB)"
