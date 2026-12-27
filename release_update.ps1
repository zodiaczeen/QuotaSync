param(
  [Parameter(Mandatory=$true)][string]$Version,
  [string]$Notes = "Maintenance update and improvements."
)

$ErrorActionPreference = "Stop"
$Root = "D:\github\cocbot\QuotaSync"
Set-Location $Root

$VerClean = $Version.TrimStart("v")
$Tag = "v$VerClean"

Write-Host "Updating version.py to $VerClean ..."
$vFile = Join-Path $Root "version.py"
$content = Get-Content $vFile -Raw
$content = $content -replace 'APP_VERSION\s*=\s*"[^"]+"', "APP_VERSION = `"$VerClean`""
Set-Content -Path $vFile -Value $content -Encoding UTF8

Write-Host "Stopping any running QuotaSync.exe before rebuild ..."
Stop-Process -Name "QuotaSync" -Force -ErrorAction SilentlyContinue
Start-Sleep -Milliseconds 600

Write-Host "Rebuilding QuotaSync.exe ..."
& (Join-Path $Root "build_exe.ps1")
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

$Exe = Join-Path $Root "dist\QuotaSync.exe"
if (-not (Test-Path $Exe)) {
  Write-Error "Build output missing: $Exe"
  exit 1
}

git add -A
git commit -m "Release $Tag"
git push origin main

gh release create $Tag $Exe --title "QuotaSync $Tag" --notes $Notes
Write-Host "PUBLISHED $Tag! Running QuotaSync apps will auto-update & restart automatically."
Start-Process -FilePath "explorer.exe" -ArgumentList $Exe
