$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
function Invoke-CheckedGit {
    & git @args
    if ($LASTEXITCODE -ne 0) { throw "Git failed: $args" }
}
& npm.cmd run build
if ($LASTEXITCODE -ne 0) { throw 'Client build failed.' }
Invoke-CheckedGit add -A
& git diff --cached --quiet
if ($LASTEXITCODE -eq 1) { Invoke-CheckedGit commit -m 'Update multiplayer test' }
Invoke-CheckedGit push -u origin pevanod
Write-Host 'GitHub Actions will deploy the client to Pages. Check the Actions tab for status.'
