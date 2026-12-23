$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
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
$env:GIT_TERMINAL_PROMPT = '0'
$env:GCM_INTERACTIVE = 'never'
$credential = "protocol=https`nhost=github.com`n`n" | git credential fill 2>$null
$token = ($credential | Where-Object { $_ -like 'password=*' }) -replace '^password=',''
if (-not $token) { throw 'GitHub authorization unavailable. Enable Pages in repository settings.' }
$headers = @{ Authorization = "Bearer $token"; 'User-Agent' = 'MultiplayerTest'; Accept = 'application/vnd.github+json' }
$remote = (git remote get-url origin).Trim()
if ($remote -notmatch 'github.com[/:]([^/]+)/([^/.]+)') { throw 'Unsupported GitHub remote.' }
$repo = "$($Matches[1])/$($Matches[2])"
$endpoint = "https://api.github.com/repos/$repo/pages"
$body = @{ source = @{ branch = 'pevanod'; path = '/docs' } } | ConvertTo-Json -Depth 4
try {
    $null = Invoke-RestMethod $endpoint -Headers $headers
    Invoke-RestMethod $endpoint -Method Put -Headers $headers -ContentType 'application/json' -Body $body | Out-Null
} catch {
    if ($_.Exception.Response.StatusCode -eq 404) {
        Invoke-RestMethod $endpoint -Method Post -Headers $headers -ContentType 'application/json' -Body $body | Out-Null
    } else { throw }
}
Write-Host "Pages configured for $repo. Deployment may take a few minutes."
