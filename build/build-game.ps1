param(
    [string]$GameRoot = (Join-Path ([Environment]::GetFolderPath('MyDocuments')) 'ChatGPT\Кровь на часовой башне'),
    [string]$Godot = $env:GODOT_BIN
)
$ErrorActionPreference = 'Stop'
if (!$Godot) {
    $Godot = Join-Path ([Environment]::GetFolderPath('Desktop')) 'Godot_v4.7.2-stable_win64.exe'
}
if (!(Test-Path -LiteralPath $Godot -PathType Leaf)) { throw 'Set GODOT_BIN to Godot 4.7.2 executable.' }
if (!(Test-Path -LiteralPath (Join-Path $GameRoot 'project.godot'))) { throw 'Set GameRoot to the game project directory.' }
$destination = Join-Path (Split-Path $PSScriptRoot -Parent) 'docs\game'
New-Item -ItemType Directory -Force $destination | Out-Null
$index = Join-Path $destination 'index.html'
$arguments = '--headless --path "' + $GameRoot + '" --export-release Web "' + $index + '"'
$process = Start-Process -FilePath $Godot -ArgumentList $arguments -WorkingDirectory $GameRoot -WindowStyle Hidden -Wait -PassThru
if ($process.ExitCode -ne 0) { throw "Godot export failed: $($process.ExitCode)" }
foreach ($name in @('index.html','index.js','index.wasm','index.pck')) {
    if (!(Test-Path -LiteralPath (Join-Path $destination $name))) { throw "Missing export: $name" }
}
$html = [IO.File]::ReadAllText($index)
$html = $html.Replace('<script src="index.js"></script>', '<script src="../godot-bridge.bundle.js"></script>' + "`n" + '<script src="index.js"></script>')
if (!$html.Contains('godot-bridge.bundle.js')) { throw 'Could not inject browser transport.' }
[IO.File]::WriteAllText($index, $html, [Text.UTF8Encoding]::new($false))
Get-ChildItem -LiteralPath $destination -File | Where-Object Length -ge 100MB | ForEach-Object { throw "GitHub file size limit exceeded: $($_.Name)" }
Write-Host 'Web game export ready.'
