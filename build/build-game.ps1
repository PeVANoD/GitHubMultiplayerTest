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
$fontSource = Join-Path $GameRoot 'assets/fonts/Unbounded.ttf'
if (!(Test-Path -LiteralPath $fontSource)) { throw 'Loading font is missing.' }
Copy-Item -LiteralPath $fontSource -Destination (Join-Path $destination 'loading-font.ttf') -Force
$loadingStyle = [IO.File]::ReadAllText((Join-Path $PSScriptRoot 'loading-style.css'))
$html = $html.Replace('</head>', '<style>' + $loadingStyle + '</style></head>')
$html = $html.Replace('<progress id="status-progress"></progress>', '<div id="status-caption" role="status">Подключение</div><progress id="status-progress"></progress>')
$html = $html.Replace("statusProgress.style.display = mode", "document.getElementById('status-caption').hidden = mode === 'notice';" + [Environment]::NewLine + "        statusProgress.style.display = mode")
$html = $html.Replace('<html lang="en">', '<html lang="ru">')
$versionLine = Select-String -LiteralPath (Join-Path $GameRoot 'project.godot') -Pattern '^config/version="([^"]+)"'
if (!$versionLine) { throw 'Game version is missing.' }
$version = $versionLine.Matches[0].Groups[1].Value
$packHash = (Get-FileHash -LiteralPath (Join-Path $destination 'index.pck') -Algorithm SHA256).Hash.Substring(0, 16).ToLowerInvariant()
# The pack URL changes with its contents, preventing stale browser cache reuse.
$stamp = 'GODOT_CONFIG.mainPack = "index.pck?v=' + $packHash + '"; GODOT_CONFIG.fileSizes[GODOT_CONFIG.mainPack] = GODOT_CONFIG.fileSizes["index.pck"];'
if (!$html.Contains('const engine = new Engine(GODOT_CONFIG);')) { throw 'Godot engine configuration was not found.' }
$html = $html.Replace('const engine = new Engine(GODOT_CONFIG);', $stamp + [Environment]::NewLine + 'const engine = new Engine(GODOT_CONFIG);')
$html = $html.Replace('</head>', '<meta name="clocktower-version" content="' + $version + '"></head>')
$html = $html.Replace('<script src="index.js"></script>', '<script src="../godot-bridge.bundle.js"></script>' + "`n" + '<script src="index.js"></script>')
$html = $html.Replace('</head>', '<style>html,body,#canvas{margin:0;padding:0;width:100%;height:100%;height:100dvh;overflow:hidden}body{overscroll-behavior:none;touch-action:none;-webkit-user-select:none;user-select:none}#canvas{display:block;position:fixed;inset:0;touch-action:none}</style></head>')
if (!$html.Contains('godot-bridge.bundle.js') -or !$html.Contains('100dvh')) { throw 'Could not inject browser transport or responsive canvas layout.' }
[IO.File]::WriteAllText($index, $html, [Text.UTF8Encoding]::new($false))
Get-ChildItem -LiteralPath $destination -File | Where-Object Length -ge 100MB | ForEach-Object { throw "GitHub file size limit exceeded: $($_.Name)" }
Write-Host 'Web game export ready.'
