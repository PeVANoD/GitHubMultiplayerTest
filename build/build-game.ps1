param(
    [string]$GameRoot = (Join-Path ([Environment]::GetFolderPath('MyDocuments')) 'ChatGPT\Кровь на часовой башне'),
    [string]$Godot = $env:GODOT_BIN,
    [string]$OutputRoot
)
$ErrorActionPreference = 'Stop'
if (!$Godot) {
    $Godot = Join-Path ([Environment]::GetFolderPath('Desktop')) 'Godot_v4.7.2-stable_win64.exe'
}
if (!(Test-Path -LiteralPath $Godot -PathType Leaf)) { throw 'Set GODOT_BIN to Godot 4.7.2 executable.' }
if (!(Test-Path -LiteralPath (Join-Path $GameRoot 'project.godot'))) { throw 'Set GameRoot to the game project directory.' }
$repo = Split-Path $PSScriptRoot -Parent
$docs = Join-Path $repo 'docs'
if (!$OutputRoot) { $OutputRoot = $docs }
$OutputRoot = [IO.Path]::GetFullPath($OutputRoot)
$destination = Join-Path $OutputRoot 'game'
New-Item -ItemType Directory -Force $destination | Out-Null
$index = Join-Path $destination 'index.html'
$arguments = '--headless --path "' + $GameRoot + '" --export-release Web "' + $index + '"'
$process = Start-Process -FilePath $Godot -ArgumentList $arguments -WorkingDirectory $GameRoot -WindowStyle Hidden -Wait -PassThru
if ($process.ExitCode -ne 0) { throw "Godot export failed: $($process.ExitCode)" }
foreach ($name in @('index.html','index.js','index.wasm','index.pck')) {
    if (!(Test-Path -LiteralPath (Join-Path $destination $name))) { throw "Missing export: $name" }
}
$html = [IO.File]::ReadAllText($index)
$customShell = $html.Contains('const config = ') -and $html.Contains('onProgress(current, total)') -and $html.Contains('id="loading"')
$fontSource = Join-Path $GameRoot 'assets/fonts/Unbounded.ttf'
if (!(Test-Path -LiteralPath $fontSource)) { throw 'Loading font is missing.' }
Copy-Item -LiteralPath $fontSource -Destination (Join-Path $destination 'loading-font.ttf') -Force
if (!$customShell) {
    $loadingStyle = [IO.File]::ReadAllText((Join-Path $PSScriptRoot 'loading-style.css'))
    $html = $html.Replace('</head>', '<style>' + $loadingStyle + '</style></head>')
    $html = $html.Replace('<progress id="status-progress"></progress>', '<div id="status-caption" role="status">Загрузка игры</div><progress id="status-progress" max="100" value="0" data-busy="true" aria-label="Загрузка игры"></progress><div id="status-detail" aria-live="polite">Подготовка…</div>')
    # Godot reads onProgress when the engine is constructed.
    $progressSetup = @'
GODOT_CONFIG.onProgress = function (current, total) {
  const bar = document.getElementById("status-progress");
  const detail = document.getElementById("status-detail");
  if (total > 0) {
    delete bar.dataset.busy;
    bar.max = total;
    bar.value = current;
    detail.textContent = Math.min(100, Math.floor(current / total * 100)) + "%";
  } else {
    bar.dataset.busy = "true";
    detail.textContent = "Подготовка…";
  }
};
'@
    $html = $html.Replace('const engine = new Engine(GODOT_CONFIG);', $progressSetup + [Environment]::NewLine + 'const engine = new Engine(GODOT_CONFIG);')
    $callbackPattern = "(?s)'onProgress': function \(current, total\) \{.*?\r?\n\s*\},"
    if (![regex]::IsMatch($html, $callbackPattern)) { throw 'Godot progress callback was not found.' }
    $html = [regex]::Replace($html, $callbackPattern, "'onProgress': GODOT_CONFIG.onProgress,")
    $html = $html.Replace("statusProgress.style.display = mode", "document.getElementById('status-caption').hidden = mode === 'notice';" + [Environment]::NewLine + "        statusProgress.style.display = mode")
} elseif (!$html.Contains('id="loading"') -or !$html.Contains('id="track"') -or !$html.Contains('id="fill"')) {
    throw 'The custom Web loading shell is missing its progress controls.'
}
$html = $html.Replace('<html lang="en">', '<html lang="ru">')
$versionLine = Select-String -LiteralPath (Join-Path $GameRoot 'project.godot') -Pattern '^config/version="([^"]+)"'
if (!$versionLine) { throw 'Game version is missing.' }
$version = $versionLine.Matches[0].Groups[1].Value
$packHash = (Get-FileHash -LiteralPath (Join-Path $destination 'index.pck') -Algorithm SHA256).Hash.Substring(0, 16).ToLowerInvariant()
# The pack URL changes with its contents, preventing stale browser cache reuse.
if ($customShell) {
    $stamp = 'config.mainPack = "index.pck?v=' + $packHash + '"; config.fileSizes[config.mainPack] = config.fileSizes["index.pck"];'
    if (!$html.Contains('const engine = new Engine(config);')) { throw 'Godot engine configuration was not found.' }
    $html = $html.Replace('const engine = new Engine(config);', $stamp + [Environment]::NewLine + 'const engine = new Engine(config);')
} else {
    $stamp = 'GODOT_CONFIG.mainPack = "index.pck?v=' + $packHash + '"; GODOT_CONFIG.fileSizes[GODOT_CONFIG.mainPack] = GODOT_CONFIG.fileSizes["index.pck"];'
    if (!$html.Contains('const engine = new Engine(GODOT_CONFIG);')) { throw 'Godot engine configuration was not found.' }
    $html = $html.Replace('const engine = new Engine(GODOT_CONFIG);', $stamp + [Environment]::NewLine + 'const engine = new Engine(GODOT_CONFIG);')
}
$html = $html.Replace('</head>', '<meta name="clocktower-version" content="' + $version + '"></head>')
$html = $html.Replace('<script src="index.js"></script>', '<script src="../godot-bridge.bundle.js"></script>' + "`n" + '<script src="index.js"></script>')
$html = $html.Replace('</head>', '<style>html,body,#canvas{margin:0;padding:0;width:100%;height:100%;height:100dvh;overflow:hidden}body{overscroll-behavior:none;touch-action:none;-webkit-user-select:none;user-select:none}#canvas{display:block;position:fixed;inset:0;touch-action:none}</style></head>')
if (!$html.Contains('godot-bridge.bundle.js') -or !$html.Contains('100dvh')) { throw 'Could not inject browser transport or responsive canvas layout.' }
[IO.File]::WriteAllText($index, $html, [Text.UTF8Encoding]::new($false))
$bridge = Join-Path $repo 'node_modules/.bin/esbuild.cmd'
if (!(Test-Path -LiteralPath $bridge)) { throw 'Install the browser bridge dependencies with npm ci.' }
& $bridge (Join-Path $repo 'web-src/godot-bridge.js') --bundle --platform=browser "--outfile=$(Join-Path $OutputRoot 'godot-bridge.bundle.js')"
if ($LASTEXITCODE -ne 0) { throw 'Browser bridge build failed.' }
$landing = [IO.File]::ReadAllText((Join-Path $docs 'index.html'))
$landing = [regex]::Replace($landing, '(?i)v\d+(?:\.\d+)+(?=</(?:title|small)>)', { param($match) $match.Value.Substring(0, 1) + $version })
[IO.File]::WriteAllText((Join-Path $OutputRoot 'index.html'), $landing, [Text.UTF8Encoding]::new($false))
Get-ChildItem -LiteralPath $destination -File | Where-Object Length -ge 100MB | ForEach-Object { throw "GitHub file size limit exceeded: $($_.Name)" }
Write-Host 'Web game export ready.'
