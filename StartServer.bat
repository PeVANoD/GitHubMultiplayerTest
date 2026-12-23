@echo off
cd /d "%~dp0"
set "PATH=%~dp0node_modules\node\bin;%PATH%"
node launcher.js start --open
pause
