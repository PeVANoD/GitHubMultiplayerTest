@echo off
cd /d "%~dp0"
where node >nul 2>nul || (echo Install Node.js LTS first. & pause & exit /b 1)
where npm >nul 2>nul || (echo npm not found. & pause & exit /b 1)
call npm.cmd ci
if errorlevel 1 (echo Setup failed. & pause & exit /b 1)
call npm.cmd run build
if errorlevel 1 (echo Build failed. & pause & exit /b 1)
echo Setup complete.
pause
