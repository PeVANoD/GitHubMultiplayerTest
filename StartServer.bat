@echo off
powershell.exe -NoProfile -Command "$p=Join-Path ([Environment]::GetFolderPath('Desktop')) 'Blood on the Clocktower.lnk'; if(Test-Path -LiteralPath $p){Start-Process -FilePath $p}else{Write-Host 'Game shortcut not found.'; exit 1}"
if errorlevel 1 pause
