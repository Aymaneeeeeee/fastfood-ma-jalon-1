@echo off
setlocal
title FastFood.ma - Installation et lancement
cd /d "%~dp0"
powershell.exe -NoLogo -NoProfile -ExecutionPolicy Bypass -File "%~dp0tools\start_windows.ps1"
if errorlevel 1 (
    echo.
    echo Installation ou lancement impossible. Consultez le message ci-dessus.
    pause
    exit /b 1
)
endlocal
