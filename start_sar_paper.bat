@echo off
setlocal
cd /d "%~dp0" || exit /b 1
if not exist ".venv\Scripts\python.exe" (
    echo Missing project Python environment: .venv
    pause
    exit /b 1
)
echo SAR E/F paper monitor - public market data only. Ctrl+C to stop.
".venv\Scripts\python.exe" -m scripts.run_sar_ef --watch
if errorlevel 1 pause
