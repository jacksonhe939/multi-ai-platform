@echo off
setlocal EnableExtensions EnableDelayedExpansion
chcp 65001 >nul
title Multi-AI Chat Launcher

cd /d "%~dp0"
set "PYTHONUTF8=1"

echo ========================================
echo   Multi-AI Chat - Real Mode Launcher
echo ========================================
echo.

echo [1/5] Checking Python...
python --version >nul 2>&1
if errorlevel 1 (
    echo [ERROR] Python not found in PATH.
    echo Install Python 3.11+ and try again.
    pause
    exit /b 1
)
echo [OK] Python detected.
echo.

echo [2/5] Checking dependencies...
python -c "import fastapi, uvicorn, websockets, playwright" >nul 2>&1
if errorlevel 1 (
    echo [WARN] Missing dependencies. Installing from requirements.txt...
    pip install -r requirements.txt
    if errorlevel 1 (
        echo [ERROR] Dependency installation failed.
        pause
        exit /b 1
    )
)
echo [OK] Dependencies ready.
echo.

echo [3/5] Checking Chrome...
set "CHROME_EXE=%ProgramFiles%\Google\Chrome\Application\chrome.exe"
if not exist "%CHROME_EXE%" set "CHROME_EXE=%ProgramFiles(x86)%\Google\Chrome\Application\chrome.exe"
if not exist "%CHROME_EXE%" (
    echo [ERROR] Chrome not found.
    echo Install Chrome and rerun this script.
    pause
    exit /b 1
)
echo [OK] Chrome found: %CHROME_EXE%
echo.

echo [4/5] Ensuring Chrome debug mode on port 9222...
set "PROFILE_DIR=%~dp0.chrome-debug-profile"
if not exist "%PROFILE_DIR%" mkdir "%PROFILE_DIR%"

set "CDP_READY="
for /f "tokens=5" %%a in ('netstat -ano ^| findstr /R /C:":9222 .*LISTENING"') do set "CDP_READY=1"

if defined CDP_READY (
    echo [OK] Port 9222 already listening. Reusing existing debug Chrome.
) else (
    echo [INFO] Launching Chrome in debug mode...
    start "" "%CHROME_EXE%" --remote-debugging-port=9222 --user-data-dir="%PROFILE_DIR%"
    timeout /t 3 /nobreak >nul
)
echo.
echo [TIP] Keep ChatGPT and Gemini signed in within this debug Chrome profile.
echo.

echo [5/5] Starting backend...
echo Frontend:  http://localhost:8001
echo WebSocket: ws://localhost:8001/ws
echo.
python backend_real.py

echo.
echo [INFO] Server stopped.
pause
