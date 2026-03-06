@echo off
setlocal EnableExtensions
chcp 65001 >nul
cls
color 0C

echo ========================================
echo   Multi-AI Chat - Port Cleanup
echo ========================================
echo.

call :kill_port 8000
call :kill_port 8001
call :kill_port 9222

echo.
echo ========================================
echo   Cleanup finished
echo ========================================
echo.
echo Next step:
echo   start-fixed.bat
echo.
pause
exit /b 0

:kill_port
set "TARGET_PORT=%~1"
echo [CLEAN] Checking port %TARGET_PORT%...
set "FOUND="
for /f "tokens=5" %%p in ('netstat -ano ^| findstr /R /C:":%TARGET_PORT% .*LISTENING"') do (
    set "FOUND=1"
    echo   - Killing PID %%p on port %TARGET_PORT%
    taskkill /F /PID %%p >nul 2>&1
)
if not defined FOUND echo   - No process is listening on %TARGET_PORT%.
exit /b 0
