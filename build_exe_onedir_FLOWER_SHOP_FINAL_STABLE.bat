@echo off
setlocal EnableExtensions
cd /d "%~dp0"

title Flower Shop ERP - FINAL STABLE ONEDIR

echo ========================================
echo Flower Shop ERP - FINAL STABLE BUILD
echo No tax - Empty DB - POS - Purchases - Returns - HR - Print
echo ========================================
echo.

where python >nul 2>nul
if errorlevel 1 (
    echo ERROR: Python is not installed or not found in PATH.
    echo Install Python 3.11 or 3.12, then run this file again.
    pause
    exit /b 1
)

if not exist "launcher_erp.py" (
    echo ERROR: launcher_erp.py not found.
    pause
    exit /b 1
)

if not exist "main_erp_deploy_ready.py" (
    echo ERROR: main_erp_deploy_ready.py not found.
    pause
    exit /b 1
)

if not exist "requirements_deploy.txt" (
    echo ERROR: requirements_deploy.txt not found.
    pause
    exit /b 1
)

echo Cleaning previous build files...
if exist ".venv" rmdir /s /q ".venv"
if exist "build" rmdir /s /q "build"
if exist "dist" rmdir /s /q "dist"
if exist "FlowerShopERP.spec" del /q "FlowerShopERP.spec"

echo Creating virtual environment...
python -m venv .venv
if errorlevel 1 goto FAILED

call ".venv\Scripts\activate.bat"
if errorlevel 1 goto FAILED

echo Installing requirements...
python -m pip install --upgrade pip
if errorlevel 1 goto FAILED
python -m pip install -r "requirements_deploy.txt"
if errorlevel 1 goto FAILED
python -m pip install pyinstaller
if errorlevel 1 goto FAILED

echo Running syntax check...
python -m py_compile "main_erp_deploy_ready.py"
if errorlevel 1 goto FAILED
python -m py_compile "launcher_erp.py"
if errorlevel 1 goto FAILED

echo Building EXE onedir...
python -m PyInstaller --noconfirm --clean --onedir --windowed --name "FlowerShopERP" --collect-submodules fastapi --collect-submodules starlette --collect-submodules pydantic --collect-submodules sqlalchemy --collect-submodules uvicorn --hidden-import uvicorn.logging --hidden-import uvicorn.config --hidden-import uvicorn.loops.auto --hidden-import uvicorn.protocols.http.auto --hidden-import uvicorn.protocols.websockets.auto --hidden-import uvicorn.lifespan.on "launcher_erp.py"
if errorlevel 1 goto FAILED

echo.
echo ========================================
echo BUILD DONE SUCCESSFULLY
echo Run:
echo dist\FlowerShopERP\FlowerShopERP.exe
echo ========================================
echo.
pause
exit /b 0

:FAILED
echo.
echo ========================================
echo BUILD FAILED
echo Delete .venv, build, dist and run again.
echo ========================================
echo.
pause
exit /b 1
