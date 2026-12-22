@echo off
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0Configurar_Ruta.ps1"
if errorlevel 1 (pause & exit /b 1)
start "" "%~dp0LOGISTICA360.pbip"
