@echo off
rem Makes "CTS Announcer" in the Start menu and starts it with Windows
rem (current user). Run once from the announcer folder; safe to run again.
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0install_shortcuts.ps1"
echo.
echo Start it now from Start menu ^> CTS Announcer (it also starts at each logon).
pause
