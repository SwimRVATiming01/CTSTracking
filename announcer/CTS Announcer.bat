@echo off
rem Starts the PA announcer helper with its tray icon (no window).
rem Same as the Start menu entry. For a window with the log, use:
rem     py -3.13 announcer_helper.py --console
cd /d "%~dp0"
start "" pyw -3.13 "%~dp0announcer_helper.py"
