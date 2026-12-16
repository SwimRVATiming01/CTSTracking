# Makes "CTS Announcer" in the Start menu and in Startup (current user),
# running the helper with its tray icon: pyw -3.13 announcer_helper.py
# Safe to run again. -TestDir puts both shortcuts in that folder instead.
param([string]$TestDir = "", [string]$Pyw = "")
$here = $PSScriptRoot
$pyw = $Pyw
if (-not $pyw) { $pyw = (Get-Command pyw -ErrorAction SilentlyContinue).Source }
foreach ($c in @("$env:WINDIR\pyw.exe", "$env:LOCALAPPDATA\Programs\Python\Launcher\pyw.exe")) {
    if (-not $pyw -and (Test-Path $c)) { $pyw = $c } }
if (-not $pyw) { Write-Host "pyw was not found. Install Python 3.13 from python.org first."; exit 1 }
$dirs = if ($TestDir) { @($TestDir) } else {
    @([Environment]::GetFolderPath('Programs'), [Environment]::GetFolderPath('Startup')) }
$w = New-Object -ComObject WScript.Shell
foreach ($dir in $dirs) {
    $s = $w.CreateShortcut((Join-Path $dir 'CTS Announcer.lnk'))
    $s.TargetPath = $pyw
    $s.Arguments = '-3.13 "' + (Join-Path $here 'announcer_helper.py') + '"'
    $s.WorkingDirectory = $here
    $s.Description = 'PA announcer helper (tray icon)'
    $s.Save()
    Write-Host ('Made ' + $s.FullName)
}
