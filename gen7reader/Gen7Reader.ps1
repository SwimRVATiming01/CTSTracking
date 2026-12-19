# Gen7Reader.ps1 v1.0.0 - read-only: what event/round/heat GEN7 is on, and whether it shows "Ready for Start".
# Reads the GEN7 Swimming window through Windows UI Automation (nothing installed, nothing clicked).
# Writes one line per change to -Log:   time | pc | event | round | heat | ready | session | race | event text
# Optional -Server http://host:5000 : also POSTs each change to /api/gen7reader (failures ignored).
# v1 scope (2026-12-19): event, round, heat, ready. Clock/FINISHED/lane times are for later.
param([string]$Log = "", [string]$Server = "", [double]$Every = 0.5, [string]$Title = "Gen7 Swimming")

$Version = "1.0.0"
Add-Type -AssemblyName UIAutomationClient, UIAutomationTypes
$AE = [System.Windows.Automation.AutomationElement]
$TW = [System.Windows.Automation.TreeWalker]::RawViewWalker

function Get-Value($el) {
    try { return $el.GetCurrentPattern([System.Windows.Automation.ValuePattern]::Pattern).Current.Value } catch { return "" }
}
function Get-Children($el) {
    $out = @(); $c = $TW.GetFirstChild($el)
    while ($c) { $out += $c; $c = $TW.GetNextSibling($c) }
    return $out
}
function Find-Gen7 {
    $AE::RootElement.FindAll([System.Windows.Automation.TreeScope]::Children, [System.Windows.Automation.Condition]::TrueCondition) |
        Where-Object { $_.Current.Name -match $Title -and $_.Current.ClassName -ne 'CabinetWClass' } |
        Select-Object -First 1
}
function Type-Of($el) { $el.Current.ControlType.ProgrammaticName -replace '^ControlType\.', '' }

# One read. Only the window's top level and the event/heat panel are walked (cheap).
function Read-State($w) {
    $s = [ordered]@{ event = ""; round = ""; heat = ""; ready = ""; session = ""; race = ""; event_text = "" }
    $top = Get-Children $w
    # Status: first Text directly under the window ("Ready for Start", the running clock, "FINISHED").
    $status = $top | Where-Object { (Type-Of $_) -eq 'Text' } | Select-Object -First 1
    if ($status) { $s.ready = if ($status.Current.Name -eq 'Ready for Start') { "1" } else { "0" } }
    # Event/heat panel: the Custom element holding "Current Meet:".
    foreach ($p in ($top | Where-Object { (Type-Of $_) -eq 'Custom' })) {
        $kids = Get-Children $p
        if (-not ($kids | Where-Object { $_.Current.Name -eq 'Current Meet:' })) { continue }
        $prevName = ""
        foreach ($k in $kids) {
            $t = Type-Of $k; $n = $k.Current.Name
            if ($t -eq 'ComboBox' -and -not $s.event_text) { $s.event_text = (Get-Value $k).Trim() }
            elseif ($t -eq 'Edit' -and $k.Current.AutomationId -eq 'PART_TextBox' -and -not $s.heat) { $s.heat = (Get-Value $k).Trim() }
            elseif ($t -eq 'Text' -and $prevName -eq 'Current Session:') { $s.session = $n }
            elseif ($t -eq 'Text' -and $prevName -eq 'Race:') { $s.race = $n }
            if ($t -eq 'Text') { $prevName = $n }
        }
        break
    }
    if ($s.event_text -match '^\s*(\d+)\)') { $s.event = $Matches[1] }
    $r = [regex]::Matches($s.event_text, '\b(Prelims|Finals|Swim-?off|Semi-?finals)\b', 'IgnoreCase')
    if ($r.Count) { $s.round = $r[$r.Count - 1].Value }
    return $s
}

function Write-Line($text) {
    if ($Log) { try { Add-Content -Path $Log -Value $text -Encoding UTF8 } catch {} } else { Write-Output $text }
}

Write-Line "# Gen7Reader $Version started $(Get-Date -f 'yyyy-MM-dd HH:mm:ss') on $env:COMPUTERNAME"
Write-Line "# time|pc|event|round|heat|ready|session|race|event_text"
$prev = ""; $missing = $false
while ($true) {
    try {
        $w = Find-Gen7
        if (-not $w) {
            if (-not $missing) { Write-Line "$(Get-Date -f 'yyyy-MM-dd HH:mm:ss.ff')|$env:COMPUTERNAME|||||||GEN7 window not found" }
            $missing = $true; $prev = ""
        } else {
            $missing = $false
            $s = Read-State $w
            $key = "$($s.event)|$($s.round)|$($s.heat)|$($s.ready)|$($s.session)|$($s.race)|$($s.event_text)"
            if ($key -ne $prev) {
                Write-Line "$(Get-Date -f 'yyyy-MM-dd HH:mm:ss.ff')|$env:COMPUTERNAME|$key"
                if ($Server) {
                    try {
                        $body = @{ pc = $env:COMPUTERNAME; version = $Version } + $s | ConvertTo-Json -Compress
                        Invoke-RestMethod -Uri "$Server/api/gen7reader" -Method Post -Body $body -ContentType 'application/json' -TimeoutSec 2 | Out-Null
                    } catch {}
                }
                $prev = $key
            }
        }
    } catch {
        Write-Line "$(Get-Date -f 'yyyy-MM-dd HH:mm:ss.ff')|$env:COMPUTERNAME|||||||read error: $($_.Exception.Message)"
        $prev = ""
    }
    Start-Sleep -Milliseconds ([int]($Every * 1000))
}
