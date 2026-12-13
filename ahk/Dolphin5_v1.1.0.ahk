#Requires AutoHotkey v2.0
#SingleInstance Force      ; Re-running the script replaces the old copy instead of starting a second one
#Warn                      ; Warn about likely mistakes (e.g. misspelled variables)
SendMode("Input")          ; Fastest, most reliable way to send keystrokes
SetWorkingDir(A_ScriptDir) ; Relative paths resolve from this script's folder

; Dolphin5 + Meet Manager, one pool per machine.
; The version is in the file name (Dolphin5_v1.0.0.ahk); CTS_Client.exe runs the highest one.
; This script NEVER resets Dolphin5 -- Companion sends `reset` over TCP.
; Companion button order: TCP reset, then press F15 (Next Heat) or F14 (Next Event).
; This script closes Dolphin5's reset confirmation dialog, waits 3s, then drives Meet Manager.
;
; Same script on both pool PCs. CTSTracking works out which pool this PC is by matching its IP
; to that pool's Dolphin5 TCP host, so there is nothing to set per PC.
; Each heat it asks CTSTracking (Peripherals > "AHK MM import", one row per pool) which of four branches to run:
;   none       -- no Meet Manager interaction at all: no window switching, no keys, no F5/^F5/^D
;                 (use while Meet Manager is closed or restarting; CTSTracking also answers this
;                 when this PC matches neither pool's Dolphin5 host)
;   dolphin    -- Dolphin times only (the original behaviour)
;   both       -- pull CTS times (F3) first, then the Dolphin steps
;   adjudicate -- pull CTS times (F3), Dolphin steps, then adjudicate (Ctrl+K, Enter) before advancing
; The reset-dialog auto-close runs in every mode, including none.
; If CTSTracking can't be reached or answers anything else, it runs "none" (leave Meet Manager alone).
;
; While a heat runs, a small box (never takes focus) shows a countdown to "Meet Manager ready",
; whether Dolphin5's reset dialog was seen and closed for this heat, and the list of steps.
; A reset with no heat box up (e.g. No MM mode) shows a small green "Dolphin reset" box for a few seconds. Errors turn it red for 10 s. Move it with DISPLAY_POSITION below, or
; right-click the tray icon > Display position (that choice is remembered on this PC).
; Everything is also written to C:\Temp\dolphin5_hud.txt.
;
; Key presses only: CTS_Client.exe reports this PC (and this script) to CTSTracking.

; -------------------------------------------------
; SETTINGS
; -------------------------------------------------
; CTS_Client.exe writes the server address it found here; fallback if it hasn't.
SERVER_FILE        := "C:\CTSClient\server.txt"
FALLBACK_SERVER    := "http://172.16.0.82:5000"
CTS_PULL_WAIT_MS   := 8000   ; wait after F3 for Meet Manager to load CTS times
ADJUDICATE_WAIT_MS := 4000   ; wait after Ctrl+K before pressing Enter
DIALOG_POLL_MS     := 100    ; how often to look for Dolphin5's reset dialog
RESULTS_WAIT_SEC   := 3      ; wait for Dolphin5 to save results before touching Meet Manager

; Where the status box sits: TopRight, TopLeft, BottomRight, BottomLeft or Center.
; The tray menu choice (saved in DISPLAY_INI) overrides this.
DISPLAY_POSITION   := "TopRight"
DISPLAY_INI        := "C:\CTSClient\dolphin5_display.ini"
DISPLAY_MARGIN     := 20     ; pixels from the screen edge
DONE_SHOW_MS       := 2000   ; how long "Done" stays up
ERROR_SHOW_MS      := 10000  ; how long a red error stays up
RESET_RECENT_MS    := 15000  ; a reset closed this long before a heat's box opens counts for that heat
RESET_TOAST_DELAY_MS := 1500 ; a reset with no heat box: wait this long (a box may be about to open)...
RESET_TOAST_SHOW_MS  := 2500 ; ...then show the small "Dolphin reset" box this long

DOLPHIN_EXE        := "ahk_exe Dolphin50.exe"
RESET_DIALOG       := "ahk_class #32770 ahk_exe Dolphin50.exe"
RESET_DIALOG_TEXT  := "This operation will reset the current race"
MEET_MANAGER_WIN   := "Run the Meet"

SCRIPT_VERSION := RegExMatch(A_ScriptName, "i)_v([\d.]+)\.ahk$", &verMatch) ? verMatch[1] : "?"

; -------------------------------------------------
; LOG FILE (no window -- the status box replaced the PowerShell log window)
; -------------------------------------------------
logFile := "C:\Temp\dolphin5_hud.txt"
if !DirExist("C:\Temp")         ; make sure the log folder exists
    DirCreate("C:\Temp")
try FileAppend("", logFile)     ; create the log file if it isn't there yet

; Writes one timestamped line to the log.
; FileOpen shares read/write access, so something else can read the file while this writes.
; A write that still fails is skipped -- logging must never stop the script.
Log(line) {
    global logFile
    try {
        f := FileOpen(logFile, "a", "UTF-8-RAW")
        f.Write(FormatTime(, "HH:mm:ss") " " line "`n")
        f.Close()
    }
}

Log("Dolphin5 script v" SCRIPT_VERSION " started on " A_ComputerName)

; -------------------------------------------------
; STATUS BOX
; -------------------------------------------------
try {
    saved := IniRead(DISPLAY_INI, "display", "position", "")
    if (saved != "")
        DISPLAY_POSITION := saved
}

; Tray icon right-click: pick where the box goes, or show a test box to check it.
positionMenu := Menu()
for pos in ["TopRight", "TopLeft", "BottomRight", "BottomLeft", "Center"]
    positionMenu.Add(pos, SetDisplayPosition)
positionMenu.Check(DISPLAY_POSITION)
A_TrayMenu.Add()
A_TrayMenu.Add("Display position", positionMenu)
A_TrayMenu.Add("Show test display", (*) => ShowTestDisplay())

SetDisplayPosition(name, *) {
    global DISPLAY_POSITION, DISPLAY_INI, positionMenu
    positionMenu.Uncheck(DISPLAY_POSITION)
    DISPLAY_POSITION := name
    positionMenu.Check(name)
    try IniWrite(name, DISPLAY_INI, "display", "position")
    Log("Display position set to " name)
    ShowTestDisplay()
}

; Box state: the Gui, its controls, the step list and when the countdown ends.
box := "", boxTitle := "", boxBig := "", boxLines := [], boxSteps := [], boxEnd := 0, boxCurrent := 0
boxReset := "", boxOpenTick := 0, boxEnded := false   ; the heat box's "Dolphin reset" line

; Reset dialog state, shared by the auto-close timer and the box.
resetOpen := false, lastResetTick := 0, lastResetClicks := 0
toast := ""                                           ; the small reset box shown when no heat box is up

; Opens the box. steps = [[label, seconds], ...]; the countdown is the sum of the seconds.
; showReset adds a "Dolphin reset" line above the steps (heat boxes only).
ShowBox(title, steps, showReset := false) {
    global box, boxTitle, boxBig, boxLines, boxSteps, boxEnd, boxCurrent, boxReset, boxOpenTick, boxEnded
    CloseBox()
    CloseToast()
    total := 0
    for s in steps
        total += s[2]
    boxSteps := steps, boxCurrent := 0, boxEnded := false
    boxOpenTick := A_TickCount
    boxEnd := A_TickCount + total * 1000

    box := Gui("+AlwaysOnTop -Caption +ToolWindow +E0x08000000")   ; E0x08000000 = never take focus
    box.BackColor := "222222"
    box.MarginX := 16, box.MarginY := 10
    box.SetFont("s12 cBBBBBB", "Segoe UI")
    boxTitle := box.AddText("w280", title)
    box.SetFont("s32 cWhite", "Segoe UI")
    boxBig := box.AddText("w280 Center", Format("{:.1f}s", total))
    boxReset := ""
    if showReset {
        box.SetFont("s11 c777777", "Segoe UI")
        boxReset := box.AddText("w280", "")
        UpdateResetLine()
    }
    box.SetFont("s11 c777777", "Segoe UI")
    boxLines := []
    for s in steps
        boxLines.Push(box.AddText("w280", "    " s[1]))
    PlaceBox()
    if (total > 0)
        SetTimer(UpdateCountdown, 100)
}

; The heat box's reset line:
;   ✓ green  -- the dialog was closed within RESET_RECENT_MS before this box opened, or while it is up
;   …  grey  -- not seen yet (or the dialog is open right now)
;   ⚠ amber  -- the countdown finished and no reset dialog was seen for this heat
UpdateResetLine() {
    global boxReset, boxOpenTick, boxEnded, resetOpen, lastResetTick, lastResetClicks, RESET_RECENT_MS
    if !IsObject(boxReset)
        return
    if (lastResetTick && lastResetTick >= boxOpenTick - RESET_RECENT_MS)
        boxReset.SetFont("cA0D8A0 norm"), boxReset.Value := "✓  Dolphin reset (" lastResetClicks " click" (lastResetClicks = 1 ? "" : "s") ")"
    else if resetOpen
        boxReset.SetFont("cBBBBBB norm"), boxReset.Value := "…  Dolphin reset dialog open"
    else if boxEnded
        boxReset.SetFont("cFFB347 bold"), boxReset.Value := "⚠  Dolphin reset not seen"
    else
        boxReset.SetFont("c777777 norm"), boxReset.Value := "…  Dolphin reset: waiting"
}

; Small box for a reset that happened with no heat box up. Closes on its own.
ShowResetToast() {
    global box, boxReset, toast, lastResetClicks, RESET_TOAST_SHOW_MS, DISPLAY_POSITION, DISPLAY_MARGIN
    if (IsObject(box) && IsObject(boxReset))      ; a heat box opened meanwhile -- its reset line shows it
        return
    CloseToast()
    toast := Gui("+AlwaysOnTop -Caption +ToolWindow +E0x08000000")
    toast.BackColor := "1E3A1E"
    toast.MarginX := 14, toast.MarginY := 8
    toast.SetFont("s14 cA0D8A0", "Segoe UI")
    toast.AddText("w240", "✓  Dolphin reset")
    toast.SetFont("s10 cBBBBBB", "Segoe UI")
    toast.AddText("w240", lastResetClicks " click" (lastResetClicks = 1 ? "" : "s") " -- " FormatTime(, "HH:mm:ss"))
    PlaceGui(toast)
    SetTimer(CloseToast, -RESET_TOAST_SHOW_MS)
}

CloseToast() {
    global toast
    SetTimer(CloseToast, 0)
    if IsObject(toast)
        toast.Destroy()
    toast := ""
}

; Moves on to step i (1-based): earlier steps ticked, step i marked, later ones dim.
SetStep(i) {
    global boxLines, boxSteps, boxCurrent
    if !IsObject(box)
        return
    boxCurrent := i
    for n, ctl in boxLines {
        if (n < i)
            ctl.SetFont("cA0D8A0"), ctl.Value := "✓  " boxSteps[n][1]
        else if (n = i)
            ctl.SetFont("cWhite bold"), ctl.Value := "▶  " boxSteps[n][1]
        else
            ctl.SetFont("c777777 norm"), ctl.Value := "    " boxSteps[n][1]
    }
}

UpdateCountdown() {
    global box, boxBig, boxEnd
    if !IsObject(box) {
        SetTimer(UpdateCountdown, 0)
        return
    }
    remaining := Max(0, (boxEnd - A_TickCount) / 1000)
    boxBig.Value := Format("{:.1f}s", remaining)
    if (remaining = 0)
        MarkBoxEnded()
}

; Countdown over: from now on, "not seen yet" becomes the amber warning.
MarkBoxEnded() {
    global boxEnded
    if !boxEnded {
        boxEnded := true
        UpdateResetLine()
    }
}

; Success: tick everything, show Done, close after DONE_SHOW_MS.
BoxDone() {
    global box, boxBig, boxLines, DONE_SHOW_MS
    if !IsObject(box)
        return
    SetTimer(UpdateCountdown, 0)
    SetStep(boxLines.Length + 1)
    MarkBoxEnded()
    boxBig.Value := "Done"
    SetTimer(CloseBox, -DONE_SHOW_MS)
}

; Error: box turns red, the current step gets an ✗ and the message, close after ERROR_SHOW_MS.
; Opens a box first if none is up (e.g. CTSTracking unreachable before the steps are known).
BoxError(msg) {
    global box, boxBig, boxLines, boxSteps, boxCurrent, ERROR_SHOW_MS
    if !IsObject(box)
        ShowBox("Dolphin5", [])
    SetTimer(UpdateCountdown, 0)
    box.BackColor := "B00020"
    boxBig.SetFont("s20")
    boxBig.Value := "ERROR"
    if (boxCurrent >= 1 && boxCurrent <= boxLines.Length)
        boxLines[boxCurrent].SetFont("cWhite bold"), boxLines[boxCurrent].Value := "✗  " boxSteps[boxCurrent][1]
    box.SetFont("s11 cWhite", "Segoe UI")
    box.AddText("w280", msg)
    PlaceBox()
    SetTimer(CloseBox, -ERROR_SHOW_MS)
}

; Short message box with no steps (e.g. No MM), closes after DONE_SHOW_MS.
BoxNotice(title, msg) {
    global boxBig, DONE_SHOW_MS
    ShowBox(title, [])
    boxBig.SetFont("s16")
    boxBig.Value := msg
    PlaceBox()
    SetTimer(CloseBox, -DONE_SHOW_MS)
}

CloseBox() {
    global box, boxReset
    SetTimer(UpdateCountdown, 0)
    SetTimer(CloseBox, 0)
    if IsObject(box)
        box.Destroy()
    box := "", boxReset := ""
}

; Sizes the box to its contents and puts it in the DISPLAY_POSITION corner, without focus.
PlaceBox() {
    global box
    PlaceGui(box)
}

PlaceGui(g) {
    global DISPLAY_POSITION, DISPLAY_MARGIN
    g.Show("Hide AutoSize")
    g.GetPos(, , &w, &h)
    MonitorGetWorkArea(MonitorGetPrimary(), &left, &top, &right, &bottom)
    m := DISPLAY_MARGIN
    switch DISPLAY_POSITION {
        case "TopLeft":     x := left + m,          y := top + m
        case "BottomRight": x := right - w - m,     y := bottom - h - m
        case "BottomLeft":  x := left + m,          y := bottom - h - m
        case "Center":      x := (left + right - w) // 2, y := (top + bottom - h) // 2
        default:            x := right - w - m,     y := top + m          ; TopRight
    }
    g.Show("NoActivate x" x " y" y)
}

ShowTestDisplay() {
    ShowBox("Test display (" DISPLAY_POSITION ")", [["Open Run the Meet", 1], ["Select race", 1], ["Verify Dolphin race", 1]], true)
    SetStep(2)
    SetTimer(CloseBox, -3000)
}

; -------------------------------------------------
; RESET DIALOG AUTO-CLOSE
; Dolphin5 blocks all TCP commands while this dialog is open.
; ControlClick doesn't need focus, so it won't disturb Meet Manager keystrokes.
; -------------------------------------------------
SetTimer(CloseResetDialog, DIALOG_POLL_MS)   ; check for the dialog every 100 ms, forever

CloseResetDialog() {
    global RESET_DIALOG, RESET_DIALOG_TEXT, RESET_TOAST_DELAY_MS
    global resetOpen, lastResetTick, lastResetClicks, box, boxReset
    static dialogHwnd := 0, clicks := 0
    ; Only a window that no longer exists counts as closed; a failed text read just retries next tick.
    if dialogHwnd && !WinExist("ahk_id " dialogHwnd) {
        Log("Reset dialog closed (" clicks " click" (clicks = 1 ? "" : "s") ")")
        dialogHwnd := 0
        resetOpen := false, lastResetTick := A_TickCount, lastResetClicks := clicks
        if (IsObject(box) && IsObject(boxReset))
            UpdateResetLine()                                           ; heat box up: tick its reset line
        else
            SetTimer(ShowResetToast, -RESET_TOAST_DELAY_MS)             ; else the small box, unless a heat box opens first
    }
    try {
        hwnd := WinExist(RESET_DIALOG)                                  ; any Dolphin5 dialog open?
        if hwnd && InStr(WinGetText(hwnd), RESET_DIALOG_TEXT) {         ; ...and it's the reset one?
            if (hwnd != dialogHwnd) {                                   ; first time we've seen this one
                dialogHwnd := hwnd
                clicks := 0
                Log("Reset dialog detected")
                resetOpen := true
                UpdateResetLine()
            }
            clicks++
            ControlClick("OK", hwnd)                                    ; press its OK button without focusing it
        }
    }
}

; -------------------------------------------------
; MEET MANAGER SEQUENCE
; -------------------------------------------------
; Logs an error and shows it in the box (red, 10 s).
Fail(msg) {
    Log("[ERROR] " msg)
    BoxError(msg)
}

; Runs once per Companion press. advanceKey is F5 (Next Heat) or Ctrl+F5 (Next Event).
RunMeetManager(action, advanceKey) {
    global MEET_MANAGER_WIN, RESULTS_WAIT_SEC, CTS_PULL_WAIT_MS, ADJUDICATE_WAIT_MS
    Log("")
    Log("==============================")
    Log("ACTION: " action)
    Log("==============================")

    ; Ask CTSTracking which branch to run this heat -- first, so "none" touches nothing.
    mode := AskImportMode()
    Log("--> Mode: " mode)
    if (mode = "none") {
        Log("--- No MM: Meet Manager left alone ---")
        if !IsObject(box)                        ; an unreachable-CTSTracking error box stays up
            BoxNotice(action " -- No MM", "MM left alone")
        return
    }

    ; Step list for the box. Seconds = the fixed waits inside each step, so the countdown
    ; reaches 0 when Meet Manager is ready for the next heat.
    steps := [["Open Run the Meet", RESULTS_WAIT_SEC + 1]]
    if (mode = "both" || mode = "adjudicate")
        steps.Push(["Pull CTS times", CTS_PULL_WAIT_MS / 1000])
    steps.Push(["Select race", 4])
    steps.Push(["Verify Dolphin race", 1])
    if (mode = "adjudicate")
        steps.Push(["Adjudicate times", ADJUDICATE_WAIT_MS / 1000 + 1])
    steps.Push(["Advance to next " (advanceKey = "{F5}" ? "heat" : "event"), 5])
    steps.Push(["Resync Meet Manager", 0])
    modeNames := Map("dolphin", "Dolphin only", "both", "Dolphin + CTS", "adjudicate", "Adjudicate")
    ShowBox(action " -- " modeNames[mode], steps, true)
    step := 0

    ; Give Dolphin5 time to save this race's results before Meet Manager reads them,
    ; then bring Meet Manager's Run the Meet window to the front (only done once per heat;
    ; every key press below checks Meet Manager is still in front and stops if not).
    SetStep(++step)
    Log("--> Waiting for Dolphin5 results (" RESULTS_WAIT_SEC "s)")
    Sleep(RESULTS_WAIT_SEC * 1000)
    Log("--> Open Run the Meet")
    if !WinExist(MEET_MANAGER_WIN)
        return Fail("Run the Meet window not found")
    WinActivate(MEET_MANAGER_WIN)
    if !WinWaitActive(MEET_MANAGER_WIN, , 2)     ; wait up to 2 s for it to actually come forward
        return Fail("Could not activate Run the Meet")
    Sleep(1000)                                  ; let Meet Manager settle before keystrokes

    ; Branches "both" and "adjudicate": pull in CTS times first.
    if (mode = "both" || mode = "adjudicate") {
        SetStep(++step)
        Log("--> Pull CTS times (F3)")
        if !SendToMM("{F3}")                     ; F3: get CTS (GEN7) times into Meet Manager
            return
        Sleep(CTS_PULL_WAIT_MS)                  ; wait for the CTS times to populate
    }

    ; All branches: the Dolphin steps.
    SetStep(++step)
    Log("--> Select Race")
    if !SendToMM("^w")                           ; Ctrl+W: open the dolphin race picker
        return
    Sleep(1000)                                  ; at least 1 s between every command
    if !SendToMM("{Enter}")                      ; Enter: pick the highlighted race
        return
    Sleep(3000)                                  ; wait for the race to load

    SetStep(++step)
    Log("--> Verify Dolphin race")
    if !SendToMM("a")                            ; a: verify the Dolphin race
        return
    Sleep(1000)

    ; Branch "adjudicate" only: adjudicate the CTS + Dolphin times, before advancing.
    if (mode = "adjudicate") {
        SetStep(++step)
        Log("--> Adjudicate times (Ctrl+K, Enter)")
        if !SendToMM("^k")                       ; Ctrl+K: open Meet Manager's adjudicate step
            return
        Sleep(ADJUDICATE_WAIT_MS)                ; wait for it to come up
        if !SendToMM("{Enter}")                  ; Enter: accept / confirm the adjudication
            return
        Sleep(1000)                              ; let it finish before advancing
    }

    SetStep(++step)
    Log("--> Advance to next heat/event")
    if !SendToMM(advanceKey)                     ; F5 / Ctrl+F5: advance to the next heat / event, ready for the next run
        return
    Sleep(5000)                                  ; wait for Meet Manager to advance

    SetStep(++step)
    Log("--> Resync Meet Manager")
    if !SendToMM("^d")                           ; Ctrl+D: resync the Meet Manager client with the Meet Manager Access database
        return

    ; No longer switches back to Dolphin5 afterwards (Meet Manager stays in front).
    Log("--- Complete ---")
    BoxDone()
}

; Asks CTSTracking which branch to run: "none", "dolphin", "both" or "adjudicate".
; Anything else (server down, timeout, error, odd reply) means "none" -- leave Meet Manager alone,
; and the box shows it in red so it isn't missed.
AskImportMode() {
    global SERVER_FILE, FALLBACK_SERVER
    server := FALLBACK_SERVER
    try {
        line := Trim(FileRead(SERVER_FILE), " `t`r`n")   ; address written by CTS_Client.exe
        if (SubStr(line, 1, 7) = "http://")
            server := line
    }
    try {
        req := ComObject("WinHttp.WinHttpRequest.5.1")    ; built-in Windows web request
        req.SetTimeouts(2000, 2000, 2000, 2000)           ; give up after 2 s rather than stall the heat
        req.Open("GET", server "/api/ahk/import_mode?plain=1", false)
        req.Send()
        reply := Trim(req.ResponseText)
        if (req.Status = 200 && (reply = "none" || reply = "dolphin" || reply = "both" || reply = "adjudicate"))
            return reply
        Log("[WARN] CTSTracking reply not understood (status " req.Status ", '" reply "') -- No MM")
        BoxError("CTSTracking reply not understood -- Meet Manager left alone")
    } catch {
        Log("[WARN] CTSTracking not reachable at " server " -- No MM")
        BoxError("CTSTracking not reachable -- Meet Manager left alone")
    }
    return "none"
}

; Sends keys only if Meet Manager is the window in front; otherwise logs, shows the error
; and returns false so the sequence stops instead of typing into the wrong program.
; Accepts any Meet Manager window (Ctrl+W opens a race-picker dialog, not "Run the Meet"),
; by matching the active window's process to Run the Meet's process.
SendToMM(keys) {
    global MEET_MANAGER_WIN
    try {
        mmPid := WinGetPID(MEET_MANAGER_WIN)     ; Meet Manager's process
        activePid := WinGetPID("A")              ; the process of whatever is in front
    } catch {
        mmPid := 0, activePid := -1
    }
    if (mmPid != activePid) {
        active := ""
        try active := WinGetTitle("A")
        Fail("Meet Manager lost focus (active: " active ") -- stopped before sending " keys)
        return false
    }
    Send(keys)
    return true
}

; -------------------------------------------------
; HOTKEYS (pressed by Companion after its TCP reset)
; -------------------------------------------------
F15::RunMeetManager("Next Heat", "{F5}")     ; F15: next heat in the same event
F14::RunMeetManager("Next Event", "^{F5}")   ; F14: first heat of the next event
