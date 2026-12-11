#Requires AutoHotkey v2.0
SetWorkingDir(A_ScriptDir)

; --- REUSABLE RESET FUNCTION ---
PerformReset() {
    WinActivate("Gen7 Swimming")
    Send("^+r")
    Sleep(500)
    Send("^+r")
}

; --- COUNTDOWN DISPLAY (visual only, does not change wait length) ---
CountdownWait(seconds, label) {
    cd := Gui("+AlwaysOnTop -Caption +ToolWindow")
    cd.BackColor := "222222"
    cd.SetFont("s32 cWhite", "Segoe UI")
    txt := cd.AddText("w320 Center", label . "`n" . Round(seconds, 1) . "s")
    cd.Show("NoActivate Center")

    endTime := A_TickCount + seconds * 1000
    Loop {
        remaining := (endTime - A_TickCount) / 1000
        if (remaining <= 0)
            break
        txt.Value := label . "`n" . Format("{:.1f}s", remaining)
        Sleep(500)
    }
    cd.Destroy()
}

; --- MAIN HOTKEYS ---

; CTS RESET, Next Heat
f13:: {
    PerformReset()
    ; Hold here so results stay visible on the scoreboard for 8s before advancing to the next heat.
    CountdownWait(10, "Next Heat in")
    WinActivate("Gen7 Swimming")
    Send("{f5}")
}

; CTS RESET, Next Event
f14:: {
    PerformReset()
    ; Hold here so results stay visible on the scoreboard for 9s before advancing to the next event.
    CountdownWait(10, "Next Event in")
    WinActivate("Gen7 Swimming")
    Send("^{f5}")
}

; CTS RESET only
f15:: PerformReset()

; --- REMAINING HOTKEYS (Forced Activation) ---
f16:: (WinActivate("Gen7 Swimming"), Send("^+{space}"))
f17:: (WinActivate("Gen7 Swimming"), Send("^{f4}"))
f18:: (WinActivate("Gen7 Swimming"), Send("^{f5}"))
f19:: (WinActivate("Gen7 Swimming"), Send("{f4}"))
f20:: (WinActivate("Gen7 Swimming"), Send("{f5}"))
f21:: (WinActivate("Gen7 Swimming"), Send("^+f"))
f22:: (WinActivate("Gen7 Swimming"), Send("{enter}"))

; Lane On/Off (Ctrl + F13-F20)
^f13:: (WinActivate("Gen7 Swimming"), Send("l1"))
^f14:: (WinActivate("Gen7 Swimming"), Send("l2"))
^f15:: (WinActivate("Gen7 Swimming"), Send("l3"))
^f16:: (WinActivate("Gen7 Swimming"), Send("l4"))
^f17:: (WinActivate("Gen7 Swimming"), Send("l5"))
^f18:: (WinActivate("Gen7 Swimming"), Send("l6"))
^f19:: (WinActivate("Gen7 Swimming"), Send("l7"))
^f20:: (WinActivate("Gen7 Swimming"), Send("l8"))

; Lane Finish Arm (Shift + F13-F20)
+f13:: (WinActivate("Gen7 Swimming"), Send("f1"))
+f14:: (WinActivate("Gen7 Swimming"), Send("f2"))
+f15:: (WinActivate("Gen7 Swimming"), Send("f3"))
+f16:: (WinActivate("Gen7 Swimming"), Send("f4"))
+f17:: (WinActivate("Gen7 Swimming"), Send("f5"))
+f18:: (WinActivate("Gen7 Swimming"), Send("f6"))
+f19:: (WinActivate("Gen7 Swimming"), Send("f7"))
+f20:: (WinActivate("Gen7 Swimming"), Send("f8"))
