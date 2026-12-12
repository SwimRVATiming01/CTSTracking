r"""
launcher.py - CTS_Client startup: machine type, programs, AHK scripts
=====================================================================
Used by client.py. On startup:

1. Machine type: GEN7 if only Gen7Swimming.exe is running, Dolphin5 if only
   Dolphin50.exe is running; neither or both -> ask (window prompt).
2. AHK sync: the newest <Type>_v<version>.ahk among
     - the copy bundled inside CTS_Client.exe (fallback),
     - \\CSAC-001\swmeets8\racenumbers\ahk\<Type>\  (newer copies dropped here),
     - C:\CTSClient\ahk\<Type>\  (what this PC already has)
   is copied to C:\CTSClient\ahk\<Type>\ and run from there.
   Version comes from the file name only (Dolphin5_v1.0.3.ahk).
3. Programs for the type are started unless already running:
     GEN7:     GEN7, Vicreo
     Dolphin5: Meet Manager, Dolphin5, Vicreo
   Paths come from client_settings.ini next to CTS_Client.exe (created with
   defaults on first run; edit it if a PC installs something elsewhere).
   A failure is logged and the rest carries on.
4. The newest script is started. Any other running script of the same family
   (older version, or the old pre-version names like Dolphin5_FourMode.ahk /
   GEN7_OnePool_*.ahk) is closed first, since they share hotkeys.

"Check for updates" repeats 2 and 4.

Dev safety: run as `python client.py` (not the packaged .exe) this only logs
what it would launch/start. Set CTS_LAUNCH=1 to really do it.
"""

import configparser
import logging
import os
import re
import shutil
import subprocess
import sys
import threading

try:
    import psutil
except ImportError:
    psutil = None

log = logging.getLogger("client")

TYPES = ("GEN7", "Dolphin5")

DETECT_PROCESS = {"GEN7": "gen7swimming.exe", "Dolphin5": "dolphin50.exe"}

SHARE_AHK_DIR = r"\\CSAC-001\swmeets8\racenumbers\ahk"
SHARE_TIMEOUT = 5   # seconds; an unreachable share must not stall startup

# Old script names (before version numbers) of each family, closed like older versions.
OLD_SCRIPT_PREFIXES = {"GEN7": ("gen7_onepool", "one pool"), "Dolphin5": ("dolphin5_",)}

DEFAULT_PROGRAMS = {
    "gen7":        r"C:\Program Files (x86)\Colorado Time Systems\Gen7 Swimming\Gen7Swimming.exe",
    "meetmanager": r"C:\Hy-Sport\SwMM8\SwimMM8.exe",
    "dolphin5":    r"C:\Program Files (x86)\Colorado Time Systems\Dolphin5\Dolphin50.exe",
    # Vicreo's own launcher; it starts whatever version this PC has installed.
    "vicreo":      r"%LOCALAPPDATA%\vicreo_listener\VICREO-Listener.exe",
}
PROGRAMS_FOR_TYPE = {"GEN7": ["gen7", "vicreo"], "Dolphin5": ["meetmanager", "dolphin5", "vicreo"]}

FROZEN = getattr(sys, "frozen", False)
DRY_RUN = not FROZEN and os.environ.get("CTS_LAUNCH") != "1"


# ---------------------------------------------------------------------------
# Machine type
# ---------------------------------------------------------------------------

def running_process_names():
    if psutil is None:
        return set()
    names = set()
    for p in psutil.process_iter(["name"]):
        try:
            names.add((p.info["name"] or "").lower())
        except Exception:
            pass
    return names


def detect_type():
    """'GEN7' / 'Dolphin5' if exactly one is running, else None (ask)."""
    names = running_process_names()
    found = [t for t in TYPES if DETECT_PROCESS[t] in names]
    if len(found) == 1:
        log.info(f"Machine type: {found[0]} (detected {DETECT_PROCESS[found[0]]} running)")
        return found[0]
    log.info("Machine type: " + ("both GEN7 and Dolphin5 running" if found else "neither GEN7 nor Dolphin5 running")
             + " -- asking")
    return None


# ---------------------------------------------------------------------------
# Settings file
# ---------------------------------------------------------------------------

def load_program_paths(install_dir):
    """Program paths from client_settings.ini, writing defaults for anything missing."""
    path = os.path.join(install_dir, "client_settings.ini")
    cfg = configparser.ConfigParser(interpolation=None)   # paths may contain %VARS%
    try:
        cfg.read(path, encoding="utf-8")
    except Exception as e:
        log.warning(f"Could not read {path}: {e} -- using defaults")
    if not cfg.has_section("programs"):
        cfg.add_section("programs")
    changed = False
    for key, default in DEFAULT_PROGRAMS.items():
        if not cfg.get("programs", key, fallback="").strip():
            cfg.set("programs", key, default)
            changed = True
    if changed:
        try:
            with open(path, "w", encoding="utf-8") as f:
                f.write("; Program paths CTS_Client starts. %LOCALAPPDATA% etc. are allowed.\n")
                f.write("; Edit a line if this PC has a program installed somewhere else.\n")
                cfg.write(f)
            log.info(f"Wrote default program paths to {path}")
        except OSError as e:
            log.warning(f"Could not write {path}: {e}")
    return {k: os.path.expandvars(cfg.get("programs", k)) for k in DEFAULT_PROGRAMS}


# ---------------------------------------------------------------------------
# AHK scripts
# ---------------------------------------------------------------------------

def parse_version(filename, kind):
    """(1, 0, 3) for 'Dolphin5_v1.0.3.ahk' when kind is Dolphin5, else None."""
    m = re.fullmatch(re.escape(kind) + r"_v(\d+(?:\.\d+)*)\.ahk", filename, re.I)
    return tuple(int(x) for x in m.group(1).split(".")) if m else None


def list_scripts(folder, kind, timeout=None):
    """[(version, full path)] of versioned scripts in folder; [] if unreadable.
    With timeout, the listing runs in a thread so a dead share can't hang us."""
    result = []

    def scan():
        try:
            for name in os.listdir(folder):
                v = parse_version(name, kind)
                if v:
                    result.append((v, os.path.join(folder, name)))
        except OSError:
            pass

    if timeout is None:
        scan()
        return result
    t = threading.Thread(target=scan, daemon=True)
    t.start()
    t.join(timeout)
    if t.is_alive():
        log.warning(f"AHK: {folder} did not answer within {timeout}s -- skipped")
        return []
    return list(result)


def bundled_ahk_dir():
    base = getattr(sys, "_MEIPASS", os.path.dirname(os.path.abspath(__file__)))
    return os.path.join(base, "ahk")


def sync_script(kind, install_dir):
    """Copy the newest script to C:\\CTSClient\\ahk\\<kind>\\. Returns its local path, or None."""
    local_dir = os.path.join(install_dir, "ahk", kind)
    os.makedirs(local_dir, exist_ok=True)
    sources = {
        "bundled": list_scripts(bundled_ahk_dir(), kind),
        "share":   list_scripts(os.path.join(SHARE_AHK_DIR, kind), kind, timeout=SHARE_TIMEOUT),
        "local":   list_scripts(local_dir, kind),
    }
    for src, items in sources.items():
        log.info(f"AHK {src}: " + (", ".join(os.path.basename(p) for _, p in sorted(items)) or "none"))
    candidates = [(v, src, p) for src, items in sources.items() for v, p in items]
    if not candidates:
        log.error(f"AHK: no {kind}_v*.ahk found anywhere")
        return None
    # Highest version wins; on a tie prefer the copy already local (no needless copy).
    order = {"local": 2, "share": 1, "bundled": 0}
    version, src, path = max(candidates, key=lambda c: (c[0], order[c[1]]))
    dest = os.path.join(local_dir, os.path.basename(path))
    if src != "local":
        try:
            shutil.copyfile(path, dest)
            log.info(f"AHK: copied {os.path.basename(path)} from {src} to {local_dir}")
        except OSError as e:
            log.error(f"AHK: could not copy {path}: {e}")
            return None
    return dest


def find_autohotkey():
    for base in (os.environ.get("ProgramFiles", r"C:\Program Files"),
                 os.environ.get("ProgramFiles(x86)", r"C:\Program Files (x86)")):
        p = os.path.join(base, "AutoHotkey", "v2", "AutoHotkey64.exe")
        if os.path.isfile(p):
            return p
    return None


def running_family_scripts(kind):
    """[(psutil.Process, script filename)] for running AHK scripts of this family."""
    found = []
    if psutil is None:
        return found
    prefixes = (kind.lower() + "_v",) + OLD_SCRIPT_PREFIXES[kind]
    for p in psutil.process_iter(["name", "cmdline"]):
        try:
            if "autohotkey" not in (p.info["name"] or "").lower():
                continue
            for arg in p.info["cmdline"] or []:
                base = os.path.basename(arg)
                if base.lower().endswith(".ahk") and base.lower().startswith(prefixes):
                    found.append((p, base))
        except Exception:
            pass
    return found


def start_script(kind, script_path):
    """Run script_path unless it's already running; close other scripts of the family."""
    name = os.path.basename(script_path)
    running = running_family_scripts(kind)
    already = any(base.lower() == name.lower() for _, base in running)
    others = [(p, b) for p, b in running if b.lower() != name.lower()]
    for p, base in others:
        if DRY_RUN:
            log.info(f"AHK [dry run]: would close {base} (pid {p.pid})")
            continue
        try:
            p.terminate()
            log.info(f"AHK: closed {base} (pid {p.pid})")
        except Exception as e:
            log.warning(f"AHK: could not close {base}: {e}")
    if already:
        log.info(f"AHK: {name} already running")
        return f"{name} running"
    if DRY_RUN:
        log.info(f"AHK [dry run]: would start {script_path}")
        return f"{name} (dry run)"
    try:
        ahk = find_autohotkey()
        if ahk:
            subprocess.Popen([ahk, script_path], cwd=os.path.dirname(script_path),
                             creationflags=subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP)
        else:
            os.startfile(script_path)   # .ahk file association
        log.info(f"AHK: started {name}")
        return f"{name} running"
    except Exception as e:
        log.error(f"AHK: could not start {name}: {e}")
        return f"{name} FAILED to start"


def update_scripts(kind, install_dir):
    """Steps 2 + 4. Returns a short status line for the window."""
    path = sync_script(kind, install_dir)
    if not path:
        return "No AHK script found"
    return start_script(kind, path)


# ---------------------------------------------------------------------------
# Programs
# ---------------------------------------------------------------------------

def launch_programs(kind, paths):
    """Start this type's programs unless already running. Returns [(key, status)]."""
    names = running_process_names()
    results = []
    for key in PROGRAMS_FOR_TYPE[kind]:
        path = paths[key]
        exe = os.path.basename(path).lower()
        if exe in names:
            log.info(f"Programs: {key} already running")
            results.append((key, "running"))
            continue
        if not os.path.isfile(path):
            log.error(f"Programs: {key} not found at {path} (check client_settings.ini)")
            results.append((key, "not found"))
            continue
        if DRY_RUN:
            log.info(f"Programs [dry run]: would start {path}")
            results.append((key, "dry run"))
            continue
        try:
            subprocess.Popen([path], cwd=os.path.dirname(path),
                             creationflags=subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP)
            log.info(f"Programs: started {key} ({path})")
            results.append((key, "started"))
        except Exception as e:
            log.error(f"Programs: could not start {key}: {e}")
            results.append((key, "FAILED"))
    return results
