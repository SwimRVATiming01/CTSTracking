r"""
client.py - CTS Tracker Client
================================
Runs on any Dolphin timing machine (Dolphin4 or Dolphin5).
Watches the local Dolphin output folder and copies race files to this
machine's own subfolder on the server's network watch folder. Originals stay
put -- Meet Manager ingests them locally.

Also runs on GEN7 machines, where there is no C:\CTSDolphin: there it only
sends heartbeats and keeps its share subfolder in place.

Setup:
  No configuration required -- the share subfolder is named automatically
  from this machine's 172.16.0.x address and computer name, and created at
  startup. Deploy the .exe to C:\CTSClient on each machine, not Google
  Drive -- it warns at startup otherwise. Run:  python client.py

Requirements:
    pip install watchdog
"""

import ctypes
import logging
import logging.handlers
import os
import platform
import shutil
import socket
import subprocess
import sys
import time
import threading
import urllib.request
import urllib.error
import json
from datetime import datetime
import tkinter as tk
from tkinter import messagebox

import launcher

from watchdog.events import FileSystemEventHandler
from watchdog.observers import Observer

try:
    import psutil
    _PSUTIL = True
except ImportError:
    _PSUTIL = False

# Tray icon (2.3.1+). Without pystray (e.g. a dev run) the window works as
# before: closing it asks to stop the client.
try:
    import pystray
    from PIL import Image, ImageDraw
    _TRAY = True
except ImportError:
    _TRAY = False

# ===========================================================================
# CONFIGURATION
# ===========================================================================

# Bump on every rebuild of dist/CTS_Client.exe. CTSTracking reads this line
# from its own copy of client.py and flags machines reporting anything else.
CLIENT_VERSION = "2.4.1"

# Where the .exe must be deployed on every machine. Running it from Google
# Drive (or anything synced) breaks updates -- the running .exe is locked --
# and puts every machine's log in one shared file.
EXPECTED_INSTALL_DIR = r"C:\CTSClient"

# Machine ID pulled from Windows computer name
MACHINE_ID = platform.node().replace(" ", "_") or "UNKNOWN"

# "GEN7" / "Dolphin5", set at startup by run_window (detected or chosen in the
# prompt). Reported in the heartbeat so the checklist can sort PCs into its
# GEN7 and Dolphin rows; None until set, or if the prompt was closed.
MACHINE_TYPE = None

# Dolphin5 saves each race's .xml + .do3 here. It used to write straight to
# the share, but crashed doing so (2026-10-10), so it now writes locally and
# this client relays both: .xml to <share subfolder>\xml (CTSTracking reads
# it), .do3 to <share subfolder>\do3 (the recorder re-imports it into Meet
# Manager). Dolphin4 support retired 2026-12-12.
DOLPHIN_WATCH_FOLDER = r"C:\CTSDolphin"

# Network path to server watch folder — same on every client machine
SERVER_WATCH_FOLDER = r"\\CSAC-001\swmeets8\racenumbers"

# Only addresses on the timing network count when naming the share subfolder
# (rules out Wi-Fi and virtual adapters).
TIMING_NETWORK_PREFIX = "172.16.0."

# Dolphin5's own working files -- not race data, never forwarded.
DOLPHIN5_SKIP_FILENAMES = {"currentsettings.xml"}

DOLPHIN5_PROCESS_NAME = "dolphin50.exe"

# Programs reported to CTSTracking's checklist (running or not) on every
# heartbeat. Process (.exe) names as shown in Task Manager > Details; case
# doesn't matter. Add a name here and rebuild to report another program.
REPORTED_PROGRAMS = ["vhui64.exe", "dolphin50.exe", "gen7swimming.exe"]

# Seconds to wait after detection before checking file readiness
DEBOUNCE_SECONDS = 0.75

# Retry logic if network share is temporarily unavailable
RETRY_ATTEMPTS = 5
RETRY_DELAY_SECONDS = 3

# Heartbeat / discovery
DISCOVERY_PORT     = 47200
HEARTBEAT_INTERVAL = 30   # seconds between heartbeats
DISCOVERY_TIMEOUT  = 3    # seconds to wait for server discovery response

# Share upkeep: re-create the share subfolder if it vanishes, and copy
# client.log into it so every machine's log can be read from one place.
SHARE_UPKEEP_INTERVAL = 30    # seconds
LOG_MIRROR_INTERVAL   = 300   # seconds
LOG_MIRROR_FAST_INTERVAL = 30  # seconds, while someone has CTSTracking's Logs page open

# The AHK script's own log, mirrored next to client.log as ahk.log (CTSTracking
# merges the two into one timeline). First existing file wins. Only the last
# AHK_LOG_MIRROR_BYTES are copied -- the AHK log is never trimmed.
AHK_LOG_PATHS = [r"C:\Temp\dolphin5_hud.txt"]
AHK_LOG_MIRROR_BYTES = 1024 * 1024

# Set from the heartbeat reply: CTSTracking says when its Logs page is open,
# and passes on a Re-deploy request (handled by the window, see run_window).
_fast_mirror = False
_redeploy_handler = None

# How often to look again for C:\CTSDolphin when it isn't there (normal on GEN7)
DOLPHIN_FOLDER_RECHECK = 30   # seconds

# ===========================================================================
# LOGGING
# ===========================================================================

# The .exe's own folder when packaged (PyInstaller unpacks __file__ to a temp dir).
INSTALL_DIR = os.path.dirname(sys.executable if getattr(sys, "frozen", False) else os.path.abspath(__file__))
INSTALL_OK = os.path.normcase(os.path.normpath(INSTALL_DIR)) == os.path.normcase(EXPECTED_INSTALL_DIR)

LOG_PATH = os.path.join(INSTALL_DIR, "client.log")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        # The packaged .exe has no console (2.3.1+, tray app): sys.stderr is
        # None there, so screen logging only exists for `python client.py`.
        *([logging.StreamHandler()] if sys.stderr else []),
        # Capped so the copy mirrored to the share stays small.
        logging.handlers.RotatingFileHandler(LOG_PATH, maxBytes=1_000_000, backupCount=3),
    ],
)
log = logging.getLogger("client")

# Set at startup in __main__, once the helpers below exist.
SHARE_SUBFOLDER = None

# ===========================================================================
# HELPERS
# ===========================================================================

def warn_popup(message):
    """Show a non-blocking Windows warning dialog in a background thread."""
    def _show():
        ctypes.windll.user32.MessageBoxW(
            0,
            message,
            "CTS Tracker Client — Warning",
            0x30,  # MB_ICONWARNING | MB_OK
        )
    threading.Thread(target=_show, daemon=True).start()


def get_timing_ip():
    """This machine's 172.16.0.x address, or None if it has none.

    Prefers the address Windows actually routes to the share server over,
    since a machine can have extra 172.16.0.x addresses on unused adapters
    (CSAC-009 reported .83 while really reachable at .84, 2026-10-10).
    A UDP connect sends no packets -- it just asks for the route.
    """
    share_host = SERVER_WATCH_FOLDER.lstrip("\\").split("\\")[0]
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect((socket.gethostbyname(share_host), 445))
            ip = s.getsockname()[0]
        if ip.startswith(TIMING_NETWORK_PREFIX):
            return ip
    except OSError:
        pass

    candidates = []
    if _PSUTIL:
        try:
            for addrs in psutil.net_if_addrs().values():
                candidates += [a.address for a in addrs if a.family == socket.AF_INET]
        except Exception:
            pass
    try:
        candidates += socket.gethostbyname_ex(socket.gethostname())[2]
    except OSError:
        pass
    for ip in candidates:
        if ip.startswith(TIMING_NETWORK_PREFIX):
            return ip
    return None


def get_share_subfolder_name():
    """ip<last octet>_<computer name>, e.g. ip84_DOLPHIN-PC1. Each machine
    gets its own subfolder so CTSTracking can tell units apart by folder."""
    ip = get_timing_ip()
    octet = ip.rsplit(".", 1)[1] if ip else "unknown"
    return f"ip{octet}_{MACHINE_ID}"


def dolphin5_running():
    """True if Dolphin5 is running. Reported in the heartbeat (the checklist
    flags Dolphin5 open without its AHK); no longer affects forwarding."""
    if _PSUTIL:
        try:
            return any((p.info["name"] or "").lower() == DOLPHIN5_PROCESS_NAME
                       for p in psutil.process_iter(["name"]))
        except Exception:
            pass
    try:
        out = subprocess.run(["tasklist", "/FI", f"IMAGENAME eq {DOLPHIN5_PROCESS_NAME}", "/NH"],
                             capture_output=True, text=True, timeout=5,
                             creationflags=subprocess.CREATE_NO_WINDOW).stdout
        return DOLPHIN5_PROCESS_NAME in out.lower()
    except Exception:
        return False


def get_file_ctime(filepath):
    """
    Get file creation time as datetime.
    Called immediately on detection to preserve the original timestamp.
    On Windows getctime() returns true creation time.
    """
    try:
        return datetime.fromtimestamp(os.path.getctime(filepath))
    except OSError:
        return datetime.now()


def wait_for_file_ready(filepath, stable_seconds=0.5, timeout=30, poll_interval=0.25):
    """
    Wait until a file is non-empty and its size stops changing.
    Returns True when ready, False if it times out.
    """
    deadline = time.time() + timeout
    last_size = -1
    stable_since = None

    while time.time() < deadline:
        try:
            size = os.path.getsize(filepath)
        except OSError:
            time.sleep(poll_interval)
            continue

        if size == 0:
            last_size = 0
            stable_since = None
            time.sleep(poll_interval)
            continue

        if size != last_size:
            last_size = size
            stable_since = time.time()
        elif stable_since is not None and (time.time() - stable_since) >= stable_seconds:
            return True

        time.sleep(poll_interval)

    log.warning(f"Timed out waiting for file to be ready: {os.path.basename(filepath)} (last size={last_size})")
    return False


# Share subfolder per file type, inside this PC's ip<octet>_<computer> folder.
TYPE_SUBFOLDERS = {".xml": "xml", ".do3": "do3"}


def copy_to_server(src_path, dest_filename):
    """
    Copy file to <share>/<this PC's folder>/<xml|do3> with retry logic.
    Failures are logged but never crash the client or affect timing software.
    Returns True on success, False after all retries exhausted.
    """
    type_folder = TYPE_SUBFOLDERS[os.path.splitext(dest_filename)[1].lower()]
    dest_folder = os.path.join(SERVER_WATCH_FOLDER, SHARE_SUBFOLDER, type_folder)
    dest_path = os.path.join(dest_folder, dest_filename)

    for attempt in range(1, RETRY_ATTEMPTS + 1):
        try:
            if not os.path.isdir(SERVER_WATCH_FOLDER):
                raise OSError(f"Server watch folder not accessible: {SERVER_WATCH_FOLDER}")
            os.makedirs(dest_folder, exist_ok=True)
            shutil.copy2(src_path, dest_path)
            log.info(f"Forwarded: {SHARE_SUBFOLDER}\\{type_folder}\\{dest_filename}")
            return True
        except OSError as e:
            if attempt < RETRY_ATTEMPTS:
                log.warning(f"Copy failed (attempt {attempt}/{RETRY_ATTEMPTS}): {e} — retrying in {RETRY_DELAY_SECONDS}s")
                time.sleep(RETRY_DELAY_SECONDS)
            else:
                log.error(f"Failed to forward {dest_filename} after {RETRY_ATTEMPTS} attempts: {e}")
                warn_popup(
                    f"Failed to send file to server after {RETRY_ATTEMPTS} attempts:\n\n"
                    f"  {dest_filename}\n\n"
                    f"Server folder: {SERVER_WATCH_FOLDER}\n\n"
                    f"Check your network connection. The file was NOT forwarded."
                )
                return False


# ===========================================================================
# HEARTBEAT
# ===========================================================================

def _discover_server():
    """
    Broadcast on the LAN to find the CTS Tracker Flask server.
    Returns (ip, port) tuple or None if no server responds.
    """
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        sock.settimeout(DISCOVERY_TIMEOUT)
        sock.sendto(b"CTS_TRACKER_DISCOVER", ("255.255.255.255", DISCOVERY_PORT))
        data, addr = sock.recvfrom(1024)
        sock.close()
        if data.startswith(b"CTS_TRACKER_HERE:"):
            port = int(data.split(b":")[1])
            return addr[0], port
    except Exception:
        pass
    return None


def _gather_status():
    """Collect machine status for the heartbeat payload."""
    ahk_scripts    = []
    running_names  = set()
    vicreo_running = None
    share_ok       = None
    dolphin_ok     = os.path.isdir(DOLPHIN_WATCH_FOLDER)

    if _PSUTIL:
        try:
            for proc in psutil.process_iter(["name", "cmdline"]):
                name = (proc.info["name"] or "").lower()
                running_names.add(name)
                if "autohotkey" in name:
                    cmdline = proc.info["cmdline"] or []
                    scripts = [os.path.basename(a) for a in cmdline if a.lower().endswith(".ahk")]
                    ahk_scripts.extend(scripts)
                if "vicreo" in name:
                    vicreo_running = True
            if vicreo_running is None:
                vicreo_running = False
        except Exception:
            pass

    # Write-access check on network share
    try:
        test_path = os.path.join(SERVER_WATCH_FOLDER, ".cts_hb_check")
        with open(test_path, "w") as f:
            f.write("ok")
        os.remove(test_path)
        share_ok = True
    except Exception:
        share_ok = False

    return {
        "machine_id":       MACHINE_ID,
        "machine_type":     MACHINE_TYPE,
        "client_version":   CLIENT_VERSION,
        "install_dir":      INSTALL_DIR,
        "install_ok":       INSTALL_OK,
        "share_folder":     SHARE_SUBFOLDER,
        "ahk_scripts":      ahk_scripts,
        "vicreo_running":   vicreo_running,
        # {exe name: True/False}; None if psutil couldn't list processes.
        "programs":         ({p: p.lower() in running_names for p in REPORTED_PROGRAMS}
                             if running_names else None),
        "share_ok":         share_ok,
        "dolphin_ok":       dolphin_ok,
        "dolphin5_running": dolphin5_running(),
    }


# The Dolphin5 AHK reads this to find the server (it only sends key presses
# and asks for the import mode; the client does all the reporting).
SERVER_FILE = os.path.join(INSTALL_DIR, "server.txt")


def _write_server_file(server):
    url = f"http://{server[0]}:{server[1]}"
    try:
        try:
            with open(SERVER_FILE, encoding="utf-8") as f:
                if f.read().strip() == url:
                    return
        except OSError:
            pass
        with open(SERVER_FILE, "w", encoding="utf-8") as f:
            f.write(url + "\n")
        log.info(f"Wrote {SERVER_FILE}: {url}")
    except OSError as e:
        log.warning(f"Could not write {SERVER_FILE}: {e}")


def _handle_heartbeat_reply(raw):
    """Act on CTSTracking's answer: fast log mirroring on/off, and Re-deploy."""
    global _fast_mirror
    try:
        reply = json.loads(raw or b"{}")
    except ValueError:
        return
    fast = bool(reply.get("log_mirror_fast"))
    if fast != _fast_mirror:
        _fast_mirror = fast
        log.info(f"Log mirroring: {'every %ss (Logs page open)' % LOG_MIRROR_FAST_INTERVAL if fast else 'every %ss' % LOG_MIRROR_INTERVAL}")
        if fast:   # don't make the person watching wait for the next slow copy
            threading.Thread(target=mirror_log_to_share, daemon=True).start()
    if reply.get("redeploy"):
        log.info("Re-deploy requested by CTSTracking")
        if _redeploy_handler:
            _redeploy_handler("CTSTracking")
        else:
            log.warning("Re-deploy: machine type not set, nothing to deploy")


def _heartbeat_loop():
    """
    Background thread: discover the server via UDP broadcast, then send
    a status heartbeat every HEARTBEAT_INTERVAL seconds.
    Re-discovers if the server becomes unreachable.
    """
    server = None
    while True:
        if server is None:
            log.info("Heartbeat: searching for CTS Tracker server...")
            server = _discover_server()
            if server:
                log.info(f"Heartbeat: server found at {server[0]}:{server[1]}")
                _write_server_file(server)
            else:
                log.debug("Heartbeat: server not found, retrying in 30s")
                time.sleep(HEARTBEAT_INTERVAL)
                continue

        try:
            payload = json.dumps(_gather_status()).encode()
            url     = f"http://{server[0]}:{server[1]}/api/heartbeat"
            req     = urllib.request.Request(
                url, data=payload,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=5) as resp:
                reply = resp.read()
            _handle_heartbeat_reply(reply)
        except Exception as e:
            log.debug(f"Heartbeat failed: {e} — will re-discover")
            server = None

        time.sleep(HEARTBEAT_INTERVAL)


# ===========================================================================
# SHARE UPKEEP
# ===========================================================================

def ensure_share_subfolder():
    """Create this machine's share subfolder if missing. Returns True if it
    exists afterwards. Never raises -- an unreachable share is just logged."""
    dest_folder = os.path.join(SERVER_WATCH_FOLDER, SHARE_SUBFOLDER)
    try:
        if os.path.isdir(dest_folder):
            return True
        if not os.path.isdir(SERVER_WATCH_FOLDER):
            return False
        os.makedirs(dest_folder, exist_ok=True)
        log.info(f"Created share folder: {dest_folder}")
        return True
    except OSError as e:
        log.warning(f"Could not create share folder {dest_folder}: {e}")
        return False


_mirrored = {}   # source path -> (mtime, size) last copied; unchanged files are skipped


def _mirror_one(src, dest_name, tail_bytes=None):
    try:
        st = os.stat(src)
    except OSError:
        return
    sig = (st.st_mtime, st.st_size)
    if _mirrored.get(src) == sig:
        return
    dest = os.path.join(SERVER_WATCH_FOLDER, SHARE_SUBFOLDER, dest_name)
    try:
        if tail_bytes and st.st_size > tail_bytes:
            with open(src, "rb") as f:
                f.seek(st.st_size - tail_bytes)
                data = f.read()
            data = data[data.find(b"\n") + 1:]          # start on a whole line
            with open(dest, "wb") as f:
                f.write(data)
        else:
            shutil.copyfile(src, dest)
        _mirrored[src] = sig
    except OSError as e:
        log.debug(f"Log mirror failed ({dest_name}): {e}")


def mirror_log_to_share():
    """Copy client.log, and the AHK log if there is one, into this machine's
    share subfolder. Files that haven't changed since the last copy are skipped."""
    if not ensure_share_subfolder():
        return
    _mirror_one(LOG_PATH, "client.log")
    ahk_log = next((p for p in AHK_LOG_PATHS if os.path.isfile(p)), None)
    if ahk_log:
        _mirror_one(ahk_log, "ahk.log", AHK_LOG_MIRROR_BYTES)


def _share_upkeep_loop():
    """Background thread: keep the share subfolder in place, and mirror the
    logs every LOG_MIRROR_INTERVAL seconds (LOG_MIRROR_FAST_INTERVAL while
    CTSTracking's Logs page is open)."""
    last_mirror = 0
    while True:
        ensure_share_subfolder()
        interval = LOG_MIRROR_FAST_INTERVAL if _fast_mirror else LOG_MIRROR_INTERVAL
        if time.time() - last_mirror >= interval:
            mirror_log_to_share()
            last_mirror = time.time()
        time.sleep(min(SHARE_UPKEEP_INTERVAL, LOG_MIRROR_FAST_INTERVAL) if _fast_mirror else SHARE_UPKEEP_INTERVAL)


# ===========================================================================
# WATCHDOG
# ===========================================================================

WATCHED_EXTENSIONS = {".xml", ".do3"}


class ForwardHandler(FileSystemEventHandler):
    """
    Detects new and re-saved .xml and .do3 files in the Dolphin folder.
    Captures ctime immediately on detection, debounces, then forwards.
    """

    def __init__(self):
        self._pending = {}   # filepath -> (ctime, fire_at)
        self._lock = threading.Lock()
        self._start_debounce_loop()

    def _start_debounce_loop(self):
        def loop():
            while True:
                time.sleep(0.05)
                now = time.time()
                to_fire = []
                with self._lock:
                    for path, (ctime, fire_at) in list(self._pending.items()):
                        if now >= fire_at:
                            to_fire.append((path, ctime))
                            del self._pending[path]
                for path, ctime in to_fire:
                    self._process(path, ctime)
        threading.Thread(target=loop, daemon=True).start()

    def _should_handle(self, filepath):
        return (os.path.splitext(filepath)[1].lower() in WATCHED_EXTENSIONS
                and os.path.basename(filepath).lower() not in DOLPHIN5_SKIP_FILENAMES)

    def on_created(self, event):
        if not event.is_directory and self._should_handle(event.src_path):
            ctime = get_file_ctime(event.src_path)
            log.debug(f"Detected: {os.path.basename(event.src_path)} (ctime={ctime})")
            with self._lock:
                self._pending[event.src_path] = (ctime, time.time() + DEBOUNCE_SECONDS)

    def on_moved(self, event):
        if not event.is_directory and self._should_handle(event.dest_path):
            ctime = get_file_ctime(event.dest_path)
            log.debug(f"Moved in: {os.path.basename(event.dest_path)} (ctime={ctime})")
            with self._lock:
                self._pending[event.dest_path] = (ctime, time.time() + DEBOUNCE_SECONDS)

    def on_modified(self, event):
        # Dolphin5 may re-save a race's files after an edit; resend them so the
        # share has the latest. Each write pushes the debounce back.
        path = event.src_path
        if not event.is_directory and self._should_handle(path):
            with self._lock:
                ctime = self._pending.get(path, (get_file_ctime(path), 0))[0]
                self._pending[path] = (ctime, time.time() + DEBOUNCE_SECONDS)

    def _process(self, filepath, ctime):
        if not os.path.exists(filepath):
            log.warning(f"File gone before processing: {filepath}")
            return
        filename = os.path.basename(filepath)
        if not wait_for_file_ready(filepath):
            log.error(f"Skipping {filename}: file never became ready (still empty or changing)")
            return
        # Both types keep Dolphin5's own name: CTSTracking parses the .xml name,
        # and Meet Manager imports .do3 by name. The PC's share folder keeps
        # the pools apart.
        log.info(f"Processing: {filename}")
        copy_to_server(filepath, filename)


# ===========================================================================
# FOLDER WATCHING WITH RETRY
# ===========================================================================

def _watch_folder_when_present(observer, handler, path, label):
    """
    Add a folder to the watchdog observer once it exists. A missing folder is
    normal (GEN7 machines have no C:\\CTSDolphin), so this never pops up and
    never creates the folder -- it logs once and keeps checking quietly.
    """
    def attempt():
        logged_missing = False
        while True:
            if os.path.isdir(path):
                try:
                    # recursive: Dolphin5 may save races in C:\CTSDolphin itself
                    # or in a subfolder such as C:\CTSDolphin\Races (2.4.1+)
                    observer.schedule(handler, path, recursive=True)
                    log.info(f"Watching {label}: {path}")
                    return
                except Exception as e:
                    log.warning(f"Could not watch {label}: {e} — retrying in {DOLPHIN_FOLDER_RECHECK}s")
            elif not logged_missing:
                log.info(f"{label} folder not present: {path} — no files to forward "
                         f"(normal on a GEN7 machine); will start watching if it appears")
                logged_missing = True
            time.sleep(DOLPHIN_FOLDER_RECHECK)

    threading.Thread(target=attempt, daemon=True).start()


# ===========================================================================
# WINDOW: machine type prompt, startup, Check for updates
# ===========================================================================

PROGRAM_LABELS = {"gen7": "GEN7", "meetmanager": "Meet Manager", "dolphin5": "Dolphin5", "vicreo": "Vicreo"}


def ask_machine_type(root):
    """Modal prompt: GEN7 or Dolphin5. Returns the choice, or None if closed."""
    choice = {"value": None}
    dlg = tk.Toplevel(root)
    dlg.title("CTS Client")
    dlg.attributes("-topmost", True)
    dlg.resizable(False, False)
    tk.Label(dlg, text="Which timing PC is this?", font=("Segoe UI", 13), padx=20, pady=12).pack()
    row = tk.Frame(dlg, padx=20, pady=12)
    row.pack()
    for kind in launcher.TYPES:
        tk.Button(row, text=kind, width=12, font=("Segoe UI", 12),
                  command=lambda k=kind: (choice.update(value=k), dlg.destroy())).pack(side="left", padx=8)
    dlg.update_idletasks()
    x = (dlg.winfo_screenwidth() - dlg.winfo_width()) // 2
    y = (dlg.winfo_screenheight() - dlg.winfo_height()) // 3
    dlg.geometry(f"+{x}+{y}")
    dlg.grab_set()
    dlg.focus_force()
    root.wait_window(dlg)
    return choice["value"]


def _tray_image():
    """64x64 tray icon: white "C" on a blue circle."""
    img = Image.new("RGBA", (64, 64), (0, 0, 0, 0))
    d = ImageDraw.Draw(img)
    d.ellipse((2, 2, 62, 62), fill=(0, 90, 180, 255))
    d.arc((16, 16, 48, 48), 40, 320, fill=(255, 255, 255, 255), width=8)
    return img


def run_window(observer):
    root = tk.Tk()
    root.withdraw()

    global MACHINE_TYPE
    kind = launcher.detect_type() or ask_machine_type(root)
    MACHINE_TYPE = kind
    if kind:
        log.info(f"Machine type: {kind}")
    else:
        log.info("Machine type prompt closed -- no programs or scripts started")

    root.title(f"CTS Client {CLIENT_VERSION}")
    root.resizable(False, False)
    frame = tk.Frame(root, padx=22, pady=16)
    frame.pack()
    tk.Label(frame, text=f"{MACHINE_ID} — {kind or 'type not set'}",
             font=("Segoe UI", 15, "bold")).pack(anchor="w")
    programs_var = tk.StringVar(value="Programs: starting..." if kind else "Programs: not started")
    script_var = tk.StringVar(value="AHK: checking..." if kind else "AHK: not started")
    tk.Label(frame, textvariable=programs_var, font=("Segoe UI", 12), justify="left").pack(anchor="w", pady=(6, 0))
    tk.Label(frame, textvariable=script_var, font=("Segoe UI", 12)).pack(anchor="w")
    if launcher.DRY_RUN:
        tk.Label(frame, text="DEV RUN: nothing is launched (set CTS_LAUNCH=1)",
                 fg="#B00020", font=("Segoe UI", 9)).pack(anchor="w")
    buttons = tk.Frame(frame)
    buttons.pack(anchor="w", pady=(12, 0))
    button = tk.Button(buttons, text="Check for updates", state="disabled", font=("Segoe UI", 11), padx=10, pady=3)
    button.pack(side="left")
    redeploy_button = tk.Button(buttons, text="Re-deploy", state="disabled", font=("Segoe UI", 11), padx=10, pady=3)
    redeploy_button.pack(side="left", padx=(8, 0))
    if kind:
        tk.Label(frame, text="Re-deploy opens any missing program and the AHK script.",
                 fg="#555555", font=("Segoe UI", 9)).pack(anchor="w", pady=(4, 0))
    deploy_lock = threading.Lock()

    def set_from_thread(var, text):
        root.after(0, var.set, text)

    def deploy(reason):
        """Startup, and Re-deploy (button or CTSTracking): open whatever of this
        type's programs isn't running, and start the newest AHK script if it
        isn't. Anything already running is left alone. One at a time."""
        if not deploy_lock.acquire(blocking=False):
            log.info(f"Deploy ({reason}) skipped: one is already running")
            return
        root.after(0, lambda: redeploy_button.config(state="disabled"))
        try:
            log.info(f"Deploy: {reason}")
            paths = launcher.load_program_paths(INSTALL_DIR)
            # Script first, then programs, then start it (as planned); the sync
            # is what can take a few seconds if the share is slow.
            script = launcher.sync_script(kind, INSTALL_DIR)
            results = launcher.launch_programs(kind, paths)
            set_from_thread(programs_var, "Programs: " + ", ".join(
                f"{PROGRAM_LABELS[k]} {s}" for k, s in results))
            status = launcher.start_script(kind, script) if script else "No AHK script found"
            set_from_thread(script_var, "AHK: " + status)
            log.info(f"Deploy done: {', '.join(f'{k} {s}' for k, s in results)}; AHK {status}")
        except Exception as e:
            log.exception("Deploy failed")
            set_from_thread(script_var, f"Deploy error: {e}")
        finally:
            deploy_lock.release()
        root.after(0, lambda: (button.config(state="normal"), redeploy_button.config(state="normal")))

    def startup():
        deploy("startup")

    def redeploy(reason="Re-deploy button"):
        set_from_thread(programs_var, "Programs: re-deploying...")
        threading.Thread(target=deploy, args=(reason,), daemon=True).start()

    redeploy_button.config(command=redeploy)
    if kind:
        global _redeploy_handler
        _redeploy_handler = lambda source: root.after(0, redeploy, f"Re-deploy from {source}")

    def check_updates():
        button.config(state="disabled")
        script_var.set("AHK: checking...")

        def work():
            try:
                status = launcher.update_scripts(kind, INSTALL_DIR)
            except Exception as e:
                log.exception("Check for updates failed")
                status = f"update error: {e}"
            set_from_thread(script_var, "AHK: " + status)
            root.after(0, lambda: button.config(state="normal"))
        threading.Thread(target=work, daemon=True).start()

    button.config(command=check_updates)
    if kind:
        threading.Thread(target=startup, daemon=True).start()

    tray = None

    def show_window():
        root.deiconify()
        root.lift()
        root.focus_force()

    def stop_client():
        show_window()   # so the question isn't hidden behind other windows
        if messagebox.askyesno("CTS Client",
                               "Stop CTS Client?\n\nRace files will no longer be relayed from this PC.",
                               icon="warning", parent=root):
            log.info("Shutting down.")
            if tray:
                tray.stop()
            observer.stop()
            root.destroy()

    if _TRAY:
        # Closing the window hides it to the tray; Exit is on the tray menu.
        # pystray runs its own thread, so every menu action hops to Tk's.
        def on_tk(fn):
            return lambda icon=None, item=None: root.after(0, fn)

        def tray_update():
            show_window()
            if str(button["state"]) == "normal":
                check_updates()

        tray = pystray.Icon(
            "CTS_Client", _tray_image(),
            f"CTS Client {CLIENT_VERSION} - {MACHINE_ID}",
            menu=pystray.Menu(
                pystray.MenuItem("Show status", on_tk(show_window), default=True),
                pystray.MenuItem("Check for updates", on_tk(tray_update)),
                pystray.MenuItem("Re-deploy", on_tk(lambda: (show_window(), redeploy("tray menu")) if kind else show_window())),
                pystray.Menu.SEPARATOR,
                pystray.MenuItem("Exit CTS Client", on_tk(stop_client)),
            ))
        tray.run_detached()
        root.protocol("WM_DELETE_WINDOW", root.withdraw)
        tk.Label(frame, text="Closing this window keeps CTS Client running in the tray.",
                 fg="#555555", font=("Segoe UI", 9)).pack(anchor="w", pady=(10, 0))
    else:
        root.protocol("WM_DELETE_WINDOW", stop_client)
    root.deiconify()
    root.mainloop()


# ===========================================================================
# MAIN
# ===========================================================================

if __name__ == "__main__":
    # Single-instance guard — create a named mutex; if it already exists another
    # copy is running, so show a message and exit immediately.
    _mutex = ctypes.windll.kernel32.CreateMutexW(None, True, "CTSTrackerClient_SingleInstance")
    if ctypes.windll.kernel32.GetLastError() == 183:  # ERROR_ALREADY_EXISTS
        ctypes.windll.user32.MessageBoxW(
            0,
            "CTS Tracker Client is already running on this machine.",
            "CTS Tracker Client",
            0x30,  # MB_ICONWARNING | MB_OK
        )
        sys.exit(0)

    SHARE_SUBFOLDER = get_share_subfolder_name()

    log.info("=" * 50)
    log.info(f"CTS Tracker Client {CLIENT_VERSION} starting")
    log.info(f"  Machine ID:  {MACHINE_ID}  (from computer name)")
    log.info(f"  Running from: {INSTALL_DIR}")
    # Only the packaged .exe is checked -- `python client.py` from the repo is a dev run.
    if getattr(sys, "frozen", False) and not INSTALL_OK:
        log.warning(f"Running from {INSTALL_DIR}, expected {EXPECTED_INSTALL_DIR}")
        warn_popup(
            f"CTS Tracker Client is running from:\n\n  {INSTALL_DIR}\n\n"
            f"It should be installed at {EXPECTED_INSTALL_DIR} on this machine "
            f"(not run from Google Drive or another synced folder).\n\n"
            f"It will keep working, but please copy CTS_Client.exe to "
            f"{EXPECTED_INSTALL_DIR} and run it from there."
        )
    log.info(f"  Dolphin folder: {DOLPHIN_WATCH_FOLDER}")
    log.info(f"  Forwarding:  {os.path.join(SERVER_WATCH_FOLDER, SHARE_SUBFOLDER)}")
    if SHARE_SUBFOLDER.startswith("ipunknown_"):
        log.warning(f"No {TIMING_NETWORK_PREFIX}x address found -- is Ethernet connected?")
        warn_popup(
            f"No timing-network ({TIMING_NETWORK_PREFIX}x) address found on this machine.\n\n"
            f"Files will still be forwarded, to:\n  {SHARE_SUBFOLDER}\n\n"
            f"Check the Ethernet cable, then restart the client."
        )
    log.info("=" * 50)

    if not os.path.isdir(SERVER_WATCH_FOLDER):
        msg = (
            f"Cannot reach the server folder:\n\n"
            f"  {SERVER_WATCH_FOLDER}\n\n"
            f"Check that you are connected to the network and the server is online.\n\n"
            f"The client will start anyway and retry automatically when files arrive."
        )
        log.warning(f"Server watch folder not accessible: {SERVER_WATCH_FOLDER}")
        warn_popup(msg)
    else:
        ensure_share_subfolder()

    threading.Thread(target=_heartbeat_loop, daemon=True).start()
    threading.Thread(target=_share_upkeep_loop, daemon=True).start()

    handler = ForwardHandler()
    observer = Observer()
    observer.daemon = True
    observer.start()

    _watch_folder_when_present(observer, handler, DOLPHIN_WATCH_FOLDER, "Dolphin")

    log.info("Watching for files...")

    # Machine type, programs and AHK script (launcher.py), with a small window
    # showing the result and a "Check for updates" button. Closing the window
    # (after confirming) stops the client.
    run_window(observer)
