"""
announcer_helper.py - PA announcer for the Spotify PC.

Runs on the PC whose sound goes to the PA. It does three things:

  1. Music duck: fades ONE program (Spotify by default) down to silent or
     back up to full, using that program's own slider in the Windows Volume
     Mixer. The PC's main volume is never touched, so announcements still
     play at full volume while the music is down. Replaces
     SoundSetVolume-Script.ahk (which faded the whole PC).
  2. Speech: turns text into audio with Piper (offline, voice kept loaded)
     and plays it through the PC's normal sound output.
  3. Voice settings: heat speed, event speed, event pause and volume come
     from announcer.ini, then from CTSTracking (Peripherals > Announcer)
     once it has saved any: no restart needed to change them. Every line is
     made when it is first asked for (a fraction of a second, done while the
     music fades) and kept in clips\\<voice>\\cache for next time.

Commands arrive over HTTP (GET or POST, so a Companion Generic HTTP button
can send them directly):

    /duck              fade the music to silent
    /volume_up         fade the music back to full
    /music_up          same as /volume_up (the "get me out of a stuck mute" button)
    /say?text=...      duck the music, then speak this text
    /heat?n=3          duck the music, then say "Heat 3."
    /voice?heat_speed=0.9&...   change voice settings now (CTSTracking sends these)
    /test              say a sample event line and heat line
    /status            JSON: voice loaded, music app running, its volume, ...

It also finds the CTSTracking server on its own (the same LAN broadcast
CTS_Client uses) and checks in every few seconds, so the server always
knows where the announcer is and whether it is alive.

Failures are silent on the PA by design: anything that goes wrong is
logged and answered with an error, never spoken, and the music is never
turned up unless asked.

Run:  python announcer_helper.py            (settings in announcer.ini)
"""

import configparser
import json
import logging
import os
import queue
import socket
import sys
import threading
import time
import urllib.parse
import urllib.request
import wave
import winsound
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from logging.handlers import RotatingFileHandler

HELPER_VERSION = "0.3.0"

BASE_DIR = (os.path.dirname(sys.executable) if getattr(sys, "frozen", False)
            else os.path.dirname(os.path.abspath(__file__)))

# ---------------------------------------------------------------------------
# SETTINGS  (announcer.ini next to this file overrides any of these)
# ---------------------------------------------------------------------------

DEFAULTS = {
    "port": "5070",                     # HTTP port Companion / CTSTracking send to  (not 5060: Chrome blocks that port)
    "duck_app": "Spotify.exe",          # program whose volume gets ducked
    "fade_down_seconds": "5",           # Reset duck: music to silent
    "fade_up_seconds": "5",             # volume up / music up: back to full
    "announce_duck_seconds": "0.3",     # announcement cuts the music (near-instant, no click)
    "announce_return_seconds": "1",     # music back after an announcement outside a reset break
    "voice": r"voices\en_US-lessac-medium.onnx",
    "clips_dir": "clips",
    # Voice settings below: CTSTracking's saved values replace these once it
    # has any (Peripherals > Announcer). Speeds: 1.0 = Piper's normal pace,
    # higher = faster, 0.5-2.0.
    "speech_volume": "1.0",             # 0.0-1.0, scales the generated audio
    "heat_speed": "1.0",                # heat reads ("Heat 4."); old name speech_speed still works
    "event_speed": "0.8",               # event reads ("Event 12. Girls 100 free. Heat 1 of 5.")
    "event_pause": "0.4",               # seconds of silence between the parts of an event read
    "discovery_port": "47200",          # CTSTracking's UDP discovery port
    "heartbeat_seconds": "10",
}


VOICE_LIMITS = {                        # the settings CTSTracking may change
    "heat_speed": (0.5, 2.0),
    "event_speed": (0.5, 2.0),
    "event_pause": (0.0, 3.0),
    "speech_volume": (0.0, 1.0),
}


def clamp_voice(key, value):
    lo, hi = VOICE_LIMITS[key]
    return round(min(hi, max(lo, float(value))), 2)


def load_settings():
    cp = configparser.ConfigParser()
    cp["announcer"] = DEFAULTS
    cp.read(os.path.join(BASE_DIR, "announcer.ini"), encoding="utf-8")
    s = cp["announcer"]
    # Old name: an .ini written before 0.3.0 sets speech_speed for heats.
    ini = configparser.ConfigParser()
    ini.read(os.path.join(BASE_DIR, "announcer.ini"), encoding="utf-8")
    if (ini.has_section("announcer") and not ini.has_option("announcer", "heat_speed")
            and ini.has_option("announcer", "speech_speed")):
        s["heat_speed"] = ini["announcer"]["speech_speed"]

    def path(key):
        p = s[key]
        return p if os.path.isabs(p) else os.path.join(BASE_DIR, p)

    return {
        "port": s.getint("port"),
        "duck_app": s["duck_app"].strip(),
        "fade_down_seconds": max(0.0, s.getfloat("fade_down_seconds")),
        "fade_up_seconds": max(0.0, s.getfloat("fade_up_seconds")),
        "announce_duck_seconds": max(0.0, s.getfloat("announce_duck_seconds")),
        "announce_return_seconds": max(0.0, s.getfloat("announce_return_seconds")),
        "voice": path("voice"),
        "clips_dir": path("clips_dir"),
        **{k: clamp_voice(k, s.getfloat(k)) for k in VOICE_LIMITS},
        "discovery_port": s.getint("discovery_port"),
        "heartbeat_seconds": max(2, s.getint("heartbeat_seconds")),
    }


SETTINGS = load_settings()
VOICE_SOURCE = {"from": "announcer.ini"}

# ---------------------------------------------------------------------------
# LOGGING
# ---------------------------------------------------------------------------

log = logging.getLogger("announcer")
log.setLevel(logging.INFO)
_fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
_fh = RotatingFileHandler(os.path.join(BASE_DIR, "announcer.log"),
                          maxBytes=1_000_000, backupCount=2, encoding="utf-8")
_fh.setFormatter(_fmt)
log.addHandler(_fh)
_sh = logging.StreamHandler()
_sh.setFormatter(_fmt)
log.addHandler(_sh)


def apply_voice(values, source):
    """Use these voice settings from now on (bad or missing ones ignored).
    Returns what changed."""
    changed = {}
    for k in VOICE_LIMITS:
        try:
            v = clamp_voice(k, values[k])
        except (KeyError, TypeError, ValueError):
            continue
        if v != SETTINGS[k]:
            SETTINGS[k] = v
            changed[k] = v
    VOICE_SOURCE["from"] = source
    if changed:
        log.info(f"Voice settings from {source}: {changed}")
    return changed


# ===========================================================================
# MUSIC DUCK  (one program's Volume Mixer slider)
# ===========================================================================

class MusicDuck:
    """All Windows audio (COM) calls happen on this one thread. A new
    command replaces whatever fade is running, from the current level, so
    the last command always wins (the old AHK script finished the first
    fade afterwards and could end up muted).

    The "reset break" runs from /duck (Reset) to /volume_up (7 s clock) or
    /music_up. An announcement always cuts the music first; during a break
    the music stays down afterwards, outside a break it comes back on its
    own. A volume up that arrives while the voice is talking is held until
    the voice is done."""

    TICK = 0.05  # seconds between volume steps

    def __init__(self, app_name, fade_down, fade_up, announce_duck, announce_return):
        self.app_name = app_name.lower()
        self.fade_down = fade_down
        self.fade_up = fade_up
        self.announce_duck = announce_duck
        self.announce_return = announce_return
        self._cmds = queue.Queue()
        self._flags = threading.Lock()
        self.in_break = False
        self.speaking = False
        # Reset duck / 7 s volume up from Companion. Off = those two commands
        # are ignored and the music is left exactly where it is (even if
        # silent). Set from CTSTracking (Peripherals); on until told otherwise.
        # Music up and the announcer's own cut/return always work.
        self.reset_control = True
        self._pending_up = False
        self.state = {"app_running": None, "volume": None, "target": None,
                      "last_command": None, "error": None}
        self._silent = threading.Event()  # set once a duck has finished
        threading.Thread(target=self._run, daemon=True, name="duck").start()

    def _fade(self, target, seconds, why):
        self._silent.clear()
        self._cmds.put((target, seconds, why))

    def set_reset_control(self, on, source):
        on = bool(on)
        if on != self.reset_control:
            self.reset_control = on
            log.info(f"Reset duck / volume up {'ON' if on else 'OFF'} (from {source})")

    def duck(self):
        """Reset: slow fade to silent; the reset break starts."""
        if not self.reset_control:
            log.info("Music: duck (reset) ignored, reset duck is OFF")
            return
        with self._flags:
            self.in_break = True
            self._pending_up = False
        self._fade(0.0, self.fade_down, "duck (reset)")

    def volume_up(self, why="volume up"):
        """7 s clock / music up: the break ends, slow fade back to full.
        Held until the voice is done if an announcement is playing.
        "music up" (the safety button) works even with reset duck OFF."""
        if why != "music up" and not self.reset_control:
            log.info(f"Music: {why} ignored, reset duck is OFF")
            return
        with self._flags:
            self.in_break = False
            if self.speaking:
                self._pending_up = True
                log.info(f"Music: {why} held until the announcement finishes")
                return
        self._fade(1.0, self.fade_up, why)

    def announce_start(self):
        with self._flags:
            self.speaking = True
        self._fade(0.0, self.announce_duck, "cut for announcement")

    def announce_end(self, more_waiting):
        with self._flags:
            self.speaking = False
            if more_waiting:
                return  # another announcement plays straight after: stay down
            if self._pending_up:
                self._pending_up = False
                secs, why = self.fade_up, "held volume up"
            elif not self.in_break:
                secs, why = self.announce_return, "back after announcement"
            else:
                return  # in a reset break: the 7 s clock brings it back
        self._fade(1.0, secs, why)

    def wait_silent(self, timeout):
        """Block until the last duck has finished (or there is no music
        program to duck). False if it timed out."""
        return self._silent.wait(timeout)

    def _sessions(self):
        from pycaw.pycaw import AudioUtilities
        out = []
        for s in AudioUtilities.GetAllSessions():
            try:
                if s.Process and s.Process.name().lower() == self.app_name:
                    out.append(s.SimpleAudioVolume)
            except Exception:
                pass  # a process exiting mid-scan
        return out

    def _run(self):
        import comtypes
        comtypes.CoInitialize()
        target = None
        step = 1.0
        last_scan = 0.0
        vols = []
        while True:
            try:
                target, secs, why = self._cmds.get(
                    timeout=self.TICK if target is not None else 1.0)
                self.state["target"] = target
                self.state["last_command"] = why
                log.info(f"Music: {why} ({secs:g}s)")
                step = 1.0 if secs <= 0 else self.TICK / secs
                last_scan = 0.0  # rescan now
            except queue.Empty:
                pass
            try:
                now = time.time()
                if now - last_scan > (0.5 if target is not None else 2.0):
                    vols = self._sessions()
                    last_scan = now
                    self.state["app_running"] = bool(vols)
                if not vols:
                    if target is not None:
                        log.warning(f"{self.app_name} has no sound session "
                                    "(not running or never played): nothing to fade")
                        if target == 0.0:
                            self._silent.set()  # nothing playing = already quiet
                        target = None
                    self.state["volume"] = None
                    continue
                cur = vols[0].GetMasterVolume()
                if target is not None:
                    if abs(cur - target) <= step:
                        cur = target
                        if target == 0.0:
                            self._silent.set()
                        target = None
                        log.info(f"Music volume now {cur:.0%}")
                    else:
                        cur = cur + step if target > cur else cur - step
                    for v in vols:
                        v.SetMasterVolume(cur, None)
                self.state["volume"] = round(cur, 2)
                self.state["error"] = None
            except Exception as e:
                self.state["error"] = str(e)
                log.warning(f"Volume control error: {e}")
                vols, last_scan, target = [], 0.0, None
                self._silent.set()  # never hold an announcement on a volume error
                time.sleep(1)


# ===========================================================================
# SPEECH
# ===========================================================================

class Speaker:
    """Keeps the Piper voice loaded and plays one announcement at a time.
    Only the newest request waits in line: a stale announcement queued
    behind a slow one is dropped, not read late."""

    def __init__(self, voice_path, clips_dir):
        self.voice_path = voice_path
        voice_name = os.path.splitext(os.path.basename(voice_path))[0]
        # Speed, pause and volume are part of each file's name, so a changed
        # setting makes a new file instead of replaying the old one.
        self.cache_dir = os.path.join(clips_dir, voice_name, "cache")
        self.voice = None
        self.voice_error = None
        self._jobs = queue.Queue(maxsize=1)
        self._lock = threading.Lock()   # Piper isn't promised to be thread-safe
        self.last_spoken = None
        os.makedirs(self.cache_dir, exist_ok=True)
        threading.Thread(target=self._load, daemon=True, name="voice").start()
        threading.Thread(target=self._player, daemon=True, name="player").start()

    # -- setup ---------------------------------------------------------------

    def _load(self):
        try:
            from piper import PiperVoice
            t = time.time()
            self.voice = PiperVoice.load(self.voice_path)
            log.info(f"Voice loaded in {time.time() - t:.1f}s: {self.voice_path}")
            self._synth("Ready.", os.path.join(self.cache_dir, "_warmup.wav"), 1.0)
        except Exception as e:
            self.voice = None
            self.voice_error = str(e)
            log.error(f"Could not load voice {self.voice_path}: {e}")

    # -- generation ----------------------------------------------------------

    def _synth(self, text, path, speed, pause=0.0, volume=1.0):
        """Write text to a WAV. Piper speaks sentence by sentence; `pause`
        adds that many seconds of silence between sentences."""
        from piper import SynthesisConfig
        cfg = SynthesisConfig(volume=volume, length_scale=1.0 / speed)
        tmp = path + ".tmp"
        with self._lock, wave.open(tmp, "wb") as w:
            first = True
            for chunk in self.voice.synthesize(text, syn_config=cfg):
                if first:
                    w.setframerate(chunk.sample_rate)
                    w.setsampwidth(chunk.sample_width)
                    w.setnchannels(chunk.sample_channels)
                    first = False
                elif pause > 0:
                    n = int(chunk.sample_rate * pause)
                    w.writeframes(b"\x00" * n * chunk.sample_width * chunk.sample_channels)
                w.writeframes(chunk.audio_int16_bytes)
        os.replace(tmp, path)

    @staticmethod
    def is_event_line(text):
        return text.strip().lower().startswith("event")

    def _text_wav(self, text):
        """WAV for this text at the current settings: made on first use and
        kept in the cache. Event lines use the event speed and pause,
        everything else ("Heat 4.") the heat speed."""
        import hashlib
        if self.is_event_line(text):
            speed, pause = SETTINGS["event_speed"], SETTINGS["event_pause"]
        else:
            speed, pause = SETTINGS["heat_speed"], 0.0
        volume = SETTINGS["speech_volume"]
        key = f"{speed:g}|{pause:g}|{volume:g}|{text}"
        name = hashlib.sha1(key.encode("utf-8")).hexdigest()[:16] + ".wav"
        path = os.path.join(self.cache_dir, name)
        if not os.path.exists(path):
            t = time.time()
            self._synth(text, path, speed, pause, volume)
            log.info(f"Generated in {time.time() - t:.2f}s: {text!r}")
        return path

    # -- requests ------------------------------------------------------------

    def ready(self):
        return self.voice is not None

    def say(self, *texts):
        """Speak these lines one after another (one announcement)."""
        if not self.ready():
            raise RuntimeError(self.voice_error or "voice still loading")
        self._enqueue(texts)

    def heat(self, n):
        self.say(f"Heat {n}.")

    def prepare(self, text):
        """Generate now, play later (e.g. the next event's line)."""
        if self.ready():
            threading.Thread(target=self._text_wav, args=(text,), daemon=True).start()

    def _enqueue(self, job):
        try:
            self._jobs.get_nowait()
            log.info("Dropped an older announcement that hadn't played yet")
        except queue.Empty:
            pass
        self._jobs.put(job)

    def _player(self):
        while True:
            texts = self._jobs.get()
            try:
                DUCK.announce_start()  # cut the music while the line is made
                paths = [self._text_wav(t) for t in texts]
                label = " ".join(texts)
                if not DUCK.wait_silent(DUCK.announce_duck + 2):
                    log.warning("Music not silent in time, announcing anyway")
                log.info(f"Playing: {label!r}")
                for path in paths:
                    winsound.PlaySound(path, winsound.SND_FILENAME)
                self.last_spoken = {"text": label, "at": time.strftime("%H:%M:%S")}
            except Exception as e:
                log.error(f"Announcement failed, staying silent: {e}")
            finally:
                DUCK.announce_end(more_waiting=not self._jobs.empty())


# ===========================================================================
# CTSTRACKING DISCOVERY + HEARTBEAT
# ===========================================================================

def _discover_server(port):
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
            sock.settimeout(3)
            sock.sendto(b"CTS_TRACKER_DISCOVER", ("255.255.255.255", port))
            data, addr = sock.recvfrom(1024)
            if data.startswith(b"CTS_TRACKER_HERE:"):
                return addr[0], int(data.split(b":")[1])
    except Exception:
        pass
    return None


SERVER = {"address": None}


def _heartbeat_loop(status_fn):
    server = None
    while True:
        if server is None:
            server = _discover_server(SETTINGS["discovery_port"])
            if server:
                log.info(f"CTSTracking found at {server[0]}:{server[1]}")
                SERVER["address"] = f"{server[0]}:{server[1]}"
            else:
                SERVER["address"] = None
                time.sleep(SETTINGS["heartbeat_seconds"])
                continue
        try:
            req = urllib.request.Request(
                f"http://{server[0]}:{server[1]}/api/announcer/heartbeat",
                data=json.dumps(status_fn()).encode(),
                headers={"Content-Type": "application/json"}, method="POST")
            reply = json.loads(urllib.request.urlopen(req, timeout=5).read() or b"{}")
            if "reset_duck" in reply:
                DUCK.set_reset_control(reply["reset_duck"], "CTSTracking")
            if reply.get("voice"):
                apply_voice(reply["voice"], "CTSTracking")
        except Exception as e:
            log.info(f"Lost CTSTracking ({e}); searching again")
            server = None
        time.sleep(SETTINGS["heartbeat_seconds"])


# ===========================================================================
# HTTP
# ===========================================================================

DUCK = MusicDuck(SETTINGS["duck_app"], SETTINGS["fade_down_seconds"],
                 SETTINGS["fade_up_seconds"], SETTINGS["announce_duck_seconds"],
                 SETTINGS["announce_return_seconds"])
SPEAKER = Speaker(SETTINGS["voice"], SETTINGS["clips_dir"])


def status():
    return {
        "helper_version": HELPER_VERSION,
        "machine": socket.gethostname(),
        "port": SETTINGS["port"],
        "voice_loaded": SPEAKER.ready(),
        "voice_error": SPEAKER.voice_error,
        "voice": os.path.splitext(os.path.basename(SETTINGS["voice"]))[0],
        **{k: SETTINGS[k] for k in VOICE_LIMITS},
        "voice_settings_from": VOICE_SOURCE["from"],
        "clips_folder": SPEAKER.cache_dir,
        "duck_app": SETTINGS["duck_app"],
        "duck_app_running": DUCK.state["app_running"],
        "music_volume": DUCK.state["volume"],
        "last_music_command": DUCK.state["last_command"],
        "in_reset_break": DUCK.in_break,
        "reset_duck_enabled": DUCK.reset_control,
        "volume_error": DUCK.state["error"],
        "last_spoken": SPEAKER.last_spoken,
        "server": SERVER["address"],
    }


class Handler(BaseHTTPRequestHandler):
    def _params(self):
        u = urllib.parse.urlparse(self.path)
        p = {k: v[-1] for k, v in urllib.parse.parse_qs(u.query).items()}
        n = int(self.headers.get("Content-Length") or 0)
        if n:
            body = self.rfile.read(n).decode("utf-8", "replace")
            try:
                if body.lstrip().startswith("{"):
                    p.update({k: str(v) for k, v in json.loads(body).items()})
                else:
                    p.update({k: v[-1] for k, v in urllib.parse.parse_qs(body).items()})
            except ValueError:
                pass
        return u.path.rstrip("/") or "/", p

    def _reply(self, code, obj):
        data = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _handle(self):
        path, p = self._params()
        try:
            if path == "/duck":
                DUCK.duck()
            elif path in ("/volume_up", "/music_up"):
                DUCK.volume_up(path.strip("/").replace("_", " "))
            elif path == "/reset_duck":
                DUCK.set_reset_control(str(p.get("on", "1")).lower() not in ("0", "false", "off"),
                                       self.client_address[0])
                return self._reply(200, {"ok": True, "reset_duck": DUCK.reset_control})
            elif path == "/say":
                text = (p.get("text") or "").strip()
                if not text:
                    return self._reply(400, {"ok": False, "error": "text is empty"})
                SPEAKER.say(text[:300])
            elif path == "/voice":
                changed = apply_voice(p, self.client_address[0])
                return self._reply(200, {"ok": True, "changed": changed,
                                         **{k: SETTINGS[k] for k in VOICE_LIMITS}})
            elif path == "/test":
                SPEAKER.say(p.get("event") or "Event 12. Girls 100 yard freestyle. Heat 1 of 5.",
                            p.get("heat") or "Heat 2.")
            elif path == "/prepare":
                SPEAKER.prepare((p.get("text") or "").strip()[:300])
            elif path == "/heat":
                n = int(p.get("n", ""))
                if not 1 <= n <= 99:
                    raise ValueError("heat out of range")
                SPEAKER.heat(n)
            elif path in ("/status", "/"):
                return self._reply(200, status())
            else:
                return self._reply(404, {"ok": False, "error": f"unknown command {path}"})
            return self._reply(200, {"ok": True})
        except Exception as e:
            log.warning(f"{path} failed: {e}")
            return self._reply(500, {"ok": False, "error": str(e)})

    do_GET = _handle
    do_POST = _handle

    def log_message(self, fmt, *args):
        log.info(f"{self.client_address[0]} {self.command} {self.path}")


def main():
    log.info(f"Announcer helper {HELPER_VERSION} starting on port {SETTINGS['port']}, "
             f"ducking {SETTINGS['duck_app']}")
    threading.Thread(target=_heartbeat_loop, args=(status,), daemon=True,
                     name="heartbeat").start()
    ThreadingHTTPServer(("0.0.0.0", SETTINGS["port"]), Handler).serve_forever()


if __name__ == "__main__":
    main()
