"""
announcer_helper.py - PA announcer for the Spotify PC.

Runs on the PC whose sound goes to the PA. It does three things:

  1. Music duck: fades ONE program (Spotify by default) down to silent or
     back up to full, using that program's own slider in the Windows Volume
     Mixer. The PC's main volume is never touched, so announcements still
     play at full volume while the music is down. Replaces
     SoundSetVolume-Script.ahk (which faded the whole PC).
  2. Speech: turns text into audio with Piper or Kokoro (both offline,
     voice kept loaded) and plays it through the PC's normal sound output.
     Kokoro sounds more natural but is slower (~1 s a line); if it is chosen
     and fails, that line is made with Piper instead, so the PA never goes
     silent because of it. CTSTracking sends the next line or two ahead of
     time (/prepare, during the race), so Announce plays a ready-made file.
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
    /prepare?text=...  make this line now, play it later (no sound)
    /status            JSON: voice loaded, music app running, its volume, ...

It also finds the CTSTracking server on its own (the same LAN broadcast
CTS_Client uses) and checks in every few seconds with its status and its
new log lines, so the server always knows where the announcer is, whether
it is alive, and shows its log (Logs page) and any problem (dashboard).

Failures are silent on the PA by design: anything that goes wrong is
logged and answered with an error, never spoken, and the music is never
turned up unless asked.

Run:  pyw -3.13 announcer_helper.py         tray icon, no window (normal use; the
                                            Start menu / Startup shortcuts do this)
      py -3.13 announcer_helper.py --console   old way: log in a terminal window
Settings in announcer.ini. install_shortcuts.bat makes the Start menu entry
and starts the helper with Windows.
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

HELPER_VERSION = "0.7.0"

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
    "voice": r"voices\en_US-lessac-medium.onnx",          # Piper voice (always loaded: the fallback)
    "kokoro_model": r"voices\kokoro-v1.0.onnx",           # Kokoro files; missing = Kokoro unavailable
    "kokoro_voices": r"voices\voices-v1.0.bin",
    "clips_dir": "clips",
    # Voice settings below: CTSTracking's saved values replace these once it
    # has any (Peripherals > Announcer). Speeds: 1.0 = Piper's normal pace,
    # higher = faster, 0.5-2.0.
    "speech_volume": "1.0",             # 0.0-1.0, scales the generated audio
    "heat_speed": "1.0",                # heat reads ("Heat 4."); old name speech_speed still works
    "event_speed": "0.8",               # event reads ("Event 12. Girls 100 free. Heat 1 of 5.")
    "event_pause": "0.4",               # seconds of silence between the parts of an event read
    "engine": "piper",                  # piper | kokoro
    "kokoro_voice": "af_heart",         # Kokoro voice name (af_/am_ = US, bf_/bm_ = UK)
    "output_device": "default",         # where the voice plays: default = Windows default, or a device name
    "announce_duck": "on",              # on = cut the music while speaking; off = speak over it (testing)
    "discovery_port": "47200",          # CTSTracking's UDP discovery port
    "heartbeat_seconds": "5",
}


VOICE_LIMITS = {                        # the settings CTSTracking may change
    "heat_speed": (0.5, 2.0),
    "event_speed": (0.5, 2.0),
    "event_pause": (0.0, 3.0),
    "speech_volume": (0.0, 1.0),
    # music duck timing (Peripherals > PA Announcer > Music duck)
    "fade_down_seconds": (0.0, 30.0),
    "fade_up_seconds": (0.0, 30.0),
    "announce_duck_seconds": (0.0, 5.0),
    "announce_return_seconds": (0.0, 10.0),
}


VOICE_TEXT = {                          # text settings CTSTracking may change
    "engine": lambda v: v if v in ("piper", "kokoro") else None,
    "kokoro_voice": lambda v: v if v.replace("_", "").isalnum() and len(v) < 40 else None,
    "output_device": lambda v: v if 0 < len(v) <= 100 and v.isprintable() else None,
    "announce_duck": lambda v: v if v in ("on", "off") else None,
}
# Changing these doesn't change the sound of a line, so made lines still count.
NOT_VOICE = ("output_device", "announce_duck")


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
        "voice": path("voice"),
        "kokoro_model": path("kokoro_model"),
        "kokoro_voices": path("kokoro_voices"),
        "clips_dir": path("clips_dir"),
        **{k: clamp_voice(k, s.getfloat(k)) for k in VOICE_LIMITS},
        **{k: VOICE_TEXT[k](s[k].strip().lower()) or DEFAULTS[k] for k in VOICE_TEXT},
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
if sys.stderr is not None:          # pythonw (tray mode) has no console
    _sh = logging.StreamHandler()
    _sh.setFormatter(_fmt)
    log.addHandler(_sh)


class _LogRing(logging.Handler):
    """Keeps recent log lines, numbered, for the heartbeat to send to
    CTSTracking (its Logs page). Warnings and errors wake the heartbeat so
    the dashboard hears about them within a second or two."""

    def __init__(self, size=3000):
        super().__init__()
        import collections
        self.lines = collections.deque(maxlen=size)
        self.seq = 0
        self._ring_lock = threading.Lock()   # not self.lock: logging.Handler owns that

    def emit(self, record):
        try:
            line = self.format(record)
        except Exception:
            return
        with self._ring_lock:
            self.seq += 1
            self.lines.append((self.seq, line))
        if record.levelno >= logging.WARNING:
            HEARTBEAT_WAKE.set()

    def since(self, seq, limit=500):
        with self._ring_lock:
            out = [(n, l) for n, l in self.lines if n > seq]
        return out[:limit]


HEARTBEAT_WAKE = threading.Event()
LOG_RING = _LogRing()
LOG_RING.setFormatter(_fmt)
log.addHandler(LOG_RING)

LAST_ERROR = {"text": None, "at": None, "time": None}


def note_error(text):
    """A problem the dashboard should show (announcement failed, Kokoro fell
    back to Piper, ...). Logged as a warning too."""
    LAST_ERROR.update(text=text, at=time.strftime("%H:%M:%S"), time=time.time())
    log.warning(text)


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
    for k, check in VOICE_TEXT.items():
        v = check(str(values.get(k) or "").strip().lower())
        if v and v != SETTINGS[k]:
            SETTINGS[k] = v
            changed[k] = v
    if any(k.endswith("_seconds") for k in changed):
        try:
            DUCK.fade_down = SETTINGS["fade_down_seconds"]
            DUCK.fade_up = SETTINGS["fade_up_seconds"]
            DUCK.announce_duck = SETTINGS["announce_duck_seconds"]
            DUCK.announce_return = SETTINGS["announce_return_seconds"]
        except NameError:
            pass                   # at startup: MusicDuck is built from SETTINGS
    if changed.get("engine") == "kokoro" or "kokoro_voice" in changed:
        try:
            KOKORO.load_async()    # no-op once loaded
        except NameError:
            pass                   # at startup, before the engines exist
    if any(not k.endswith("_seconds") and k not in NOT_VOICE for k in changed):
        try:
            SPEAKER.forget_recent()   # lines made so far no longer match the voice
        except NameError:
            pass                      # at startup, before the speaker exists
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
                      "last_command": None, "error": None, "silent_since": None}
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
                if cur <= 0.02:
                    self.state["silent_since"] = self.state["silent_since"] or time.time()
                else:
                    self.state["silent_since"] = None
            except Exception as e:
                self.state["error"] = str(e)
                log.warning(f"Volume control error: {e}")
                vols, last_scan, target = [], 0.0, None
                self._silent.set()  # never hold an announcement on a volume error
                time.sleep(1)


# ===========================================================================
# SPEECH
# ===========================================================================

class KokoroEngine:
    """Kokoro (kokoro-onnx): more natural voice, ~0.5-1.5 s a line on a desk
    PC. Loaded in the background when its files are present; never required
    -- if it isn't loaded or a line fails, Speaker uses Piper for that line."""

    def __init__(self, model_path, voices_path):
        self.model_path, self.voices_path = model_path, voices_path
        self.k = None
        self.error = None
        self.loading = False
        self.voices = []
        self._lock = threading.Lock()

    def available(self):
        return os.path.isfile(self.model_path) and os.path.isfile(self.voices_path)

    def ready(self):
        return self.k is not None

    def load_async(self):
        if self.k is not None or self.loading:
            return
        if not self.available():
            self.error = f"Kokoro files not found ({os.path.basename(self.model_path)}, {os.path.basename(self.voices_path)})"
            return
        self.loading = True
        threading.Thread(target=self._load, daemon=True, name="kokoro").start()

    def _load(self):
        try:
            from kokoro_onnx import Kokoro
            t = time.time()
            self.k = Kokoro(self.model_path, self.voices_path)
            self.voices = sorted(v for v in self.k.get_voices() if v[:1] in ("a", "b"))  # English
            self.error = None
            log.info(f"Kokoro loaded in {time.time() - t:.1f}s ({len(self.voices)} English voices)")
        except Exception as e:
            self.k = None
            self.error = f"Kokoro could not load: {e}"
            log.error(self.error)
        finally:
            self.loading = False

    def synth(self, text, path, speed, pause, volume, voice):
        """Sentence by sentence, with `pause` seconds of silence between."""
        import re
        import numpy as np
        if voice not in self.voices:
            raise RuntimeError(f"Kokoro has no voice {voice!r}")
        lang = "en-gb" if voice.startswith("b") else "en-us"
        parts = [p for p in re.split(r"(?<=[.!?])\s+", text.strip()) if p]
        chunks, rate = [], 24000
        with self._lock:
            for i, part in enumerate(parts):
                samples, rate = self.k.create(part, voice=voice, speed=speed, lang=lang)
                if i and pause > 0:
                    chunks.append(np.zeros(int(rate * pause), dtype=np.float32))
                chunks.append(np.asarray(samples, dtype=np.float32))
        audio = np.clip(np.concatenate(chunks) * volume, -1.0, 1.0)
        tmp = path + ".tmp"
        with wave.open(tmp, "wb") as w:
            w.setnchannels(1)
            w.setsampwidth(2)
            w.setframerate(rate)
            w.writeframes((audio * 32767).astype("<i2").tobytes())
        os.replace(tmp, path)


class Speaker:
    """Keeps the Piper voice loaded (and Kokoro, if its files are there) and
    plays one announcement at a time. Only the newest request waits in line:
    a stale announcement queued behind a slow one is dropped, not read late."""

    def __init__(self, voice_path, clips_dir):
        self.voice_path = voice_path
        self.clips_dir = clips_dir
        self.piper_name = os.path.splitext(os.path.basename(voice_path))[0]
        self.voice = None
        self.voice_error = None
        self._jobs = queue.Queue(maxsize=1)
        self._lock = threading.Lock()   # Piper isn't promised to be thread-safe
        self.last_spoken = None
        self.last_engine = None          # engine that made the last line played
        self.speaking = False
        self.prepared = 0                # lines made ahead of time (since start)
        # Recent lines for the dashboard, oldest first: text -> {text, state,
        # at, engine, secs}. state: making / ready / failed / played.
        self.recent = {}
        self._recent_lock = threading.Lock()
        os.makedirs(self._cache_dir("piper"), exist_ok=True)
        threading.Thread(target=self._load, daemon=True, name="voice").start()
        threading.Thread(target=self._player, daemon=True, name="player").start()

    # -- setup ---------------------------------------------------------------

    def _cache_dir(self, engine):
        # Speed, pause and volume are part of each file's name, so a changed
        # setting makes a new file instead of replaying the old one; each
        # engine + voice has its own folder.
        name = self.piper_name if engine == "piper" else f"kokoro_{SETTINGS['kokoro_voice']}"
        return os.path.join(self.clips_dir, name, "cache")

    @property
    def cache_dir(self):
        return self._cache_dir(self._engine_wanted())

    def _load(self):
        try:
            from piper import PiperVoice
            t = time.time()
            self.voice = PiperVoice.load(self.voice_path)
            log.info(f"Voice loaded in {time.time() - t:.1f}s: {self.voice_path}")
            self._synth("Ready.", os.path.join(self._cache_dir("piper"), "_warmup.wav"), 1.0)
        except Exception as e:
            self.voice = None
            self.voice_error = str(e)
            log.error(f"Could not load voice {self.voice_path}: {e}")

    # -- generation ----------------------------------------------------------

    def _synth(self, text, path, speed, pause=0.0, volume=1.0):
        """Piper: write text to a WAV. Piper speaks sentence by sentence;
        `pause` adds that many seconds of silence between sentences."""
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

    @staticmethod
    def _engine_wanted():
        return "kokoro" if SETTINGS["engine"] == "kokoro" and KOKORO.ready() else "piper"

    def _text_wav(self, text):
        """(WAV path, engine) for this text at the current settings: made on
        first use and kept in the cache. Event lines use the event speed and
        pause, everything else ("Heat 4.") the heat speed. Kokoro chosen but
        failing -> Piper for this line (noted for the dashboard)."""
        import hashlib
        if self.is_event_line(text):
            speed, pause = SETTINGS["event_speed"], SETTINGS["event_pause"]
        else:
            speed, pause = SETTINGS["heat_speed"], 0.0
        volume = SETTINGS["speech_volume"]
        key = f"{speed:g}|{pause:g}|{volume:g}|{text}"
        name = hashlib.sha1(key.encode("utf-8")).hexdigest()[:16] + ".wav"

        if SETTINGS["engine"] == "kokoro":
            if KOKORO.ready():
                path = os.path.join(self._cache_dir("kokoro"), name)
                try:
                    if not os.path.exists(path):
                        os.makedirs(os.path.dirname(path), exist_ok=True)
                        t = time.time()
                        KOKORO.synth(text, path, speed, pause, volume, SETTINGS["kokoro_voice"])
                        log.info(f"Generated (Kokoro {SETTINGS['kokoro_voice']}) in {time.time() - t:.2f}s: {text!r}")
                    return path, "kokoro"
                except Exception as e:
                    note_error(f"Kokoro failed, using Piper for {text!r}: {e}")
            elif not KOKORO.loading:
                note_error(f"Kokoro not available ({KOKORO.error or 'not loaded'}), using Piper")
                KOKORO.load_async()
        if self.voice is None:
            raise RuntimeError(self.voice_error or "voice still loading")
        path = os.path.join(self._cache_dir("piper"), name)
        if not os.path.exists(path):
            t = time.time()
            self._synth(text, path, speed, pause, volume)
            log.info(f"Generated (Piper) in {time.time() - t:.2f}s: {text!r}")
        return path, "piper"

    # -- requests ------------------------------------------------------------

    def ready(self):
        return self.voice is not None or KOKORO.ready()

    def say(self, *texts):
        """Speak these lines one after another (one announcement)."""
        if not self.ready():
            raise RuntimeError(self.voice_error or "voice still loading")
        self._enqueue(texts)

    def heat(self, n):
        self.say(f"Heat {n}.")

    def prepare(self, text):
        """Generate now, play later (CTSTracking sends the locked heat and the
        one after it during the race). Quiet: errors are only logged."""
        if not text or not self.ready():
            return

        with self._recent_lock:
            if (self.recent.get(text) or {}).get("state") in ("making", "ready"):
                return             # already made (or being made): nothing new
        self._note(text, "making")

        def run():
            try:
                t = time.time()
                path, engine = self._text_wav(text)
                self.prepared += 1
                self._note(text, "ready", engine=engine, secs=round(time.time() - t, 2))
                log.info(f"Prepared ({engine}, {time.time() - t:.2f}s): {text!r}")
            except Exception as e:
                self._note(text, "failed")
                log.info(f"Prepare failed for {text!r}: {e}")
        threading.Thread(target=run, daemon=True, name="prepare").start()

    def _note(self, text, state, **extra):
        """Record a line's state for the dashboard (keeps the last 6) and
        send a heartbeat now so the change shows right away."""
        with self._recent_lock:
            item = self.recent.pop(text, {})
            item.update(extra, text=text, state=state, at=time.strftime("%H:%M:%S"))
            self.recent[text] = item
            while len(self.recent) > 6:
                self.recent.pop(next(iter(self.recent)))
        HEARTBEAT_WAKE.set()

    def forget_recent(self):
        """Voice settings changed: the lines made so far no longer match."""
        with self._recent_lock:
            self.recent.clear()
        HEARTBEAT_WAKE.set()

    def recent_lines(self):
        with self._recent_lock:
            return list(self.recent.values())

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
                self.speaking = True
                ducking = SETTINGS["announce_duck"] == "on"
                if ducking:
                    DUCK.announce_start()  # cut the music while the line is made
                made = [self._text_wav(t) for t in texts]
                label = " ".join(texts)
                if ducking and not DUCK.wait_silent(DUCK.announce_duck + 2):
                    log.warning("Music not silent in time, announcing anyway")
                log.info(f"Playing: {label!r}" + ("" if ducking else " (over the music: announcement duck OFF)"))
                where = "default"
                for path, _engine in made:
                    where = OUTPUT.play(path)
                if where != "default":
                    log.info(f"Played on {where}")
                self.last_engine = made[-1][1] if made else None
                for t, (_path, eng) in zip(texts, made):
                    self._note(t, "played", engine=eng)
                self.last_spoken = {"text": label, "at": time.strftime("%H:%M:%S"),
                                    "engine": self.last_engine}
            except Exception as e:
                note_error(f"Announcement failed, stayed silent: {e}")
            finally:
                self.speaking = False
                if ducking:
                    DUCK.announce_end(more_waiting=not self._jobs.empty())
                HEARTBEAT_WAKE.set()   # dashboard shows it right away


# ===========================================================================
# VOICE OUTPUT
# ===========================================================================

class AudioOut:
    """Where the voice plays. "default" = the Windows default output (as
    before 0.7.0, with winsound). A device name = that output, through
    sounddevice/WASAPI, so the voice can go somewhere other than the music
    (testing: voice on the laptop speakers, Spotify on the jack). A missing
    device falls back to the Windows default, so the voice is never lost."""

    def __init__(self):
        self._lock = threading.Lock()
        self.devices = []          # [(sounddevice index, name)]
        self.error = None
        self.refresh()

    def refresh(self):
        """Re-read the output list (picks up a plugged-in USB adapter)."""
        try:
            import sounddevice as sd
            with self._lock:
                sd._terminate()
                sd._initialize()
                api = next(i for i, a in enumerate(sd.query_hostapis()) if "WASAPI" in a["name"])
                self.devices = [(i, d["name"]) for i, d in enumerate(sd.query_devices())
                                if d["hostapi"] == api and d["max_output_channels"] > 0]
                self.error = None
        except Exception as e:
            self.devices = []
            self.error = f"output list not available ({e})"
            log.info(f"Voice output: {self.error}; using the Windows default")

    def names(self):
        return [n for _, n in self.devices]

    def _find(self, wanted):
        return next((i for i, n in self.devices if n.lower() == wanted.lower()), None)

    def play(self, path):
        """Play a WAV; returns where it played."""
        wanted = SETTINGS["output_device"]
        if wanted == "default":
            winsound.PlaySound(path, winsound.SND_FILENAME)
            return "default"
        idx = self._find(wanted)
        if idx is None:
            self.refresh()
            idx = self._find(wanted)
        if idx is None:
            note_error(f"Voice output {wanted!r} not found, played on the Windows default")
            winsound.PlaySound(path, winsound.SND_FILENAME)
            return "default"
        import numpy as np
        import sounddevice as sd
        with wave.open(path, "rb") as w:
            rate, ch, width = w.getframerate(), w.getnchannels(), w.getsampwidth()
            frames = w.readframes(w.getnframes())
        if width != 2:
            raise RuntimeError(f"unexpected WAV sample width {width}")
        data = np.frombuffer(frames, dtype=np.int16).reshape(-1, ch)
        with self._lock:
            outs = sd.query_devices(idx)["max_output_channels"]
            if ch == 1 and outs >= 2:
                data = np.repeat(data, 2, axis=1)       # mono voice on both sides
            sd.play(data, rate, device=idx, blocking=True,
                    extra_settings=sd.WasapiSettings(auto_convert=True))
        return self.devices[[i for i, _ in self.devices].index(idx)][1]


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
    """Check in every heartbeat_seconds (sooner after an announcement or a
    warning) with the status and every log line CTSTracking hasn't had yet."""
    server = None
    sent_upto = 0           # last log line CTSTracking acknowledged
    while True:
        if server is None:
            server = _discover_server(SETTINGS["discovery_port"])
            if server:
                log.info(f"CTSTracking found at {server[0]}:{server[1]}")
                SERVER["address"] = f"{server[0]}:{server[1]}"
            else:
                SERVER["address"] = None
                HEARTBEAT_WAKE.wait(SETTINGS["heartbeat_seconds"])
                HEARTBEAT_WAKE.clear()
                continue
        try:
            lines = LOG_RING.since(sent_upto)
            body = dict(status_fn(), log=[l for _, l in lines])
            req = urllib.request.Request(
                f"http://{server[0]}:{server[1]}/api/announcer/heartbeat",
                data=json.dumps(body).encode(),
                headers={"Content-Type": "application/json"}, method="POST")
            reply = json.loads(urllib.request.urlopen(req, timeout=5).read() or b"{}")
            if lines:
                sent_upto = lines[-1][0]
            if "reset_duck" in reply:
                DUCK.set_reset_control(reply["reset_duck"], "CTSTracking")
            if reply.get("voice"):
                apply_voice(reply["voice"], "CTSTracking")
        except Exception as e:
            log.info(f"Lost CTSTracking ({e}); searching again")
            server = None
        HEARTBEAT_WAKE.wait(SETTINGS["heartbeat_seconds"])
        HEARTBEAT_WAKE.clear()


# ===========================================================================
# HTTP
# ===========================================================================

DUCK = MusicDuck(SETTINGS["duck_app"], SETTINGS["fade_down_seconds"],
                 SETTINGS["fade_up_seconds"], SETTINGS["announce_duck_seconds"],
                 SETTINGS["announce_return_seconds"])
KOKORO = KokoroEngine(SETTINGS["kokoro_model"], SETTINGS["kokoro_voices"])
SPEAKER = Speaker(SETTINGS["voice"], SETTINGS["clips_dir"])
OUTPUT = AudioOut()
if KOKORO.available():
    KOKORO.load_async()   # loaded even if Piper is chosen, so it can be switched to at once


def status():
    return {
        "helper_version": HELPER_VERSION,
        "machine": socket.gethostname(),
        "port": SETTINGS["port"],
        "voice_loaded": SPEAKER.ready(),
        "piper_loaded": SPEAKER.voice is not None,
        "voice_error": SPEAKER.voice_error,
        "voice": os.path.splitext(os.path.basename(SETTINGS["voice"]))[0],
        **{k: SETTINGS[k] for k in VOICE_LIMITS},
        **{k: SETTINGS[k] for k in VOICE_TEXT},
        "voice_settings_from": VOICE_SOURCE["from"],
        "clips_folder": SPEAKER.cache_dir,
        "engine_in_use": Speaker._engine_wanted(),
        "last_engine": SPEAKER.last_engine,
        "kokoro_loaded": KOKORO.ready(),
        "kokoro_loading": KOKORO.loading,
        "kokoro_error": KOKORO.error,
        "kokoro_voices": KOKORO.voices,
        "speaking": SPEAKER.speaking,
        "prepared": SPEAKER.prepared,
        "recent_lines": SPEAKER.recent_lines(),
        "output_devices": OUTPUT.names(),
        "output_error": OUTPUT.error,
        "last_error": LAST_ERROR["text"],
        "last_error_at": LAST_ERROR["at"],
        "last_error_age": round(time.time() - LAST_ERROR["time"], 1) if LAST_ERROR["time"] else None,
        "music_silent_seconds": (round(time.time() - DUCK.state["silent_since"], 1)
                                 if DUCK.state["silent_since"] else None),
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


# ===========================================================================
# TRAY ICON  (pythonw: no console window; right-click menu)
# ===========================================================================

def _message_box(text, yes_no=False):
    """Windows message box from a windowless process. yes_no -> True on Yes."""
    import ctypes
    flags = 0x4 | 0x20 if yes_no else 0x40      # YESNO+QUESTION / INFORMATION
    flags |= 0x40000 | 0x10000                   # topmost, bring to the front
    r = ctypes.windll.user32.MessageBoxW(None, text, "CTS Announcer", flags)
    return r == 6


def tray_state():
    """(colour, one-line tooltip) for the tray icon."""
    if not SERVER["address"]:
        return "red", "No CTSTracking server found"
    problems = []
    if SPEAKER.voice is None:
        problems.append("Piper voice not loaded")
    if SETTINGS["engine"] == "kokoro" and not KOKORO.ready() and not KOKORO.loading:
        problems.append("Kokoro not available")
    if DUCK.state["app_running"] is False:
        problems.append(f"{SETTINGS['duck_app']} not found")
    if DUCK.state["error"]:
        problems.append("volume control error")
    if LAST_ERROR["time"] and time.time() - LAST_ERROR["time"] < 600:
        problems.append(f"problem at {LAST_ERROR['at']}")
    if problems:
        return "orange", "; ".join(problems)
    vol = DUCK.state["volume"]
    music = f"music {vol:.0%}" if vol is not None else "music ?"
    return "green", f"Ready, {Speaker._engine_wanted()}, {music}"


def _icon_image(colour):
    from PIL import Image, ImageDraw
    img = Image.new("RGBA", (64, 64), (0, 0, 0, 0))
    d = ImageDraw.Draw(img)
    fill = {"green": (40, 190, 80), "orange": (240, 150, 20), "red": (220, 50, 50)}[colour]
    d.ellipse((4, 4, 60, 60), fill=fill, outline=(20, 20, 20), width=3)
    d.rectangle((20, 24, 30, 40), fill=(255, 255, 255))                 # speaker
    d.polygon([(30, 24), (42, 14), (42, 50), (30, 40)], fill=(255, 255, 255))
    return img


def _restart(icon, httpd):
    """Start a fresh copy, then leave (the new one waits for the port)."""
    import subprocess
    log.info("Restart requested from the tray")
    args = [sys.executable, os.path.abspath(__file__)] + [a for a in sys.argv[1:]]
    subprocess.Popen(args, cwd=BASE_DIR, close_fds=True)
    icon.stop()
    httpd.shutdown()
    os._exit(0)


def run_tray(httpd):
    import pystray
    images = {c: _icon_image(c) for c in ("green", "orange", "red")}

    def music_up(icon, item):
        DUCK.volume_up("music up")

    def open_log(icon, item):
        os.startfile(os.path.join(BASE_DIR, "announcer.log"))

    def restart(icon, item):
        _restart(icon, httpd)

    def quit_(icon, item):
        # Ask on its own thread: a message box opened inside the tray's menu
        # handler blocks the tray's message loop, and its buttons never work.
        def ask():
            if _message_box("Quit the PA announcer?\n\nAnnouncements and the Spotify duck stop "
                            "until it is started again (Start menu > CTS Announcer).", yes_no=True):
                log.info("Quit from the tray")
                try:
                    icon.stop()
                except Exception:
                    pass
                httpd.shutdown()
                os._exit(0)
        threading.Thread(target=ask, daemon=True, name="quit-ask").start()

    icon = pystray.Icon("CTSAnnouncer", images["red"], f"CTS Announcer {HELPER_VERSION}",
                        menu=pystray.Menu(
                            pystray.MenuItem("Music up", music_up),
                            pystray.MenuItem("Open log", open_log),
                            pystray.Menu.SEPARATOR,
                            pystray.MenuItem("Restart helper", restart),
                            pystray.MenuItem("Quit", quit_)))

    def refresh(icon):
        icon.visible = True
        while True:
            try:
                colour, text = tray_state()
                icon.icon = images[colour]
                icon.title = f"CTS Announcer {HELPER_VERSION}: {text}"[:127]
            except Exception as e:
                log.debug(f"Tray refresh: {e}")
            time.sleep(2)
    icon.run(setup=refresh)


class _ExclusiveServer(ThreadingHTTPServer):
    """Windows lets two programs share a port marked reusable (the default
    for Python's HTTP server), so claim it exclusively: a second copy of the
    helper then fails to start instead of silently splitting the commands."""
    allow_reuse_address = False

    def server_bind(self):
        if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        super().server_bind()


def _bind(port, tries=20):
    """The HTTP server; also the one-copy-only check (a second helper can't
    have the port). Retries a few seconds for Restart's hand-over."""
    for i in range(tries):
        try:
            return _ExclusiveServer(("0.0.0.0", port), Handler)
        except OSError:
            time.sleep(0.5)
    return None


def main():
    console = "--console" in sys.argv
    log.info(f"Announcer helper {HELPER_VERSION} starting on port {SETTINGS['port']}, "
             f"ducking {SETTINGS['duck_app']}" + (" (console)" if console else " (tray)"))
    httpd = _bind(SETTINGS["port"])
    if httpd is None:
        msg = (f"Port {SETTINGS['port']} is in use: the announcer is probably already running "
               "(look for its icon in the tray). This copy will close.")
        log.error(msg)
        if not console:
            _message_box(msg)
        os._exit(1)
    threading.Thread(target=_heartbeat_loop, args=(status,), daemon=True,
                     name="heartbeat").start()
    if console:
        httpd.serve_forever()
        return
    threading.Thread(target=httpd.serve_forever, daemon=True, name="http").start()
    try:
        run_tray(httpd)
    except Exception as e:
        # No tray (pystray missing, ...): keep serving without an icon.
        log.error(f"Tray icon unavailable ({e}); running without it")
        while True:
            time.sleep(3600)


if __name__ == "__main__":
    main()
