# PA announcer helper

Runs on the PC whose sound goes to the PA (the Spotify PC). It ducks one program's volume (Spotify), speaks event and heat announcements with Piper, and checks in with CTSTracking. See the docstring at the top of `announcer_helper.py` for details.

## Setup on a PC

1. Install Python 3.11+ ("Add to PATH" ticked).
2. Copy this whole `announcer` folder to the PC, e.g. `C:\CTSAnnouncer`.
3. In that folder:
   ```
   pip install -r requirements.txt
   python -m piper.download_voices --data-dir voices en_US-lessac-medium
   ```
4. Optional: create `announcer.ini` to change settings (defaults shown):
   ```ini
   [announcer]
   port = 5060
   duck_app = Spotify.exe
   fade_seconds = 5
   voice = voices\en_US-lessac-medium.onnx
   speech_volume = 1.0
   ```
   On a test PC without Spotify, set `duck_app` to any program that plays sound (for example `chrome.exe` or `vlc.exe`).
5. Run `python announcer_helper.py`. Allow it through Windows Firewall (Private networks) when asked. The first run makes the `Heat 1`–`Heat 40` clips in `clips\` (about a second).

## Commands (Companion Generic HTTP, GET or POST)

| Button | URL |
|---|---|
| Duck (reset) | `http://<announcer-pc>:5060/duck` |
| Volume up (clock 7 s) | `http://<announcer-pc>:5060/volume_up` |
| Music up (safety) | `http://<announcer-pc>:5060/music_up` |
| Announce | `http://<ctstracking>:5000/api/companion/announce` (add `?which=next` to announce the heat after GEN7's current one) |
| Ready label | `http://<ctstracking>:5000/api/companion/announcer_ready` → `READY` / `OFFLINE` / `OFF` / `NO VOICE` |

Testing without Companion: open `http://<announcer-pc>:5060/status` in a browser, or `http://<announcer-pc>:5060/say?text=Testing one two` to hear it. On the server, `/api/announcer/preview` shows what Announce would say right now without speaking, and `/api/announcer/status` shows the helper's last check-in.

The log is `announcer.log` in this folder.
