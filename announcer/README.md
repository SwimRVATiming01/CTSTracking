# PA announcer helper

Runs on the PC whose sound goes to the PA (the Spotify PC). It ducks one program's volume (Spotify), speaks event and heat announcements with Piper or Kokoro, and checks in with CTSTracking (status + its log every few seconds: Peripherals > PA Announcer, the Logs page and a dashboard banner show them). See the docstring at the top of `announcer_helper.py` for details.

## Setup on a PC

1. Install Python 3.13 from python.org (the 64-bit Windows installer; Kokoro does not support 3.14+ yet). Start the helper with `py -3.13` / `pyw -3.13` so another installed Python is never picked by mistake.
2. Copy this whole `announcer` folder to the PC, e.g. `C:\CTSAnnouncer`.
3. In that folder:
   ```
   py -3.13 -m pip install -r requirements.txt
   py -3.13 -m piper.download_voices --data-dir voices en_US-lessac-medium
   ```
   For Kokoro (optional, ~350 MB), download these two files into `voices\`:
   - https://github.com/thewh1teagle/kokoro-onnx/releases/download/model-files-v1.0/kokoro-v1.0.onnx
   - https://github.com/thewh1teagle/kokoro-onnx/releases/download/model-files-v1.0/voices-v1.0.bin

   Without them the helper runs on Piper only. Choose the engine and Kokoro voice in CTSTracking (Peripherals > PA Announcer > Voice).
4. Optional: create `announcer.ini` to change settings (defaults shown):
   ```ini
   [announcer]
   port = 5070
   duck_app = Spotify.exe
   fade_down_seconds = 5
   fade_up_seconds = 5
   announce_duck_seconds = 0.3
   announce_return_seconds = 1
   voice = voices\en_US-lessac-medium.onnx
   speech_volume = 1.0
   # heat reads ("Heat 4."); 1.0 = normal, higher = faster (old name speech_speed still works)
   heat_speed = 1.0
   # event reads ("Event 12. ... Heat 1 of 5.")
   event_speed = 0.8
   # seconds of silence between parts of an event read
   event_pause = 0.4
   # piper | kokoro (normally chosen in CTSTracking instead)
   engine = piper
   kokoro_voice = af_heart
   kokoro_model = voices\kokoro-v1.0.onnx
   kokoro_voices = voices\voices-v1.0.bin
   heartbeat_seconds = 5
   ```
   Comments go on their own line: a `#` after a value on the same line becomes part of the value and stops the helper from starting.
   The voice settings (`speech_volume`, `heat_speed`, `event_speed`, `event_pause`, `engine`, `kokoro_voice`) are normally set in CTSTracking instead: Peripherals > PA Announcer > Voice. Once saved there they replace the .ini values, reach the helper within seconds, and need no restart. Every other .ini setting is read only at startup.
   On a test PC without Spotify, set `duck_app` to any program that plays sound (for example `chrome.exe` or `vlc.exe`).
5. Run `install_shortcuts.bat` once. It adds **CTS Announcer** to the Start menu and starts the helper at each Windows logon. Start it now from the Start menu (or double-click `CTS Announcer.bat`). It runs with no window, as an icon in the system tray:
   - green = ready, orange = a problem (hover for what), red = CTSTracking not found
   - right-click: **Music up**, **Open log**, **Restart helper**, **Quit** (asks first)
   - only one copy can run: a second one says so and closes.

   To see the log live in a window instead: `py -3.13 announcer_helper.py --console`. Allow it through Windows Firewall (Private networks) when asked.

## Commands (Companion Generic HTTP, GET or POST)

| Button | URL |
|---|---|
| Duck (reset) | `http://<announcer-pc>:5070/duck` |
| Volume up (clock 7 s) | `http://<announcer-pc>:5070/volume_up` |
| Music up (safety) | `http://<announcer-pc>:5070/music_up` |
| Announce | `http://<ctstracking>:5000/api/companion/announce` (says the heat locked at the last Reset: the schedule line after the heat just swum; silent if none) |
| Announce label | `http://<ctstracking>:5000/api/companion/announce_label` → `ANN E10 H4`, or `ANN --` when it would stay silent (poll into a custom variable) |
| Ready label | `http://<ctstracking>:5000/api/companion/announcer_ready` → `READY` / `OFFLINE` / `OFF` / `NO VOICE` |

Testing without Companion: open `http://<announcer-pc>:5070/status` in a browser, or `http://<announcer-pc>:5070/say?text=Testing one two` to hear it. On the server, `/api/announcer/preview` shows what Announce would say right now without speaking, and `/api/announcer/status` shows the helper's last check-in.

The log is `announcer.log` in this folder.
