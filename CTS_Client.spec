# -*- mode: python ; coding: utf-8 -*-
import os
import re

# Windows version info (Properties > Details, Explorer hover), taken from
# CLIENT_VERSION in client.py so it can't drift from the real version.
with open('client.py', encoding='utf-8') as f:
    CLIENT_VERSION = re.search(r'^CLIENT_VERSION\s*=\s*"([^"]+)"', f.read(), re.M).group(1)
_nums = tuple((list(map(int, CLIENT_VERSION.split('.'))) + [0, 0, 0, 0])[:4])
os.makedirs('build', exist_ok=True)
VERSION_FILE = os.path.join('build', 'cts_client_version.txt')
with open(VERSION_FILE, 'w', encoding='utf-8') as f:
    f.write(f"""VSVersionInfo(
  ffi=FixedFileInfo(filevers={_nums}, prodvers={_nums}, mask=0x3f, flags=0x0,
                    OS=0x40004, fileType=0x1, subtype=0x0, date=(0, 0)),
  kids=[
    StringFileInfo([StringTable('040904B0', [
      StringStruct('FileDescription', 'CTS Client'),
      StringStruct('FileVersion', '{CLIENT_VERSION}'),
      StringStruct('ProductName', 'CTS Client'),
      StringStruct('ProductVersion', '{CLIENT_VERSION}'),
      StringStruct('OriginalFilename', 'CTS_Client.exe')])]),
    VarFileInfo([VarStruct('Translation', [1033, 1200])])
  ]
)
""")

a = Analysis(
    ['client.py'],
    pathex=[],
    binaries=[],
    # Fallback AHK scripts, unpacked at runtime to <_MEIPASS>\ahk (see launcher.py).
    datas=[('ahk/GEN7_v*.ahk', 'ahk'), ('ahk/Dolphin5_v*.ahk', 'ahk')],
    hiddenimports=['pystray._win32'],
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=[],
    noarchive=False,
    optimize=0,
)
pyz = PYZ(a.pure)

exe = EXE(
    pyz,
    a.scripts,
    a.binaries,
    a.datas,
    [],
    name='CTS_Client',
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=True,
    upx_exclude=[],
    runtime_tmpdir=None,
    console=False,   # tray app (2.3.1+); logs go to client.log
    disable_windowed_traceback=False,
    argv_emulation=False,
    target_arch=None,
    codesign_identity=None,
    entitlements_file=None,
    version=VERSION_FILE,
)
