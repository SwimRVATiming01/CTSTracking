"""
routes.py - Flask app, dashboard HTML, and all API routes.
"""

import logging
import os
import re
import socket
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta

from flask import Flask, jsonify, render_template_string, request, abort

import config
import csv
import json
import companion_state
from version_info import get_git_version

from database import (
    get_active_meet, get_all_meets, create_meet, set_active_meet,
    get_schedule, get_sessions, override_start_time, clear_override,
    reorder_heats, add_manual_heat, get_breaks, add_break, update_break, delete_break, set_break_hidden,
    set_heat_hidden, set_heat_hidden_by_id, get_hidden_heats,
    get_race_dashboard, get_full_log, get_current_heat_state, resolve_heat_row,
    get_harvested_times, add_lane_post,
    add_manual_race_entry, update_race_entry,
    get_pending_summary, get_ingestion_log,
    export_race_log_csv, snapshot_db, get_snapshots,
    get_checklist_items, get_checklist_state, set_checklist_state,
    get_checklist_notes, add_checklist_note, delete_checklist_note,
)
from ingestion import (
    get_pending_schedule, approve_schedule, dismiss_pending_schedule,
    ingest_schedule_file, get_session_report_notice, dismiss_session_report_notice,
)
import checklist
import database

log = logging.getLogger("cts_tracker")

app = Flask(__name__)

# ---------------------------------------------------------------------------
# CLIENT HEARTBEAT STATE
# ---------------------------------------------------------------------------

DISCOVERY_PORT   = 47200
HEARTBEAT_STALE  = 60   # seconds before a client is considered offline

_clients      = {}   # machine_id -> last heartbeat dict
_clients_lock = threading.Lock()


def _udp_discovery_listener():
    """
    Listen for UDP broadcast discovery packets from clients.
    Responds with the Flask port so clients can find the server dynamically.
    """
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("", DISCOVERY_PORT))
        log.info(f"UDP discovery listener on port {DISCOVERY_PORT}")
        while True:
            try:
                data, addr = sock.recvfrom(1024)
                if data == b"CTS_TRACKER_DISCOVER":
                    sock.sendto(f"CTS_TRACKER_HERE:{config.FLASK_PORT}".encode(), addr)
            except Exception as e:
                log.warning(f"UDP discovery error: {e}")
    except Exception as e:
        log.error(f"UDP discovery listener failed: {e}")


threading.Thread(target=_udp_discovery_listener, daemon=True).start()


# ===========================================================================
# DASHBOARD HTML
# ===========================================================================

DASHBOARD_HTML = """
<!DOCTYPE html>
<html>
<head>
  <meta charset="UTF-8">
  <title>CTS Tracker</title>
  <link rel="icon" type="image/png" href="/static/swimrva_favicon_64.png">
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body { font-family: monospace; font-size: 12px; background: #1a1a2e; color: #e0e0e0; }

    /* ---- STICKY HEADER ---- */
    #sticky-top { position: sticky; top: 0; z-index: 50; }
    #pool-mismatch-banner { display: none; background: #8b1a1a; color: #fff; padding: 6px 14px;
                            font-size: 13px; border-bottom: 2px solid #e94560; }
    #pool-mismatch-banner.show { display: block; }
    #announcer-banner { display: none; background: #5a3a00; color: #ffe3a3; padding: 5px 14px;
                        font-size: 13px; border-bottom: 2px solid #c88a00; }
    #announcer-banner.show { display: block; }
    #announcer-banner.error { background: #6b1414; color: #fff; border-bottom-color: #e94560; }
    #announcer-banner button { margin-left: 10px; font-family: monospace; font-size: 11px; padding: 1px 8px;
                               border: none; border-radius: 3px; cursor: pointer; background: #2a2a2a; color: #ddd; }

    header { background: #16213e; padding: 8px 14px; display: flex; align-items: center;
             gap: 12px; border-bottom: 2px solid #0f3460; flex-wrap: wrap; }
    header h1 { font-size: 15px; color: #e94560; letter-spacing: 1px; white-space: nowrap; }
    .header-logo { height: 36px; width: auto; display: block; }
    .title-block { display: flex; flex-direction: column; line-height: 1.25;
                   position: relative; padding: 2px 10px; min-width: 150px; }
    /* SwimRVA logo as a faint watermark behind the title + meet name */
    .title-block::before { content: ""; position: absolute; inset: 0; z-index: 0; pointer-events: none;
                           background: url(/static/swimrva_logo.png) no-repeat center / contain;
                           opacity: 0.20; }
    .title-block > * { position: relative; z-index: 1; }
    .meet-name { color: #a0c4ff; font-size: 12px; }
    .version-tag { color: #666; font-size: 10px; }
    .version-tag.dirty { color: #d4a017; }
    .status-bar { display: flex; gap: 12px; font-size: 11px; margin-left: auto; flex-wrap: wrap; align-items: center; }
    .status-pill { background: #0f3460; padding: 2px 7px; border-radius: 10px; white-space: nowrap; }
    .status-pill.warn { background: #8b4000; }
    .pool-block { display: flex; flex-direction: column; gap: 1px; border-left: 3px solid; padding-left: 7px; line-height: 1.5; }
    .pool-block.p1 { border-color: #6bff6b; }
    .pool-block.p2 { border-color: #00cfff; }
    .pool-block .pool-label { font-size: 10px; font-weight: bold; letter-spacing: 1px; }
    .pool-block.p1 .pool-label { color: #6bff6b; }
    .pool-block.p2 .pool-label { color: #00cfff; }
    .pool-block .pool-row { font-size: 10px; color: #888; white-space: nowrap; }
    .pool-block .pool-row span { color: #e0e0e0; }

    /* LOGS PAGE */
    .logs-tabs { display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 8px; }
    .logs-tab { border: 1px solid #0f3460; background: #16213e; color: #a0c4ff; padding: 4px 10px;
                border-radius: 4px; cursor: pointer; font-family: monospace; font-size: 11px; }
    .logs-tab.active { background: #0f3460; color: #fff; border-color: #a0c4ff; }
    .logs-tab.stale { color: #666; border-style: dashed; }
    .logs-tab .age { color: #888; margin-left: 6px; }
    .logs-controls { display: flex; flex-wrap: wrap; gap: 12px; align-items: center;
                     font-size: 11px; color: #aaa; margin-bottom: 4px; }
    .logs-controls input[type=text] { background: #111; color: #ddd; border: 1px solid #333;
                     padding: 3px 6px; font-family: monospace; font-size: 11px; width: 180px; }
    .logs-controls select { background: #111; color: #ddd; border: 1px solid #333; font-size: 11px; }
    .logs-status { color: #888; }
    .logs-note { color: #555; font-size: 11px; margin-bottom: 6px; }
    .logs-body { background: #0b0b14; border: 1px solid #222; padding: 8px; margin: 0;
                 height: calc(100vh - 270px); overflow: auto; font-size: 11px; line-height: 1.35;
                 white-space: pre-wrap; word-break: break-all; color: #bbb; }
    .logs-panes { display: flex; gap: 6px; }
    .logs-pane { flex: 1 1 0; min-width: 0; display: flex; flex-direction: column; }
    .logs-pane-head { font-size: 11px; color: #a0c4ff; padding: 3px 6px; background: #16213e;
                      border: 1px solid #222; border-bottom: none; white-space: nowrap;
                      overflow: hidden; text-overflow: ellipsis; }
    .logs-pane-head.stale { color: #666; }
    .logs-pane-head .age { color: #888; margin-left: 6px; }
    .logs-redeploy { float: right; border: 1px solid #a0c4ff; background: #0f3460; color: #fff; cursor: pointer;
                     font-family: monospace; font-size: 10px; padding: 0 6px; border-radius: 3px; }
    .logs-body .ln-warn { color: #ffb347; }
    .logs-body .ln-err { color: #ff6b6b; font-weight: bold; }
    /* NAV */
    nav { background: #16213e; padding: 5px 14px; display: flex; gap: 6px;
          border-bottom: 1px solid #0f3460; align-items: center; }
    /* Tabs live in the header row (right side) since 2026-12-13 */
    header nav.header-nav { background: none; border: none; padding: 0; margin-left: auto;
                            flex-wrap: wrap; justify-content: flex-end; }
    header nav.header-nav .view-btn { margin-left: 0; }
    /* One look for every page button; the active page is solid. Restart Server keeps its red (#btn-restart). */
    header nav.header-nav .view-btn { background: #0f3460; color: #a0c4ff; }
    header nav.header-nav .view-btn:hover { background: #1a4a80; }
    header nav.header-nav .view-btn.active { background: #5bd76a; color: #0d1117; }
    .more-wrap { position: relative; }
    .more-menu { display: none; position: absolute; right: 0; top: 100%; margin-top: 4px; z-index: 100;
                 background: #16213e; border: 1px solid #0f3460; border-radius: 4px; padding: 6px;
                 flex-direction: column; gap: 4px; min-width: 160px; box-shadow: 0 4px 12px rgba(0,0,0,.5); }
    .more-menu.open { display: flex; }
    .more-menu .view-btn { text-align: left; }
    .more-sep { border-top: 1px solid #0f3460; margin: 2px 0; }
    #eta-bar { font-size: 11px; display: none; }
    #eta-bar.show { display: block; }
    .view-btn { border: none; padding: 3px 9px; border-radius: 4px; cursor: pointer;
                font-family: monospace; font-size: 11px; margin-left: auto; }
    .sched-toggle-btn { border: none; padding: 3px 9px; border-radius: 4px; cursor: pointer;
                font-family: monospace; font-size: 11px; background: #0f3460; color: #a0c4ff; }
    .sched-toggle-btn.off { background: #2a2a2a; color: #666; }
    #btn-restart { background: #3a1a1a; color: #ff6b6b; margin-left: 0; }
    #btn-restart:hover { background: #ff6b6b; color: #0d1117; }

    /* Settings view */
    .settings-section { border: 1px solid #1e2a4a; border-radius: 6px; margin: 14px; padding: 10px 14px; }
    .settings-section h3 { margin: 0 0 8px; font-size: 13px; color: #a0c4ff; }
    .settings-section .settings-empty { color: #555; font-size: 11px; }
    .settings-row { display: flex; gap: 8px; align-items: center; margin-bottom: 6px; }

    /* Reorder view */
    .reorder-save { background:#0f3460; color:#a0c4ff; border:none; padding:5px 14px;
                    border-radius:4px; cursor:pointer; font-family:monospace; font-size:12px;
                    margin:10px 14px 6px; display:block; }
    .reorder-save:hover { background:#a0c4ff; color:#0d1117; }
    .drag-handle { cursor: grab; color: #555; padding: 0 6px; user-select: none; }
    tr.drag-over td { background: #1a3a5a !important; }

    /* TABLE */
    body { overflow: hidden; }
    .container { overflow-x: auto; overflow-y: auto; height: calc(100vh - var(--header-height, 0px)); }
    table { width: 100%; border-collapse: collapse; margin-bottom: 33vh; }
    th { background: #0f3460; color: #a0c4ff; padding: 5px 6px; text-align: center;
         font-size: 10px; white-space: nowrap; position: sticky; top: 0; z-index: 10; }
    td { padding: 4px 6px; border-bottom: 1px solid #1e2a4a; text-align: center; white-space: nowrap; }
    td.left { text-align: left; }
    tr:hover td { background: #222; }
    tr.unmatched td { color: #555; }
    tr.pending-cts td { color: #ffd700; }

    /* Pool highlights */
    tr.current-p1 td { background: #00c800 !important; color: #0d1117 !important; }
    tr.current-p2 td { background: #00b4ff !important; color: #0d1117 !important; }
    tr.heat-one td { background: #2b2b4d; color: #ffffff; }

    /* Session divider — sticks below the table header as its section scrolls by.
       Background/text match the column header (th) styling above. */
    tr.break-row td { background:#1c1c14; color:#b8b090; font-style:italic; text-align:center;
                      font-size:12px; padding:3px; }
    tr.break-row button { font-size:10px; padding:0 6px; margin-left:6px; background:#2a2a20;
                          color:#b8b090; border:1px solid #444; border-radius:3px; cursor:pointer; }
    tr.session-divider td { background: #0f3460; color: #a0c4ff; font-weight: bold;
        text-align: center; padding: 6px 10px; font-size: 14px;
        border-bottom: 1px solid #1e2a4a; white-space: nowrap;
        position: sticky; top: calc(var(--thead-height, 24px) - 1px); z-index: 9;
        /* Extend the background 1px upward to cover any sub-pixel rounding gap
           between this row's sticky offset and the thead's true rendered height. */
        box-shadow: 0 -1px 0 0 #0f3460; }
    .session-divider-inner { position: relative; }
    .session-eta { position: absolute; left: 0; top: 50%; transform: translateY(-50%);
        text-align: left; font-weight: normal; }

    /* Lane cells — !important so they win over row highlight backgrounds */
    .lane-active  { background: #1a4a1a !important; color: #1a4a1a !important; font-weight: bold; border-radius: 3px; }
    .lane-empty   { background: #4a1a1a !important; color: #ff6b6b !important; border-radius: 3px; }
    .lane-unknown { color: #333; }
    .lane-disagree { background: #b35a00 !important; color: #ffd8a8 !important; font-weight: bold; border-radius: 3px; }

    /* Gap flag */
    td.gap-flag { color: #ff4444 !important; font-weight: bold; }
    td.gap-flag::after { content: " ⚠"; font-size: 9px; }

    /* Re-swim history — superseded attempt(s) stacked above the current one */
    .prior-race-num { text-decoration: line-through; opacity: 0.5; font-size: 11px; }

    /* Dolphin match history — available on hover instead of stacked */
    .has-history { border-bottom: 1px dotted currentColor; cursor: help; }
    .dolphin-src { font-size: 9px; opacity: 0.6; letter-spacing: 0.5px; }
    .dolphin-src.d5 { color: #6bc5ff; opacity: 0.85; }

    /* Delta */
    .late   { color: #ff6b6b; font-weight: bold; }
    .early  { color: #6bff6b; }
    .ontime { color: #ffffff; }

    /* Badges */
    .badge { display:inline-block; padding:1px 4px; border-radius:3px; font-size:10px; }
    .badge-green  { background:#1a4a1a; color:#6bff6b; }
    .badge-round  { background:#23304f; color:#9fb4e0; margin-left:4px; font-size:9px; }
    .badge-yellow { background:#4a4a00; color:#ffd700; }
    .badge-gray   { background:#2a2a2a; color:#888; }

    /* History view */

    /* Trends view */
    .trends-table { border-collapse: collapse; }
    .trends-table th { background: #0f3460; color: #a0c4ff; padding: 5px 7px; text-align: center;
                       font-size: 10px; white-space: nowrap; position: sticky; top: 0; z-index: 10; }
    .trends-table td { padding: 4px 7px; border-bottom: 1px solid #1e2a4a; text-align: center;
                       font-size: 12px; white-space: nowrap; }
    .trends-table td.left { text-align: left; }
    .trends-table td.cell-agree { background: rgba(107,255,107,0.14); }
    .trends-table td.cell-disagree { background: rgba(255,107,107,0.18); }
    #harvested-table-wrap.hide-touchpad .col-touchpad,
    #harvested-table-wrap.hide-button_a .col-button_a,
    #harvested-table-wrap.hide-button_b .col-button_b,
    #harvested-table-wrap.hide-dolphin_a .col-dolphin_a,
    #harvested-table-wrap.hide-dolphin_b .col-dolphin_b,
    #harvested-table-wrap.hide-dolphin_c .col-dolphin_c { display: none; }
    .history-toolbar { padding: 8px 14px; display: flex; gap: 8px; align-items: center; flex-wrap: wrap; }
    .history-select { background: #0f3460; border: 1px solid #1e2a4a; color: #e0e0e0;
                      font-family: monospace; font-size: 12px; padding: 4px 8px;
                      border-radius: 4px; min-width: 220px; }
    .history-select:focus { outline: 1px solid #a0c4ff; }


    /* Modal */
    .modal-overlay { display:none; position:fixed; top:0; left:0; width:100%; height:100%;
                     background:rgba(0,0,0,0.75); z-index:200; align-items:center; justify-content:center; }
    .modal-overlay.show { display:flex; }
    .modal-box { background:#16213e; border:2px solid #e94560; border-radius:8px; padding:22px;
             max-width:460px; width:90%; }
    .modal-box h2 { color:#e94560; margin-bottom:10px; font-size:14px; }
    .modal-box p  { color:#a0c4ff; margin-bottom:5px; font-size:12px; }
    .meet-info { background:#0f3460; padding:9px; border-radius:4px; margin:10px 0;
                 font-size:12px; line-height:1.9; }
    .meet-info b { color:#a0c4ff; }
    .modal-btn { border:none; padding:7px 14px; border-radius:4px; cursor:pointer;
                 font-family:monospace; font-size:12px; font-weight:bold;
                 margin-top:10px; margin-right:6px; }
    .btn-scrub   { background:#e94560; color:white; }
    .modal-race-warning { display:none; background:#5a1a1a; border:1px solid #e94560; color:#ffd7d7;
                          padding:8px 10px; border-radius:4px; margin:10px 0; font-size:13px; }
    .modal-race-warning.show { display:block; }
    tr.new-row td { background:#2e4a1f !important; transition: background 1s; }
    .btn-keep    { background:#0f3460; color:#a0c4ff; }
    .btn-dismiss { background:#2a2a2a; color:#888; }
    .btn-add     { background:#1a3a1a; color:#6bff6b; }
    .flag-list { max-height:260px; overflow-y:auto; font-size:12px; margin:8px 0;
                 border:1px solid #444; border-radius:4px; padding:6px 8px; background:#1a1a1a; }
    .flag-list div { padding:2px 0; }
    .badge-flag { background:#7a4a00; color:#ffd27a; cursor:help; }

    /* Form inputs */
    .modal-form { display:grid; grid-template-columns:1fr 1fr; gap:7px; margin:12px 0; }
    .modal-form label { color:#a0c4ff; font-size:11px; }
    .modal-form input { background:#0f3460; border:1px solid #1e2a4a; border-radius:3px;
                        color:#e0e0e0; font-family:monospace; font-size:12px;
                        padding:4px 7px; width:100%; }
    .modal-form .full-width { grid-column: 1 / -1; }
    .modal-form input:focus { outline:1px solid #a0c4ff; }

    /* Checklist View */
    .checklist-table { border-collapse:collapse; width:100%; margin-bottom:20px; }
    .checklist-table th { background:#0f3460; color:#a0c4ff; padding:6px 10px;
                        text-align:left; font-size:10px; white-space:nowrap; }
    .checklist-table td { padding:7px 10px; border-bottom:1px solid #1e2a4a;
                        font-size:12px; vertical-align:middle; }
    .checklist-table tr:hover td { background:#222; }
    .checklist-item-manual { color:#888; font-size:9px; margin-left:6px; }
    .checklist-item-label { font-weight:bold; font-size:13px; }
    .checklist-item-note { color:#888; font-size:10px; margin-top:3px; font-weight:normal; }
    .checklist-item-note div { margin-top:2px; }
    .checklist-note-list { margin:2px 0 0 0; padding-left:16px; list-style:disc; }
    .checklist-status { display:flex; align-items:center; gap:6px; font-size:11px; }
    .cl-dot { display:inline-block; width:9px; height:9px; border-radius:50%; flex-shrink:0; margin-right:7px; }
    .cl-dot.ok      { background:#6bff6b; }
    .cl-dot.fail    { background:#ff6b6b; }
    .cl-dot.unknown { background:#444; }
    .checklist-detail-list { margin:0; padding-left:16px; list-style:disc; }
    .checklist-detail-sublist { margin:0; padding-left:18px; list-style:circle; color:#aaa; }
    .checklist-detail-list li.has-dot { list-style:none; }
    .checklist-notes { background:#16213e; border:1px solid #0f3460; border-radius:6px; padding:12px; max-width:640px; }
    .checklist-notes-title { font-size:13px; font-weight:bold; color:#6bffb0; margin-bottom:6px; }
    .checklist-note-input { width:100%; min-height:60px; background:#0f3460; border:1px solid #1e2a4a;
                        border-radius:3px; color:#e0e0e0; font-family:monospace; font-size:12px;
                        padding:7px; resize:vertical; }
    .checklist-note-input:focus { outline:1px solid #6bffb0; }
    .checklist-notes-list { margin-top:12px; display:flex; flex-direction:column; gap:6px; }
    .checklist-note-row { background:#0f3460; border-radius:4px; padding:6px 9px; font-size:12px;
                        display:flex; justify-content:space-between; gap:10px; align-items:flex-start; }
    .checklist-note-text { white-space:pre-wrap; word-break:break-word; }
    .checklist-note-meta { color:#555; font-size:10px; white-space:nowrap; display:flex; align-items:center; gap:8px; }
    .checklist-note-del { background:none; border:none; color:#ff6b6b; cursor:pointer; font-size:13px; padding:0; }
    .checklist-note-del:hover { color:#ff9b9b; }

    /* Peripherals View (OBS + Dolphin5) */
    #peripherals-view { padding:14px; display:flex; flex-direction:column; gap:12px; }
    .peripherals-group-title { font-size:13px; font-weight:bold; color:#fff; letter-spacing:1px; text-transform:uppercase;
                                margin:6px 0 -4px; }
    .obs-panels { display:flex; gap:12px; flex-wrap:wrap; }
    .obs-panel { background:#16213e; border:1px solid #0f3460; border-radius:6px; padding:12px; min-width:300px; flex:1; }
    .obs-panel-title { font-size:13px; font-weight:bold; color:#c0a0ff; margin-bottom:10px; }
    .obs-section { background:#16213e; border:1px solid #0f3460; border-radius:6px; padding:12px; }
    .obs-section-title { font-size:10px; color:#888; letter-spacing:1px; margin-bottom:9px; }
    .ann-help { font-size:11px; color:#888; margin:-2px 0 8px; max-width:340px; line-height:1.35; }
    .obs-row { display:flex; gap:8px; align-items:center; flex-wrap:wrap; margin-bottom:7px; }
    .obs-row:last-child { margin-bottom:0; }
    .obs-row label { color:#a0c4ff; font-size:11px; white-space:nowrap; min-width:60px; }
    .obs-input { background:#0f3460; border:1px solid #1e2a4a; border-radius:3px;
                 color:#e0e0e0; font-family:monospace; font-size:12px; padding:4px 7px; }
    .obs-input:focus { outline:1px solid #c0a0ff; }
    .obs-input-wide { width:280px; }
    .obs-input-mid  { width:160px; }
    .obs-input-sm   { width:110px; }
    .obs-btn { border:none; padding:4px 11px; border-radius:4px; cursor:pointer;
               font-family:monospace; font-size:11px; background:#0f3460; color:#a0c4ff; }
    .obs-btn:hover { background:#a0c4ff; color:#0d1117; }
    .obs-btn-start { background:#1a4a1a; color:#6bff6b; font-size:12px; padding:6px 16px; }
    .obs-btn-start:hover { background:#6bff6b; color:#0d1117; }
    .obs-btn-danger { background:#3a1a1a; color:#ff6b6b; }
    .obs-btn-danger:hover { background:#ff6b6b; color:#0d1117; }
    .obs-status-row { display:flex; gap:16px; margin-top:9px; font-size:11px; }
    .obs-indicator { display:flex; align-items:center; gap:5px; }
    .obs-dot { width:9px; height:9px; border-radius:50%; display:inline-block; flex-shrink:0; }
    .obs-dot.ok   { background:#6bff6b; }
    .obs-dot.warn { background:#ffd700; }
    .obs-dot.off  { background:#444; }
    .obs-dot.live { background:#e94560; }
    .obs-msg { font-size:11px; min-height:15px; margin-top:6px; }

    /* Dolphin5 panels -- reuse .obs-* structural classes above */
    .dolphin5-last-msg { font-family:monospace; font-size:11px; color:#a0c4ff;
                          background:#0f3460; border-radius:3px; padding:5px 8px;
                          margin-top:6px; word-break:break-all; }
  </style>
</head>
<body>

<!-- Import Modal -->
<div id="modal-overlay" class="modal-overlay">
  <div class="modal-box">
    <h2>&#x1F4CB; New Schedule Detected</h2>
    <p>A Meet Manager schedule CSV has been dropped into the schedule folder.</p>
    <div class="meet-info">
      <div><b>Meet:</b> <span id="modal-meet-name">&#8212;</span></div>
      <div><b>Date:</b> <span id="modal-meet-date">&#8212;</span></div>
      <div><b>File:</b> <span id="modal-filename">&#8212;</span></div>
      <div><b>File age:</b> <span id="modal-file-age">&#8212;</span></div>
    </div>
    <div id="modal-race-warning" class="modal-race-warning"></div>
    <p>How would you like to proceed?</p>
    <button class="modal-btn btn-add"     onclick="approveSchedule('update')" title="Merge into the current meet: refresh times, add new heats. Keeps races, overrides and hidden heats.">Update</button>
    <button class="modal-btn btn-scrub"   onclick="approveSchedule('new')" title="Erase the current meet (races and schedule) and start this one fresh.">New meet</button>
    <button class="modal-btn btn-dismiss" onclick="dismissSchedule()">Dismiss</button>
  </div>
</div>

<!-- Import Flags Modal (Meet Program import vs Session Report) -->
<div id="import-flags-overlay" class="modal-overlay">
  <div class="modal-box">
    <h2>&#x26A0; Meet Program vs Session Report</h2>
    <p id="import-flags-summary"></p>
    <div id="import-flags-list"></div>
    <button class="modal-btn btn-dismiss" onclick="document.getElementById('import-flags-overlay').classList.remove('show')">OK</button>
  </div>
</div>

<!-- Session Report Notice Modal -->
<div id="session-report-overlay" class="modal-overlay">
  <div class="modal-box">
    <h2 id="sr-title">&#x1F4CA; Session Report Ingested</h2>
    <p id="sr-summary"></p>
    <div id="sr-flags"></div>
    <div class="meet-info">
      <div><b>Meet:</b> <span id="sr-meet-name">&#8212;</span></div>
      <div><b>File:</b> <span id="sr-filename">&#8212;</span></div>
      <div><b>File age:</b> <span id="sr-file-age">&#8212;</span></div>
    </div>
    <button class="modal-btn btn-dismiss" onclick="dismissSessionReportNotice()">OK</button>
  </div>
</div>

<!-- Add Heat Modal -->
<div id="add-heat-overlay" class="modal-overlay">
  <div class="modal-box">
    <h2>+ Add Schedule Entry</h2>
    <div class="modal-form">
      <div>
        <label>Event #</label>
        <input id="ah-event" type="text" placeholder="e.g. 22">
      </div>
      <div>
        <label>Heat #</label>
        <input id="ah-heat" type="text" placeholder="e.g. 3">
      </div>
      <div class="full-width">
        <label>Event Name</label>
        <input id="ah-name" type="text" placeholder="e.g. Men 200 Butterfly">
      </div>
      <div>
        <label>Projected Start (HH:MM)</label>
        <input id="ah-start" type="text" placeholder="e.g. 09:30">
      </div>
      <div>
        <label>Session</label>
        <input id="ah-session" type="text" placeholder="1" value="1">
      </div>
    </div>
    <div id="ah-error" style="color:#ff6b6b;font-size:11px;min-height:16px;"></div>
    <button class="modal-btn btn-add"     onclick="submitAddHeat()">Add Entry</button>
    <button class="modal-btn btn-dismiss" onclick="closeAddHeat()">Cancel</button>
  </div>
</div>

<!-- Break Modal (add / edit) -->
<div id="break-overlay" class="modal-overlay">
  <div class="modal-box">
    <h2 id="br-title">+ Add Break</h2>
    <div class="modal-form">
      <div>
        <label>After Event #</label>
        <input id="br-event" type="text" placeholder="e.g. 8">
      </div>
      <div>
        <label>Minutes</label>
        <input id="br-minutes" type="text" placeholder="e.g. 10">
      </div>
      <div class="full-width">
        <label>Label (optional)</label>
        <input id="br-label" type="text" placeholder="e.g. Diving">
      </div>
    </div>
    <div style="font-size:11px;color:#888;margin:4px 0;">Display only &mdash; heat times don't move. To shift times, add the break in Meet Manager and re-export.</div>
    <div id="br-error" style="color:#ff6b6b;font-size:11px;min-height:16px;"></div>
    <button class="modal-btn btn-add"     onclick="submitBreak()">Save</button>
    <button class="modal-btn btn-dismiss" onclick="closeBreak()">Cancel</button>
  </div>
</div>

<!-- Sticky top: header + ETA bar + nav -->
<div id="sticky-top">
  <div id="pool-mismatch-banner"></div>
  <div id="announcer-banner"></div>
  <header>
    <div class="title-block">
      <h1>CTS TRACKER</h1>
      <span class="meet-name" id="meet-name">Loading...</span>
      <!-- End of TODAY's sessions (step 6, 2026-12-19): grey label, white time, colored delta. -->
      <div id="eta-bar"></div>
    </div>
    <!-- Pool 1/2 Last/Current/Next boxes hidden 2026-12-13 (unused; current/next are
         highlighted in the table). Still filled in by loadDashboard -- remove the
         style below to bring them back. -->
    <div class="status-bar" style="display:none">
      <div class="pool-block p1" id="block-p1">
        <div class="pool-label">POOL 1</div>
        <div class="pool-row">Last: <span id="p1-last">&#8212;</span></div>
        <div class="pool-row">Current: <span id="p1-current">&#8212;</span></div>
        <div class="pool-row">Next: <span id="p1-next">&#8212;</span></div>
      </div>
      <div class="pool-block p2" id="block-p2">
        <div class="pool-label">POOL 2</div>
        <div class="pool-row">Last: <span id="p2-last">&#8212;</span></div>
        <div class="pool-row">Current: <span id="p2-current">&#8212;</span></div>
        <div class="pool-row">Next: <span id="p2-next">&#8212;</span></div>
      </div>
    </div>
    <nav class="header-nav">
      <button class="view-btn" id="btn-schedule" onclick="setView('schedule')">Schedule</button>
      <button class="view-btn" id="btn-checklist" onclick="setView('checklist')">Checklist</button>
      <button class="view-btn" id="btn-peripherals" onclick="setView('peripherals')">Peripherals</button>
      <button class="view-btn" id="btn-settings" onclick="setView('settings')">Settings</button>
      <div class="more-wrap">
        <button class="view-btn" id="btn-more" onclick="toggleMoreMenu(event)">More &#9662;</button>
        <div class="more-menu" id="more-menu">
          <button class="view-btn" id="btn-log"      onclick="setView('log')">Full Log</button>
          <button class="view-btn" id="btn-harvested" onclick="setView('harvested')">Harvested Times</button>
          <button class="view-btn" id="btn-history"  onclick="setView('history')">History</button>
          <button class="view-btn" id="btn-logs"     onclick="setView('logs')">Logs</button>
          <button class="view-btn" id="btn-reorder"  onclick="setView('reorder')">Reorder</button>
          <button class="view-btn" id="btn-trends"   onclick="setView('trends')">Trends</button>
        </div>
      </div>
      <button class="view-btn" id="btn-restart" onclick="restartServer()">Restart Server</button>
    </nav>
  </header>
</div>

<!-- Schedule View -->
<div class="container" id="schedule-view">
  <table>
    <thead id="schedule-thead">
      <tr>
        <th>Event</th>
        <th>Heat</th>
        <th>Projected</th>
        <th>Late(+)<br>Early(-)</th>
        <th>1</th><th>2</th><th>3</th><th>4</th>
        <th>5</th><th>6</th><th>7</th><th>8</th>
        <th>CTS #</th>
        <th>Dolphin #</th>
        <th>Actual Start</th>
        <th>Finish</th>
      </tr>
    </thead>
    <tbody id="race-table"></tbody>
  </table>
</div>

<!-- Reorder View -->
<div class="container" id="reorder-view" style="display:none">
  <div style="padding:8px 14px 4px; display:flex; gap:8px;">
    <button class="reorder-save" style="margin:0;" onclick="sortByEventHeat()">&#8597; Sort by Event &rarr; Heat</button>
    <button class="reorder-save" style="margin:0;background:#1a3a1a;color:#6bff6b;" onclick="openAddHeat()">+ Add Heat</button>
    <button class="reorder-save" style="margin:0;background:#2a2a1a;color:#e0d080;" onclick="openBreak()">+ Break</button>
    <span style="font-size:11px;color:#888;align-self:center;">Hide drops a heat from the dashboard, next heat, Companion and announcer &mdash; nothing is deleted.</span>
  </div>
  <div id="breaks-list" style="padding:4px 14px 8px;font-size:12px;"></div>
  <table>
    <thead>
      <tr>
        <th style="width:36px"></th>
        <th class="left">Event</th>
        <th>Heat</th>
        <th class="left">Event Name</th>
        <th>Projected</th>
        <th>CTS #</th>
        <th style="width:70px"></th>
      </tr>
    </thead>
    <tbody id="reorder-table"></tbody>
  </table>
</div>

<!-- History View -->
<div class="container" id="history-view" style="display:none">
  <div class="history-toolbar">
    <select id="history-snapshot-select" class="history-select" style="min-width:380px"
            onchange="onSnapshotChange(this.value)">
      <option value="">-- Select a snapshot --</option>
    </select>
    <button class="reorder-save" style="margin:0;" id="btn-export-csv"
            onclick="exportHistoryCSV()" disabled>Export CSV</button>
    <button class="reorder-save" style="margin:0;" id="btn-history-sort"
            onclick="toggleHistorySort()">Sort: Schedule</button>
    <span id="history-meet-info" style="color:#888;font-size:11px;"></span>
  </div>
  <table>
    <thead>
      <tr>
        <th>Event</th>
        <th>Heat</th>
        <th>Projected</th>
        <th>Late(+)<br>Early(-)</th>
        <th>1</th><th>2</th><th>3</th><th>4</th>
        <th>5</th><th>6</th><th>7</th><th>8</th>
        <th>CTS #</th>
        <th>Dolphin #</th>
        <th>Dolphin<br>Dataset</th>
        <th>Actual Start</th>
        <th>Finish</th>
      </tr>
    </thead>
    <tbody id="history-table"></tbody>
  </table>
</div>

<!-- Trends View -->
<div id="trends-view" style="display:none;flex-direction:column;height:calc(100vh - var(--header-height, 0px));overflow:hidden;">
  <div style="flex-shrink:0;padding:8px 14px;display:flex;gap:16px;align-items:center;border-bottom:1px solid #1e2a4a;flex-wrap:wrap;background:#1a1a2e;">
    <span style="font-size:10px;color:#888;letter-spacing:1px;">LEGEND</span>
    <span style="font-size:11px;display:flex;align-items:center;gap:5px;">
      <span style="display:inline-block;width:11px;height:11px;border-radius:2px;background:#44bb44;"></span> Recorded
    </span>
    <span style="font-size:11px;display:flex;align-items:center;gap:5px;">
      <span style="display:inline-block;width:11px;height:11px;border-radius:2px;background:#ff4444;"></span> Missed
    </span>
    <span style="font-size:11px;display:flex;align-items:center;gap:5px;">
      <span style="display:inline-block;width:11px;height:11px;border-radius:2px;background:#2a2a2a;"></span> Lane not active
    </span>
  </div>
  <div style="flex:1;overflow:auto;">
  <table class="trends-table" style="width:100%">
    <thead>
      <tr>
        <th>Event</th>
        <th>Heat</th>
        <th>Touchpad<br><span style="font-size:9px;color:#888">lanes 1&ndash;8</span></th>
        <th>Button 1<br><span style="font-size:9px;color:#888">lanes 1&ndash;8</span></th>
        <th>Button 2<br><span style="font-size:9px;color:#888">lanes 1&ndash;8</span></th>
        <th>Watch A<br><span style="font-size:9px;color:#888">lanes 1&ndash;8</span></th>
        <th>Watch B<br><span style="font-size:9px;color:#888">lanes 1&ndash;8</span></th>
      </tr>
    </thead>
    <tbody id="trends-table"></tbody>
  </table>
  </div>
</div>

<!-- Harvested Times View -->
<div id="harvested-view" style="display:none;flex-direction:column;height:calc(100vh - var(--header-height, 0px));overflow:hidden;">
  <div style="flex-shrink:0;padding:8px 14px;font-size:11px;color:#888;border-bottom:1px solid #1e2a4a;background:#1a1a2e;">
    Every raw time recorded per lane (touchpad, backup buttons, Dolphin backup watches), the average of whatever's
    available, and each source's deviation from that average. Not an official time &mdash; adjudication rules
    aren't defined yet, this is just a confidence signal alongside the recorder's own judgment.
  </div>
  <div id="harvested-col-toggles" style="flex-shrink:0;padding:6px 14px;display:flex;gap:14px;flex-wrap:wrap;
       align-items:center;border-bottom:1px solid #1e2a4a;background:#141428;font-size:11px;"></div>
  <div style="flex:1;overflow:auto;">
  <table class="trends-table" id="harvested-table-wrap" style="width:100%">
    <thead>
      <tr>
        <th>Event</th>
        <th>Heat</th>
        <th>Lane</th>
        <th>Official</th>
        <th>Confidence</th>
        <th class="col-touchpad">Touchpad</th>
        <th class="col-button_a">Button A</th>
        <th class="col-button_b">Button B</th>
        <th class="col-dolphin_a">Dolphin A</th>
        <th class="col-dolphin_b">Dolphin B</th>
        <th class="col-dolphin_c">Dolphin C</th>
        <th>Avg</th>
        <th>Max &Delta;</th>
      </tr>
    </thead>
    <tbody id="harvested-table"></tbody>
  </table>
  </div>
</div>

<!-- Checklist View -->
<div class="container" id="checklist-view" style="display:none">
  <div style="padding:14px;">
    <div id="checklist-no-meet" style="color:#555;font-size:12px;display:none;margin-bottom:10px;">
      No active meet — auto-checks that depend on meet state will show as unknown, and checkbox state won't be saved.
    </div>
    <table class="checklist-table">
      <thead>
        <tr>
          <th style="width:36px"></th>
          <th class="left">Item</th>
          <th>Status</th>
        </tr>
      </thead>
      <tbody id="checklist-table"></tbody>
    </table>

    <div class="checklist-notes">
      <div class="checklist-notes-title">Notes</div>
      <div style="color:#555;font-size:11px;margin-bottom:8px;">
        Jot anything to revisit after the meet — new steps to add, connections that acted up, etc.
        Entries are timestamped and persist across restarts and new meet uploads.
      </div>
      <textarea id="checklist-note-input" class="checklist-note-input"
                placeholder="Type a note and click Add..."></textarea>
      <button class="reorder-save" style="margin-top:6px;" onclick="addChecklistNote()">Add Note</button>
      <div id="checklist-notes-list" class="checklist-notes-list"></div>
    </div>
  </div>
</div>

<!-- Settings View -->
<div class="container" id="settings-view" style="display:none">
  <div class="settings-section">
    <h3>Schedule</h3>
    <div class="settings-row">
      <button class="sched-toggle-btn" id="btn-toggle-session" onclick="toggleSessionGrouping()">Session Grouping: ON</button>
      <button class="sched-toggle-btn" id="btn-toggle-sort" onclick="toggleSortMode()">Sort: Session Report</button>
      <button class="sched-toggle-btn" id="btn-toggle-time-source" onclick="toggleTimeSource()">Projected Time: Meet Program</button>
      <button class="sched-toggle-btn" id="btn-toggle-follow" onclick="toggleFollowPool()">Auto-Scroll: Off</button>
    </div>
  </div>
  <div class="settings-section">
    <h3>Full Log</h3>
    <div class="settings-empty">Nothing here yet.</div>
  </div>
  <div class="settings-section">
    <h3>Reorder</h3>
    <div class="settings-empty">Nothing here yet.</div>
  </div>
  <div class="settings-section">
    <h3>History</h3>
    <div class="settings-empty">Nothing here yet.</div>
  </div>
  <div class="settings-section">
    <h3>Trends</h3>
    <div class="settings-empty">Nothing here yet.</div>
  </div>
  <div class="settings-section">
    <h3>Peripherals</h3>
    <div class="settings-empty">Nothing here yet.</div>
  </div>
  <div class="settings-section">
    <h3>About</h3>
    <span class="version-tag" id="version-tag"></span>
  </div>
</div>

<!-- Peripherals View (OBS + Companion + Dolphin5 + PA announcer) -->
<div class="container" id="peripherals-view" style="display:none">
  <div class="peripherals-group-title">OBS</div>
  <div class="obs-panels">

    <!-- OBS 1 panel -->
    <div class="obs-panel">
      <div class="obs-panel-title">OBS 1 &nbsp;<span style="color:#555;font-size:10px;font-weight:normal">port 4455</span></div>

      <!-- Connection -->
      <div class="obs-section-title" style="margin-top:4px;">CONNECTION</div>
      <div class="obs-row">
        <label>Host</label>
        <input id="obs1-host" class="obs-input obs-input-mid" type="text" value="172.16.0.119" placeholder="172.16.0.119">
        <label>Password</label>
        <input id="obs1-pass" class="obs-input obs-input-sm" type="password" placeholder="optional">
        <button class="obs-btn" onclick="obsSaveConfig(1)">Save</button>
      </div>
      <div class="obs-status-row">
        <div class="obs-indicator"><span class="obs-dot off" id="obs1-conn-dot"></span><span id="obs1-conn-label" style="color:#888">--</span></div>
        <div class="obs-indicator"><span class="obs-dot off" id="obs1-stream-dot"></span><span id="obs1-stream-label" style="color:#888">--</span></div>
      </div>

      <!-- Stream settings -->
      <div class="obs-section-title" style="margin-top:12px;">STREAM SETTINGS</div>
      <div class="obs-row">
        <label>RTMP URL</label>
        <input id="obs1-url" class="obs-input obs-input-wide" type="text" placeholder="rtmp://live.example.com/live">
      </div>
      <div class="obs-row">
        <label>Stream Key</label>
        <input id="obs1-key" class="obs-input obs-input-wide" type="password" placeholder="stream key">
        <button class="obs-btn" onclick="obsApplySettings(1)">Apply</button>
      </div>
      <div class="obs-msg" id="obs1-settings-msg"></div>

      <!-- Schedule / start -->
      <div class="obs-section-title" style="margin-top:12px;">STREAM START</div>
      <div class="obs-row">
        <label>Event time</label>
        <input id="obs1-sched-time" class="obs-input" type="text" placeholder="HH:MM (24hr)">
        <label style="margin-left:4px;">Start</label>
        <input id="obs1-offset" class="obs-input" type="number" value="10" min="0" max="120" style="width:52px;text-align:center;">
        <label>min early</label>
        <button class="obs-btn" onclick="obsSetSchedule(1)">Set</button>
        <button class="obs-btn obs-btn-danger" id="obs1-cancel-btn" onclick="obsCancelSchedule(1)" style="display:none">Cancel</button>
      </div>
      <div style="font-size:11px;color:#ffd700;min-height:15px;margin:3px 0;" id="obs1-sched-label"></div>
      <div class="obs-row">
        <button class="obs-btn obs-btn-start" onclick="obsStartNow(1)">&#9654; Start Now</button>
      </div>
      <div class="obs-msg" id="obs1-start-msg"></div>
    </div>

    <!-- OBS 2 panel -->
    <div class="obs-panel">
      <div class="obs-panel-title">OBS 2 &nbsp;<span style="color:#555;font-size:10px;font-weight:normal">port 4456</span></div>

      <!-- Connection -->
      <div class="obs-section-title" style="margin-top:4px;">CONNECTION</div>
      <div class="obs-row">
        <label>Host</label>
        <input id="obs2-host" class="obs-input obs-input-mid" type="text" value="172.16.0.119" placeholder="172.16.0.119">
        <label>Password</label>
        <input id="obs2-pass" class="obs-input obs-input-sm" type="password" placeholder="optional">
        <button class="obs-btn" onclick="obsSaveConfig(2)">Save</button>
      </div>
      <div class="obs-status-row">
        <div class="obs-indicator"><span class="obs-dot off" id="obs2-conn-dot"></span><span id="obs2-conn-label" style="color:#888">--</span></div>
        <div class="obs-indicator"><span class="obs-dot off" id="obs2-stream-dot"></span><span id="obs2-stream-label" style="color:#888">--</span></div>
      </div>

      <!-- Stream settings -->
      <div class="obs-section-title" style="margin-top:12px;">STREAM SETTINGS</div>
      <div class="obs-row">
        <label>RTMP URL</label>
        <input id="obs2-url" class="obs-input obs-input-wide" type="text" placeholder="rtmp://live.example.com/live">
      </div>
      <div class="obs-row">
        <label>Stream Key</label>
        <input id="obs2-key" class="obs-input obs-input-wide" type="password" placeholder="stream key">
        <button class="obs-btn" onclick="obsApplySettings(2)">Apply</button>
      </div>
      <div class="obs-msg" id="obs2-settings-msg"></div>

      <!-- Schedule / start -->
      <div class="obs-section-title" style="margin-top:12px;">STREAM START</div>
      <div class="obs-row">
        <label>Event time</label>
        <input id="obs2-sched-time" class="obs-input" type="text" placeholder="HH:MM (24hr)">
        <label style="margin-left:4px;">Start</label>
        <input id="obs2-offset" class="obs-input" type="number" value="10" min="0" max="120" style="width:52px;text-align:center;">
        <label>min early</label>
        <button class="obs-btn" onclick="obsSetSchedule(2)">Set</button>
        <button class="obs-btn obs-btn-danger" id="obs2-cancel-btn" onclick="obsCancelSchedule(2)" style="display:none">Cancel</button>
      </div>
      <div style="font-size:11px;color:#ffd700;min-height:15px;margin:3px 0;" id="obs2-sched-label"></div>
      <div class="obs-row">
        <button class="obs-btn obs-btn-start" onclick="obsStartNow(2)">&#9654; Start Now</button>
      </div>
      <div class="obs-msg" id="obs2-start-msg"></div>
    </div>

  </div>

  <div class="peripherals-group-title">POOL SWAP</div>
  <div style="font-size:11px;color:#888;max-width:700px;">
    Swap both moves Pool 1 and Pool 2 for Companion (the GEN7 PCs) and Dolphin5 together, e.g. between
    prelims and finals. Swap only one to fix a mismatch (red banner on the dashboard).
  </div>
  <div class="obs-row">
    <button class="obs-btn" onclick="poolSwapBoth()">&#8644; Swap both</button>
    <button class="obs-btn" onclick="poolSwap('companion')">&#8644; Swap Companion</button>
    <button class="obs-btn" onclick="poolSwap('dolphin5')">&#8644; Swap Dolphin5</button>
  </div>

  <div class="peripherals-group-title">BITFOCUS COMPANION</div>
  <div style="font-size:11px;color:#888;max-width:700px;">
    Requests are matched to a Companion by the IP they come from. The streaming PC's Companion
    is fixed in config.py; set each pool's here when it moves to another computer.
  </div>
  <div class="obs-panels">
    <div class="obs-panel">
      <div class="obs-panel-title">Companion &mdash; Pool 1</div>
      <div class="obs-row">
        <label>Host</label>
        <input id="companion-1-host" class="obs-input obs-input-mid" type="text" placeholder="e.g. 172.16.0.x">
        <label>Port</label>
        <input id="companion-1-port" class="obs-input obs-input-sm" type="number" placeholder="8000">
        <button class="obs-btn" onclick="companionSaveConfig(1)">Save</button>
      </div>
      <div class="obs-status-row"><div class="obs-indicator"><span class="obs-dot off" id="companion-pool1-dot"></span><span id="companion-pool1-label" style="color:#888">--</span></div></div>
      <div class="obs-row"><label>Last heard</label><span id="companion-pool1-heard" style="font-size:12px;color:#e0e0e0;">&#8212;</span></div>
    </div>
    <div class="obs-panel">
      <div class="obs-panel-title">Companion &mdash; Pool 2</div>
      <div class="obs-row">
        <label>Host</label>
        <input id="companion-2-host" class="obs-input obs-input-mid" type="text" placeholder="e.g. 172.16.0.x">
        <label>Port</label>
        <input id="companion-2-port" class="obs-input obs-input-sm" type="number" placeholder="8000">
        <button class="obs-btn" onclick="companionSaveConfig(2)">Save</button>
      </div>
      <div class="obs-status-row"><div class="obs-indicator"><span class="obs-dot off" id="companion-pool2-dot"></span><span id="companion-pool2-label" style="color:#888">--</span></div></div>
      <div class="obs-row"><label>Last heard</label><span id="companion-pool2-heard" style="font-size:12px;color:#e0e0e0;">&#8212;</span></div>
    </div>
    <div class="obs-panel">
      <div class="obs-panel-title">Companion &mdash; Streaming</div>
      <div class="obs-row"><label>Host</label><span id="companion-streaming-addr" style="font-size:12px;color:#e0e0e0;">&#8212;</span></div>
      <div class="obs-status-row"><div class="obs-indicator"><span class="obs-dot off" id="companion-streaming-dot"></span><span id="companion-streaming-label" style="color:#888">--</span></div></div>
      <div class="obs-row"><label>Last heard</label><span id="companion-streaming-heard" style="font-size:12px;color:#e0e0e0;">&#8212;</span></div>
    </div>
  </div>
  <div id="companion-unassigned" style="font-size:11px;color:#ffb74d;max-width:700px;"></div>

  <div class="peripherals-group-title">DOLPHIN5</div>
  <div class="obs-row">
    <label>TCP Control</label>
    <button class="obs-btn" id="dolphin5-toggle" onclick="dolphin5Toggle()">--</button>
    <span id="dolphin5-running-label" style="font-size:11px;color:#888;margin-left:8px;"></span>
  </div>
  <div style="font-size:11px;color:#888;max-width:700px;">
    Sends <code>setEventAndHeat</code> to each pool's Dolphin5 unit to follow GEN7's real progress.
    Off drops both connections and sends nothing. Starts ON at every server restart
    (<code>DOLPHIN5_TCP_ENABLED</code> in config.py).
  </div>

  <div style="font-size:11px;color:#888;max-width:700px;margin-top:12px;">
    AHK MM import: what each pool's Dolphin5 AHK does in Meet Manager each heat. No MM: no keys, no window switching,
    no hotkeys &mdash; only closes the Dolphin5 reset dialog (use while MM closes/restarts).
    + CTS: F3 (CTS times) before the Dolphin import. + Adjudicate: also Ctrl+K, Enter.
    The server knows which pool is asking by matching the PC's IP to that pool's Dolphin5 host below;
    a PC that matches neither (host blank or wrong), or can't reach the server, gets No MM. Each pool keeps its mode across server restarts
    (a pool never set starts at <code>AHK_IMPORT_MODE</code> in config.py). Older AHK copies treat No MM and Adjudicate as Dolphin only.
  </div>
  <div class="obs-panels" style="margin-bottom:12px;">
    <div class="obs-panel">
      <div class="obs-panel-title">AHK MM import &mdash; Pool 1</div>
      <div class="obs-section-title" style="margin-top:4px;">MODE</div>
      <div class="obs-row">
        <button class="obs-btn ahk-mode-btn" data-pool="1" data-mode="none" onclick="ahkSetMode(1,'none')">No MM</button>
        <button class="obs-btn ahk-mode-btn" data-pool="1" data-mode="dolphin" onclick="ahkSetMode(1,'dolphin')">Dolphin only</button>
        <button class="obs-btn ahk-mode-btn" data-pool="1" data-mode="both" onclick="ahkSetMode(1,'both')">+ CTS</button>
        <button class="obs-btn ahk-mode-btn" data-pool="1" data-mode="adjudicate" onclick="ahkSetMode(1,'adjudicate')">+ CTS + Adjudicate</button>
      </div>
      <div class="obs-status-row"><div class="obs-indicator"><span class="obs-dot off" id="ahk-cts-dot-1"></span><span id="ahk-cts-label-1" style="color:#888">--</span></div></div>
      <div class="obs-row"><label>Last AHK check</label><span id="ahk-poll-1" style="font-size:12px;color:#e0e0e0;">&#8212;</span></div>
    </div>
    <div class="obs-panel">
      <div class="obs-panel-title">AHK MM import &mdash; Pool 2</div>
      <div class="obs-section-title" style="margin-top:4px;">MODE</div>
      <div class="obs-row">
        <button class="obs-btn ahk-mode-btn" data-pool="2" data-mode="none" onclick="ahkSetMode(2,'none')">No MM</button>
        <button class="obs-btn ahk-mode-btn" data-pool="2" data-mode="dolphin" onclick="ahkSetMode(2,'dolphin')">Dolphin only</button>
        <button class="obs-btn ahk-mode-btn" data-pool="2" data-mode="both" onclick="ahkSetMode(2,'both')">+ CTS</button>
        <button class="obs-btn ahk-mode-btn" data-pool="2" data-mode="adjudicate" onclick="ahkSetMode(2,'adjudicate')">+ CTS + Adjudicate</button>
      </div>
      <div class="obs-status-row"><div class="obs-indicator"><span class="obs-dot off" id="ahk-cts-dot-2"></span><span id="ahk-cts-label-2" style="color:#888">--</span></div></div>
      <div class="obs-row"><label>Last AHK check</label><span id="ahk-poll-2" style="font-size:12px;color:#e0e0e0;">&#8212;</span></div>
    </div>
  </div>
  <div id="ahk-poll-unmatched" style="font-size:11px;color:#ffb74d;max-width:700px;margin-bottom:12px;"></div>

  <div class="obs-panels">

      <!-- Pool 1 panel -->
      <div class="obs-panel">
        <div class="obs-panel-title">Dolphin5 &mdash; Pool 1</div>

        <div class="obs-section-title" style="margin-top:4px;">CONNECTION</div>
        <div class="obs-row">
          <label>Host</label>
          <input id="dolphin5-1-host" class="obs-input obs-input-mid" type="text" placeholder="e.g. 172.16.0.84">
          <label>Port</label>
          <input id="dolphin5-1-port" class="obs-input obs-input-sm" type="number" placeholder="13382">
          <button class="obs-btn" onclick="dolphin5SaveConfig(1)">Save</button>
        </div>
        <div class="obs-status-row">
          <div class="obs-indicator"><span class="obs-dot off" id="dolphin5-1-conn-dot"></span><span id="dolphin5-1-conn-label" style="color:#888">--</span></div>
        </div>

        <div class="obs-section-title" style="margin-top:12px;">CHASE STATUS</div>
        <div class="obs-row"><label>Last sent</label><span id="dolphin5-1-sent" style="font-size:12px;color:#e0e0e0;">&#8212;</span></div>
        <div class="obs-row"><label>Last seen</label><span id="dolphin5-1-seen" style="font-size:12px;color:#e0e0e0;">&#8212;</span></div>
        <div class="obs-section-title" style="margin-top:12px;">LAST TCP RESPONSE</div>
        <div class="dolphin5-last-msg" id="dolphin5-1-last-msg">&#8212;</div>
        <div style="font-size:10px;color:#555;margin-top:3px;" id="dolphin5-1-last-msg-age"></div>

        <div class="obs-section-title" style="margin-top:12px;">EVENT LIST</div>
        <div class="obs-row">
          <button class="obs-btn" onclick="dolphin5LoadEvents(1)">Load Events 1-200 + 999</button>
          <button class="obs-btn" onclick="dolphin5LoadProgram(1)">Load from Meet Program</button>
          <span id="dolphin5-1-load-label" style="font-size:11px;color:#888;margin-left:8px;">Not race-safe &mdash; confirm before sending</span>
        </div>
      </div>

      <!-- Pool 2 panel -->
      <div class="obs-panel">
        <div class="obs-panel-title">Dolphin5 &mdash; Pool 2</div>

        <div class="obs-section-title" style="margin-top:4px;">CONNECTION</div>
        <div class="obs-row">
          <label>Host</label>
          <input id="dolphin5-2-host" class="obs-input obs-input-mid" type="text" placeholder="no default -- varies by meet">
          <label>Port</label>
          <input id="dolphin5-2-port" class="obs-input obs-input-sm" type="number" placeholder="13382">
          <button class="obs-btn" onclick="dolphin5SaveConfig(2)">Save</button>
        </div>
        <div class="obs-status-row">
          <div class="obs-indicator"><span class="obs-dot off" id="dolphin5-2-conn-dot"></span><span id="dolphin5-2-conn-label" style="color:#888">--</span></div>
        </div>

        <div class="obs-section-title" style="margin-top:12px;">CHASE STATUS</div>
        <div class="obs-row"><label>Last sent</label><span id="dolphin5-2-sent" style="font-size:12px;color:#e0e0e0;">&#8212;</span></div>
        <div class="obs-row"><label>Last seen</label><span id="dolphin5-2-seen" style="font-size:12px;color:#e0e0e0;">&#8212;</span></div>
        <div class="obs-section-title" style="margin-top:12px;">LAST TCP RESPONSE</div>
        <div class="dolphin5-last-msg" id="dolphin5-2-last-msg">&#8212;</div>
        <div style="font-size:10px;color:#555;margin-top:3px;" id="dolphin5-2-last-msg-age"></div>

        <div class="obs-section-title" style="margin-top:12px;">EVENT LIST</div>
        <div class="obs-row">
          <button class="obs-btn" onclick="dolphin5LoadEvents(2)">Load Events 1-200 + 999</button>
          <button class="obs-btn" onclick="dolphin5LoadProgram(2)">Load from Meet Program</button>
          <span id="dolphin5-2-load-label" style="font-size:11px;color:#888;margin-left:8px;">Not race-safe &mdash; confirm before sending</span>
        </div>
      </div>

  </div>

  <div class="peripherals-group-title">PA ANNOUNCER</div>
  <div style="font-size:11px;color:#888;max-width:700px;">
    Announcements: the Companion Announce button speaks the locked heat. Reset duck: the helper obeys Companion's
    Reset duck and 7 s volume up; OFF leaves the music where it is (even if silent &mdash; use Music up).
    The announcer always cuts and restores the music around its own announcements. Both switches survive restarts.
  </div>
  <div class="obs-panels">
    <div class="obs-panel">
      <div class="obs-panel-title">Switches</div>
      <div class="obs-row"><label>Announcements</label>
        <button class="obs-btn" id="ann-enabled-btn" onclick="annToggle('enabled')">--</button></div>
      <div class="ann-help">ON: Companion's Announce button speaks the locked heat over the PA.<br>OFF: Announce stays silent.</div>
      <div class="obs-row"><label>Reset duck</label>
        <button class="obs-btn" id="ann-duck-btn" onclick="annToggle('reset_duck')">--</button></div>
      <div class="ann-help">ON: Companion Reset fades the music out and the 7 s race clock brings it back.<br>OFF: those are ignored and the music stays where it is.</div>
      <div class="obs-row">
        <button class="obs-btn" onclick="annMusicUp()">Music up</button>
      </div>
      <div class="ann-help">Music up: brings the music back to full now (works even with Reset duck OFF).</div>
      <div class="obs-msg" id="ann-msg"></div>
    </div>
    <div class="obs-panel">
      <div class="obs-panel-title">Voice</div>
      <div class="obs-row"><label>Engine</label>
        <select id="ann-v-engine" class="obs-input">
          <option value="piper">Piper (fast)</option>
          <option value="kokoro">Kokoro (more natural)</option>
        </select></div>
      <div class="obs-row"><label>Kokoro voice</label>
        <select id="ann-v-kokoro_voice" class="obs-input"></select></div>
      <div class="obs-row"><label>Voice output</label>
        <select id="ann-v-output_device" class="obs-input"><option value="default">Windows default (PA)</option></select></div>
      <div class="obs-row"><label>Duck music for announcements</label>
        <select id="ann-v-announce_duck" class="obs-input">
          <option value="on">ON (meet)</option>
          <option value="off">OFF: speak over the music (testing)</option>
        </select></div>
      <div class="ann-help">For testing: voice on another output (e.g. laptop speakers) and duck OFF leaves the music playing. Both back to Windows default / ON for a meet; the banner warns until they are.</div>
      <div class="obs-row"><label>Event speed</label><input id="ann-v-event_speed" class="obs-input obs-input-sm" type="number" step="0.05" min="0.5" max="2"></div>
      <div class="obs-row"><label>Event pause (s)</label><input id="ann-v-event_pause" class="obs-input obs-input-sm" type="number" step="0.05" min="0" max="3"></div>
      <div class="obs-row"><label>Heat speed</label><input id="ann-v-heat_speed" class="obs-input obs-input-sm" type="number" step="0.05" min="0.5" max="2"></div>
      <div class="obs-row"><label>Volume</label><input id="ann-v-speech_volume" class="obs-input obs-input-sm" type="number" step="0.05" min="0" max="1"></div>
      <div class="obs-row">
        <button class="obs-btn" onclick="annVoiceSave()">Save</button>
        <button class="obs-btn" onclick="annTest()">Test voice</button>
        <button class="obs-btn" onclick="annVoiceFill(true)">Undo edits</button>
      </div>
      <div class="ann-help">Speed: 1.0 = normal, higher = faster (0.5&ndash;2). Pause: silence between the parts of an event line.
        Volume: 0&ndash;1, the voice only (not the music).<br>Kokoro voices: af_/am_ = US female/male, bf_/bm_ = UK.
        If Kokoro fails, that line is made with Piper (shown on the dashboard).<br>Save: the helper uses them from its next announcement, no restart.
        Saved here, they replace its announcer.ini.<br>Test voice: says a sample event line and heat line over the PA.</div>
      <div class="ann-help" id="ann-v-src"></div>
      <div class="obs-msg" id="ann-v-msg"></div>
    </div>
    <div class="obs-panel">
      <div class="obs-panel-title">Music duck</div>
      <div class="obs-row"><label>Reset fade out (s)</label><input id="ann-v-fade_down_seconds" class="obs-input obs-input-sm" type="number" step="0.5" min="0" max="30"></div>
      <div class="obs-row"><label>Fade back in (s)</label><input id="ann-v-fade_up_seconds" class="obs-input obs-input-sm" type="number" step="0.5" min="0" max="30"></div>
      <div class="obs-row"><label>Cut for voice (s)</label><input id="ann-v-announce_duck_seconds" class="obs-input obs-input-sm" type="number" step="0.1" min="0" max="5"></div>
      <div class="obs-row"><label>Return after voice (s)</label><input id="ann-v-announce_return_seconds" class="obs-input obs-input-sm" type="number" step="0.5" min="0" max="10"></div>
      <div class="obs-row">
        <button class="obs-btn" onclick="annVoiceSave('ann-m-msg')">Save</button>
        <button class="obs-btn" onclick="annVoiceFill(true)">Undo edits</button>
      </div>
      <div class="ann-help">Reset fade out: Companion Reset takes the music to silent over this long.<br>
        Fade back in: the 7 s race clock / Music up brings it back to full over this long.<br>
        Cut for voice: music to silent before an announcement.<br>
        Return after voice: music back after an announcement made outside a reset break.<br>
        Saved here, they replace the helper's announcer.ini and apply at once (helper 0.4.0+).</div>
      <div class="obs-msg" id="ann-m-msg"></div>
    </div>
    <div class="obs-panel">
      <div class="obs-panel-title">Helper (music PC)</div>
      <div class="obs-status-row"><div class="obs-indicator"><span class="obs-dot off" id="ann-dot"></span><span id="ann-online" style="color:#888">--</span></div></div>
      <div class="obs-row"><label>PC</label><span id="ann-pc" style="font-size:12px;color:#e0e0e0;">&#8212;</span></div>
      <div class="obs-row"><label>Backup voice (Piper)</label><span id="ann-voice" style="font-size:12px;color:#e0e0e0;">&#8212;</span></div>
      <div class="obs-row"><label>Music</label><span id="ann-music" style="font-size:12px;color:#e0e0e0;">&#8212;</span></div>
      <div class="obs-row"><label>State</label><span id="ann-state" style="font-size:12px;color:#e0e0e0;">&#8212;</span></div>
      <div class="obs-row"><label>Engine</label><span id="ann-engine" style="font-size:12px;color:#e0e0e0;">&#8212;</span></div>
      <div class="obs-row" style="align-items:flex-start;"><label>Lines</label><div id="ann-lines" style="font-size:12px;color:#e0e0e0;line-height:1.5;">&#8212;</div></div>
      <div class="obs-row"><label>Last spoken</label><span id="ann-spoken" style="font-size:12px;color:#e0e0e0;">&#8212;</span></div>
      <div class="obs-row"><label>Last problem</label><span id="ann-problem" style="font-size:12px;color:#ffb36b;">&#8212;</span></div>
      <div class="ann-help">Its log: Logs page, "PA announcer helper" tab.</div>
    </div>
    <div class="obs-panel">
      <div class="obs-panel-title">Next announcement</div>
      <div class="obs-row"><label>Button</label><span id="ann-label" style="font-size:12px;color:#e0e0e0;">&#8212;</span></div>
      <div class="obs-row"><label>Lock</label><span id="ann-lock" style="font-size:12px;color:#e0e0e0;">&#8212;</span></div>
      <div class="obs-section-title" style="margin-top:8px;">SET BY HAND</div>
      <div class="obs-row">
        <label>Event</label><input id="ann-ev" class="obs-input obs-input-sm" type="text">
        <label>Heat</label><input id="ann-ht" class="obs-input obs-input-sm" type="text">
      </div>
      <div class="obs-row">
        <button class="obs-btn" onclick="annLoadLocked()">Load locked heat</button>
        <button class="obs-btn" onclick="annManualLock()">Lock</button>
      </div>
      <div class="ann-help">Load locked heat: copies the heat Announce will say now into the boxes, ready to adjust.<br>Lock: makes the typed heat the next announcement (shows what it will say first).</div>
      <div class="obs-msg" id="ann-lock-msg"></div>
      <div class="ann-help">Replaced by the next race-clock refresh or Reset, like any lock.</div>
    </div>
  </div>
</div>

<!-- Logs View (server + timing PC client logs) -->
<div class="container" id="logs-view" style="display:none">
  <div style="padding:10px 14px;">
    <div id="logs-tabs" class="logs-tabs"></div>
    <div class="logs-controls">
      <label><input type="checkbox" id="logs-problems" onchange="renderLogLines()"> Warnings/errors only</label>
      <input type="text" id="logs-filter" placeholder="Filter text..." oninput="renderLogLines()">
      <label>Lines
        <select id="logs-lines" onchange="loadLogTails()">
          <option>200</option><option selected>500</option><option>1000</option><option>2000</option>
        </select></label>
      <label><input type="checkbox" id="logs-auto" checked onchange="scheduleLogsRefresh()"> Auto-refresh (30s)</label>
      <label>Show
        <select id="logs-range" onchange="loadLogs()">
          <option value="3600" selected>Updated in the last hour</option>
          <option value="604800">Updated in the last 7 days</option>
          <option value="0">All</option>
        </select></label>
      <button class="reorder-save" onclick="loadLogs()">Refresh</button>
      <span id="logs-status" class="logs-status"></span>
    </div>
    <div class="logs-note">PC logs are copied to the share by CTS_Client: every 30 s while this page is open (client 2.4.0+), otherwise every 5 min. Older clients: every 5 min, client log only.</div>
    <div id="logs-panes" class="logs-panes"></div>
  </div>
</div>

<!-- Full Log View -->
<div class="container" id="log-view" style="display:none">
  <table>
    <thead>
      <tr>
        <th>Time</th><th>Type</th><th>Machine</th>
        <th>Event</th><th>Heat</th><th>CTS #</th><th>Dolphin #</th>
        <th>Start</th><th>File</th><th>Status</th>
      </tr>
    </thead>
    <tbody id="log-table"></tbody>
  </table>
</div>

<script>
let currentView = 'schedule';
let lastEventId = null;
let lastSession = null;

// Schedule tab display toggles — persisted so a page reload mid-meet keeps
// your last choice instead of resetting.
let sessionGroupingOn = localStorage.getItem('sched_session_grouping') !== 'off';
// 'schedule' = server order (Session Report order when one is loaded) | 'walltime' = by projected time | 'eventheat'
let sortMode = localStorage.getItem('sched_sort_mode_v2') || 'schedule';
let timeSource = 'meetprogram'; // server-wide setting, refreshed from /api/dashboard ('meetprogram' | 'sessionreport')
// Auto-scroll is per screen (localStorage), never shared between users.
let followPool = localStorage.getItem('sched_follow_pool') || 'off'; // 'off' | '1' | '2'
let followLastKey = null;      // row we last centered; only scroll again when it changes
let followPausedUntil = 0;     // set when the user scrolls by hand
const FOLLOW_PAUSE_MS = 30000;
let lastDashboardData = null;

function sessionNum(session) {
  const n = parseInt(session, 10);
  return isNaN(n) ? 0 : n;
}

function compareRows(a, b) {
  if (sessionGroupingOn) {
    // Session groups by start time first, so an appended finals session with
    // no number doesn't sort above the prelims; then by session number.
    const sa = a.session_start || '99:99', sb = b.session_start || '99:99';
    if (sa !== sb) return sa < sb ? -1 : 1;
    const diff = sessionNum(a.session) - sessionNum(b.session);
    if (diff !== 0) return diff;
  }
  if (sortMode === 'schedule') return a.heat_order - b.heat_order;
  if (sortMode === 'walltime') {
    const ta = a.effective_start || a.projected_start || '99:99', tb = b.effective_start || b.projected_start || '99:99';
    if (ta !== tb) return ta < tb ? -1 : 1;
    return a.heat_order - b.heat_order;
  }
  const evDiff = (parseFloat(a.event_id) || 0) - (parseFloat(b.event_id) || 0);
  if (evDiff !== 0) return evDiff;
  return (parseFloat(a.heat) || 0) - (parseFloat(b.heat) || 0);
}

function updateScheduleToggleButtons() {
  const sBtn = document.getElementById('btn-toggle-session');
  const oBtn = document.getElementById('btn-toggle-sort');
  const tBtn = document.getElementById('btn-toggle-time-source');
  if (sBtn) {
    sBtn.textContent = 'Session Grouping: ' + (sessionGroupingOn ? 'ON' : 'OFF');
    sBtn.classList.toggle('off', !sessionGroupingOn);
  }
  if (oBtn) {
    oBtn.textContent = 'Sort: ' + ({schedule: 'Session Report', walltime: 'Wall Time', eventheat: 'Event/Heat'}[sortMode] || 'Session Report');
  }
  if (tBtn) {
    tBtn.textContent = 'Projected Time: ' + (timeSource === 'meetprogram' ? 'Meet Program' : 'Session Report');
  }
  const fBtn = document.getElementById('btn-toggle-follow');
  if (fBtn) {
    fBtn.textContent = 'Auto-Scroll: ' + (followPool === 'off' ? 'Off' : 'Pool ' + followPool);
    fBtn.classList.toggle('off', followPool === 'off');
  }
}

function toggleFollowPool() {
  followPool = followPool === 'off' ? '1' : followPool === '1' ? '2' : 'off';
  localStorage.setItem('sched_follow_pool', followPool);
  followLastKey = null;
  followPausedUntil = 0;
  updateScheduleToggleButtons();
}

// Centers the followed pool's current heat (or its next heat when no current
// one is known). Scrolls only when that heat changes, not on every poll, and
// backs off for FOLLOW_PAUSE_MS after the user scrolls by hand.
function followActiveRow() {
  if (followPool === 'off' || !lastDashboardData) return;
  const view = document.getElementById('schedule-view');
  if (!view || view.style.display === 'none') return;
  if (Date.now() < followPausedUntil) return;
  const rows = lastDashboardData.rows || [];
  const row = rows.find(r => r['is_current_p' + followPool]) || rows.find(r => r['is_next_p' + followPool]);
  if (!row) return;
  const key = rowKey(row);
  if (key === followLastKey) return;
  const tr = view.querySelector('tr[data-key="' + CSS.escape(key) + '"]');
  if (!tr) return;
  tr.scrollIntoView({ block: 'center', inline: 'nearest', behavior: 'smooth' });
  followLastKey = key;
}

function rowKey(row) {
  return row.session + '|' + row.event_id + '|' + row.heat;
}

// User-intent events only (not 'scroll', which our own smooth scroll fires too).
document.addEventListener('DOMContentLoaded', () => {
  const view = document.getElementById('schedule-view');
  if (!view) return;
  ['wheel', 'touchstart', 'mousedown', 'keydown'].forEach(ev =>
    view.addEventListener(ev, () => {
      if (followPool === 'off') return;
      followPausedUntil = Date.now() + FOLLOW_PAUSE_MS;
      followLastKey = null;   // re-center once the pause ends
    }, { passive: true }));
});
setInterval(followActiveRow, 5000);  // resumes after a pause, and catches switching back to the Schedule tab

function toggleSessionGrouping() {
  sessionGroupingOn = !sessionGroupingOn;
  localStorage.setItem('sched_session_grouping', sessionGroupingOn ? 'on' : 'off');
  updateScheduleToggleButtons();
  renderScheduleRows();
}

function toggleSortMode() {
  sortMode = {schedule: 'walltime', walltime: 'eventheat', eventheat: 'schedule'}[sortMode] || 'schedule';
  localStorage.setItem('sched_sort_mode_v2', sortMode);
  updateScheduleToggleButtons();
  renderScheduleRows();
}

function toggleTimeSource() {
  const next = timeSource === 'meetprogram' ? 'sessionreport' : 'meetprogram';
  if (!confirm('Switch Projected Time to ' + (next === 'meetprogram' ? 'Meet Program' : 'Session Report') +
               ' for EVERY screen? (Also changes ahead/behind and the ETA.)')) return;
  fetch('/api/settings/time-source?value=' + next, {method: 'POST'})
    .then(r => r.json())
    .then(d => {
      if (d.ok) timeSource = d.value;
      updateScheduleToggleButtons();
      loadDashboard();
    });
}

// Strips the redundant "Meet Program - " prefix MM exports carry on every
// session label; falls back to the raw string for whole-meet exports where
// stripping it would leave nothing (e.g. plain "Meet Program").
function sessionLabel(s) {
  if (!s) return '';
  const stripped = s.replace(/^Meet Program\s*-?\s*/i, '').trim();
  return stripped || s;
}

// Shared formatting for a final-heat ETA object ({time, avg_delta}) — used by
// both the top summary bar and each per-session divider row.
function etaColor(avgDelta) {
  return avgDelta > 0 ? '#ff6b6b' : avgDelta < 0 ? '#6bff6b' : '#ffffff';
}
function etaText(eta) {
  const sign = eta.avg_delta > 0 ? '+' : '';
  return eta.time + '  (' + sign + eta.avg_delta + ' min)';
}

// ---------------------------------------------------------------------------
// VIEW TOGGLE
// ---------------------------------------------------------------------------
function setView(v) {
  if (currentView === 'reorder' && v !== 'reorder' && reorderRows.length > 0) saveReorder();
  currentView = v;
  document.getElementById('schedule-view').style.display = v === 'schedule' ? '' : 'none';
  document.getElementById('log-view').style.display      = v === 'log'      ? '' : 'none';
  document.getElementById('reorder-view').style.display  = v === 'reorder'  ? '' : 'none';
  document.getElementById('history-view').style.display  = v === 'history'  ? '' : 'none';
  document.getElementById('trends-view').style.display   = v === 'trends'   ? 'flex' : 'none';
  document.getElementById('harvested-view').style.display = v === 'harvested' ? 'flex' : 'none';
  document.getElementById('peripherals-view').style.display = v === 'peripherals' ? '' : 'none';
  document.getElementById('checklist-view').style.display = v === 'checklist' ? '' : 'none';
  document.getElementById('settings-view').style.display = v === 'settings' ? '' : 'none';
  document.getElementById('btn-schedule').classList.toggle('active', v === 'schedule');
  document.getElementById('btn-log').classList.toggle('active', v === 'log');
  document.getElementById('btn-reorder').classList.toggle('active', v === 'reorder');
  document.getElementById('btn-history').classList.toggle('active', v === 'history');
  document.getElementById('btn-trends').classList.toggle('active', v === 'trends');
  document.getElementById('btn-harvested').classList.toggle('active', v === 'harvested');
  document.getElementById('btn-peripherals').classList.toggle('active', v === 'peripherals');
  document.getElementById('btn-checklist').classList.toggle('active', v === 'checklist');
  document.getElementById('btn-settings').classList.toggle('active', v === 'settings');
  document.getElementById('logs-view').style.display = v === 'logs' ? '' : 'none';
  document.getElementById('btn-logs').classList.toggle('active', v === 'logs');
  if (v === 'logs') loadLogs(); else stopLogsRefresh();
  updateMoreButton();
  if (v === 'log')     loadFullLog();
  if (v === 'reorder') loadReorderView();
  if (v === 'history') loadSnapshots();
  if (v === 'trends')  loadTrends();
  if (v === 'harvested') loadHarvestedTimes();
  if (v === 'peripherals') { loadObsStatus(); loadDolphin5Status(); loadCompanionStatus(); loadAnnouncerStatus(); }
  if (v === 'checklist') loadChecklist();
  if (v === 'settings') updateScheduleToggleButtons();
}
// ---------------------------------------------------------------------------
// LOGS PAGE
// ---------------------------------------------------------------------------
let logsSource = null, logsSources = [], logsData = {}, logsTimer = null;
const LOGS_STALE_SEC = 30 * 60;

function logsAgeText(sec) {
  if (sec < 60) return Math.floor(sec) + 's';
  if (sec < 3600) return Math.floor(sec / 60) + 'm';
  if (sec < 86400) return Math.floor(sec / 3600) + 'h';
  return Math.floor(sec / 86400) + 'd';
}

function logsEsc(s) {
  return String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
}

function logsVisibleIds() {
  return logsSource ? [logsSource] : [];
}

function logsLabel(src) {
  return src.label + (src.assignment ? ' \u00b7 ' + src.assignment : '');
}

async function loadLogs() {
  try {
    const r = await fetch('/api/logs/sources');
    const data = await r.json();
    const range = Number(document.getElementById('logs-range').value);
    logsSources = (data.sources || []).filter(s => !range || s.id === 'server' || s.age_sec < range);
    if (!logsSources.some(s => s.id === logsSource)) logsSource = logsSources.length ? logsSources[0].id : null;
    const tabs = document.getElementById('logs-tabs');
    tabs.innerHTML = logsSources.map(s => {
      const cls = 'logs-tab' + (s.id === logsSource ? ' active' : '') + (s.age_sec > LOGS_STALE_SEC ? ' stale' : '');
      return '<button class="' + cls + '" data-id="' + logsEsc(s.id) + '" onclick="selectLogSource(this.dataset.id)">' +
             logsEsc(logsLabel(s)) + '<span class="age">' + logsAgeText(s.age_sec) + ' ago</span></button>';
    }).join('');
    await loadLogTails();
  } catch (e) {
    document.getElementById('logs-status').textContent = 'Could not load log list: ' + e;
  }
  scheduleLogsRefresh();
}

function selectLogSource(id) {
  logsSource = id;
  document.querySelectorAll('#logs-tabs .logs-tab').forEach(b => b.classList.toggle('active', b.dataset.id === id));
  document.getElementById('logs-panes').innerHTML = '';
  loadLogTails();
}

async function redeployPc(btn) {
  const id = btn.dataset.id;
  const name = id.replace(/^pc:/, '');
  if (!confirm('Re-deploy ' + name + '?\\n\\nCTS_Client on that PC will open any expected program that is not running, ' +
               'and start its AHK script if needed. Nothing already running is closed (except an older AHK version).')) return;
  try {
    const r = await fetch('/api/logs/redeploy', {method: 'POST', headers: {'Content-Type': 'application/json'},
                                                 body: JSON.stringify({source: id})});
    const d = await r.json();
    document.getElementById('logs-status').textContent = d.error ? d.error :
      'Re-deploy sent to ' + name + ': it runs at that PC\u2019s next check-in (within 30 s); watch its log.';
  } catch (e) {
    document.getElementById('logs-status').textContent = 'Re-deploy failed: ' + e;
  }
}

async function loadLogTails() {
  const status = document.getElementById('logs-status');
  const ids = logsVisibleIds();
  if (!ids.length) { status.textContent = 'No logs found'; renderLogLines(); return; }
  const n = document.getElementById('logs-lines').value;
  await Promise.all(ids.map(async id => {
    try {
      const r = await fetch('/api/logs/tail?source=' + encodeURIComponent(id) + '&lines=' + n);
      const d = await r.json();
      logsData[id] = d.error ? {label: id, lines: ['ERROR ' + d.error], age_sec: null}
                             : {label: d.label, lines: d.lines || [], age_sec: d.age_sec};
    } catch (e) {
      logsData[id] = {label: id, lines: ['ERROR could not load log: ' + e], age_sec: null};
    }
  }));
  status.textContent = 'Checked ' + new Date().toLocaleTimeString();
  renderLogLines();
}

function renderLogLines() {
  const panes = document.getElementById('logs-panes');
  const ids = logsVisibleIds();
  const problemsOnly = document.getElementById('logs-problems').checked;
  const filt = document.getElementById('logs-filter').value.toLowerCase();
  if (panes.dataset.ids !== ids.join('|')) {
    panes.innerHTML = ids.map(id =>
      '<div class="logs-pane"><div class="logs-pane-head"></div><pre class="logs-body"></pre></div>').join('');
    panes.dataset.ids = ids.join('|');
  }
  ids.forEach((id, k) => {
    const pane = panes.children[k];
    const head = pane.querySelector('.logs-pane-head'), body = pane.querySelector('.logs-body');
    const d = logsData[id] || {label: id, lines: [], age_sec: null};
    const src = logsSources.find(x => x.id === id) || {};
    head.innerHTML = logsEsc(src.label ? logsLabel(src) : d.label) + (d.age_sec != null ? '<span class="age">updated ' + logsAgeText(d.age_sec) + ' ago</span>' : '') +
      (src.online ? '<button class="logs-redeploy" data-id="' + logsEsc(id) + '" onclick="redeployPc(this)" ' +
                    'title="Open any missing programs and the AHK script on this PC">Re-deploy</button>' : '');
    head.classList.toggle('stale', d.age_sec != null && d.age_sec > LOGS_STALE_SEC);
    const atBottom = body.scrollTop + body.clientHeight >= body.scrollHeight - 30;
    const out = [];
    for (const line of d.lines) {
      const isErr = /ERROR|CRITICAL|Traceback|Exception/.test(line);
      const isWarn = !isErr && /WARNING|WARN\\b/.test(line);
      if (problemsOnly && !isErr && !isWarn) continue;
      if (filt && line.toLowerCase().indexOf(filt) < 0) continue;
      const cls = isErr ? 'ln-err' : (isWarn ? 'ln-warn' : '');
      out.push(cls ? '<span class="' + cls + '">' + logsEsc(line) + '</span>' : logsEsc(line));
    }
    body.innerHTML = out.length ? out.join('<br>') : '<span style="color:#555">(no matching lines)</span>';
    if (atBottom || !body.dataset.loaded) body.scrollTop = body.scrollHeight;
    body.dataset.loaded = '1';
  });
}

function scheduleLogsRefresh() {
  stopLogsRefresh();
  if (currentView === 'logs' && document.getElementById('logs-auto').checked)
    logsTimer = setTimeout(loadLogs, 30000);
}

function stopLogsRefresh() {
  if (logsTimer) { clearTimeout(logsTimer); logsTimer = null; }
}

// "More" menu in the header: pages used less often, plus Restart Server.
function toggleMoreMenu(e) {
  e.stopPropagation();
  document.getElementById('more-menu').classList.toggle('open');
}
document.addEventListener('click', () => document.getElementById('more-menu').classList.remove('open'));

// When the current page is one from the menu, the More button names it.
function updateMoreButton() {
  const btn = document.getElementById('btn-more');
  const active = document.querySelector('#more-menu .view-btn.active');
  btn.textContent = active ? 'More: ' + active.textContent + ' ▾' : 'More ▾';
  btn.classList.toggle('active', !!active);
}

setView('schedule');  // set initial active state

// ---------------------------------------------------------------------------
// MODAL
// ---------------------------------------------------------------------------
function formatAge(sec) {
  if (sec == null || isNaN(sec) || sec < 0) return '\u2014';
  sec = Math.floor(sec);
  if (sec < 60) return sec + 's ago';
  const m = Math.floor(sec / 60), s = sec % 60;
  if (m < 60) return m + 'm ' + s + 's ago';
  const h = Math.floor(m / 60), rm = m % 60;
  return h + 'h ' + rm + 'm ago';
}

function startAgeTicker(fileMtime, elId) {
  const update = () => {
    const el = document.getElementById(elId);
    if (el) el.textContent = fileMtime ? formatAge(Date.now() / 1000 - fileMtime) : '\u2014';
  };
  update();
  return setInterval(update, 1000);
}

let scheduleAgeTimer = null;
let sessionReportAgeTimer = null;

function checkPendingSchedule() {
  fetch('/api/schedule/pending')
    .then(r => r.json())
    .then(data => {
      if (data && data.filename) {
        document.getElementById('modal-meet-name').textContent = data.meet_name || '\u2014';
        document.getElementById('modal-meet-date').textContent = data.meet_date || '\u2014';
        document.getElementById('modal-filename').textContent  = data.filename  || '\u2014';
        pendingRaceCount = data.race_count || 0;
        const warn = document.getElementById('modal-race-warning');
        if (pendingRaceCount > 0) {
          warn.innerHTML = '<b>\u26a0 The current meet has ' + pendingRaceCount + ' race result(s).</b><br>'
            + '<b>Update</b> keeps them and merges this file into the schedule (use it for a finals program or a re-export).<br>'
            + '<b>New meet</b> erases all of them.';
          warn.classList.add('show');
        } else {
          warn.classList.remove('show');
        }
        clearInterval(scheduleAgeTimer);
        scheduleAgeTimer = startAgeTicker(data.file_mtime, 'modal-file-age');
        document.getElementById('modal-overlay').classList.add('show');
      } else {
        clearInterval(scheduleAgeTimer);
        document.getElementById('modal-overlay').classList.remove('show');
      }

    });
}

let pendingRaceCount = 0;

// Rows an append just added: highlighted until newRowsUntil (survives the
// dashboard re-rendering every poll) and scrolled to once.
let newRowIds = new Set();
let newRowsUntil = 0;

function isNewRow(row) {
  return Date.now() < newRowsUntil && newRowIds.has(row.schedule_id);
}

function showNewRows(ids) {
  if (!ids || !ids.length) return;
  newRowIds = new Set(ids);
  newRowsUntil = Date.now() + 10000;
  followPausedUntil = Date.now() + 30000;   // keep auto-scroll from jumping away
  loadDashboard().then(() => {
    const first = (lastDashboardData.rows || []).find(r => newRowIds.has(r.schedule_id));
    const view = document.getElementById('schedule-view');
    if (!first || !view) return;
    const tr = view.querySelector('tr[data-key="' + CSS.escape(rowKey(first)) + '"]');
    if (tr) tr.scrollIntoView({ block: 'center', inline: 'nearest', behavior: 'smooth' });
  });
  setTimeout(() => loadDashboard(), 10500);  // clear the highlight
}

function approveSchedule(mode) {
  if (mode === 'new' && pendingRaceCount > 0 &&
      !confirm('New meet will ERASE ' + pendingRaceCount + ' race result(s) from the current meet.\\n\\n'
               + 'To add finals or a re-export to the meet already loaded, cancel and use Update.\\n\\n'
               + 'Erase them and start a new meet?')) {
    return;
  }
  const body = {mode: mode};
  fetch('/api/schedule/approve', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify(body)
  }).then(r => r.json()).then(result => {
    clearInterval(scheduleAgeTimer);
    document.getElementById('modal-overlay').classList.remove('show');
    if (mode === 'update' && result && result.new_schedule_ids && result.new_schedule_ids.length) {
      showNewRows(result.new_schedule_ids);
    } else {
      loadDashboard();
    }
    if (result && result.flags && result.flags.length) {
      document.getElementById('import-flags-summary').textContent =
        result.flags.length + ' heat(s) where the Meet Program and Session Report disagree:';
      document.getElementById('import-flags-list').innerHTML = flagListHtml(result.flags);
      document.getElementById('import-flags-overlay').classList.add('show');
    }
  });
}

// List of import flags for the pop-ups (see ingestion.reconcile_schedule).
function flagListHtml(flags) {
  if (!flags || !flags.length) return '';
  const esc = t => String(t == null ? '' : t).replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
  return '<div class="flag-list">' + flags.map(f =>
    '<div><b>Event ' + esc(f.event_id) + ' heat ' + esc(f.heat) + '</b> (' + esc(f.session) + '): ' + esc(f.flag) + '</div>'
  ).join('') + '</div>';
}

function dismissSchedule() {
  fetch('/api/schedule/dismiss', {method: 'POST'})
    .then(() => {
      clearInterval(scheduleAgeTimer);
      document.getElementById('modal-overlay').classList.remove('show');
    });
}

// ---------------------------------------------------------------------------
// SESSION REPORT NOTICE MODAL
// ---------------------------------------------------------------------------
function checkSessionReportNotice() {
  fetch('/api/session_report/notice')
    .then(r => r.json())
    .then(data => {
      // Defer to the schedule-approval modal if both are pending at once —
      // it needs a decision, this one is FYI only and can wait a poll cycle.
      if (data && data.filename && document.getElementById('modal-overlay').classList.contains('show')) {
        return;
      }
      if (data && data.filename) {
        const titles = {
          applied:       '\\ud83d\\udcca Session Report Ingested',
          pending:       '\\ud83d\\udcca Session Report Queued',
          meet_mismatch: '\u26a0\ufe0f Session Report Not Applied',
          error:         '\u26a0\ufe0f Session Report Error',
        };
        document.getElementById('sr-title').textContent = titles[data.status] || '\\ud83d\\udcca Session Report';

        let summary;
        if (data.status === 'applied') {
          summary = (data.entries ?? 0) + ' event/round(s) read; ' + (data.rows_created ?? 0) + ' heat row(s) created.';
          if (data.flags && data.flags.length) {
            summary += ' ' + data.flags.length + ' heat(s) where the Meet Program and Session Report disagree:';
          }
        } else if (data.status === 'pending') {
          summary = 'No active meet yet \u2014 will apply automatically once a schedule is approved.';
        } else if (data.status === 'meet_mismatch') {
          summary = data.message || 'Meet name did not match \u2014 not applied.';
        } else {
          summary = data.message || 'Could not process this file.';
        }
        document.getElementById('sr-summary').textContent = summary;
        document.getElementById('sr-flags').innerHTML = data.status === 'applied' ? flagListHtml(data.flags) : '';

        document.getElementById('sr-meet-name').textContent = data.meet_name || '\u2014';
        document.getElementById('sr-filename').textContent  = data.filename  || '\u2014';
        clearInterval(sessionReportAgeTimer);
        sessionReportAgeTimer = startAgeTicker(data.file_mtime, 'sr-file-age');
        document.getElementById('session-report-overlay').classList.add('show');
      } else {
        clearInterval(sessionReportAgeTimer);
        document.getElementById('session-report-overlay').classList.remove('show');
      }
    });
}

function dismissSessionReportNotice() {
  fetch('/api/session_report/dismiss', {method: 'POST'})
    .then(() => {
      clearInterval(sessionReportAgeTimer);
      document.getElementById('session-report-overlay').classList.remove('show');
    });
}

// ---------------------------------------------------------------------------
// ADD HEAT MODAL
// ---------------------------------------------------------------------------
function openAddHeat() {
  document.getElementById('ah-event').value   = '';
  document.getElementById('ah-heat').value    = '';
  document.getElementById('ah-name').value    = '';
  document.getElementById('ah-start').value   = '';
  document.getElementById('ah-session').value = '1';
  document.getElementById('ah-error').textContent = '';
  // Pre-populate session from active schedule
  fetch('/api/sessions')
    .then(r => r.json())
    .then(data => {
      const sessions = data.sessions || [];
      if (sessions.length > 0)
        document.getElementById('ah-session').value = sessions[0];
    });
  document.getElementById('add-heat-overlay').classList.add('show');
  document.getElementById('ah-event').focus();
}

function closeAddHeat() {
  document.getElementById('add-heat-overlay').classList.remove('show');
}

function submitAddHeat() {
  const event   = document.getElementById('ah-event').value.trim();
  const heat    = document.getElementById('ah-heat').value.trim();
  const name    = document.getElementById('ah-name').value.trim();
  const start   = document.getElementById('ah-start').value.trim();
  const session = document.getElementById('ah-session').value.trim() || '1';
  const errEl   = document.getElementById('ah-error');

  if (!event || !heat) {
    errEl.textContent = 'Event # and Heat # are required.';
    return;
  }

  fetch('/api/schedule/heat', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({
      event_id: event, heat: heat, event_name: name,
      projected_start: start || null, session: session
    })
  })
  .then(r => r.json())
  .then(data => {
    if (data.added) {
      closeAddHeat();
      loadDashboard();
      if (currentView === 'reorder') loadReorderView();
    } else {
      errEl.textContent = 'Failed to add entry.';
    }
  })
  .catch(() => { errEl.textContent = 'Request failed.'; });
}

// ---------------------------------------------------------------------------
// SCHEDULE DASHBOARD
// ---------------------------------------------------------------------------
function loadDashboard() {
  return fetch('/api/dashboard')
    .then(r => r.json())
    .then(data => {
      lastDashboardData = data;
      if (data.time_source && data.time_source !== timeSource) {
        timeSource = data.time_source;
        updateScheduleToggleButtons();
      }
      if (data.meet) {
        const raw = data.meet.meet_name || '';
        document.getElementById('meet-name').textContent = raw.replace(/\s*-\s*\d{1,2}\/\d{1,2}\/\d{4}\s+to\s+\d{1,2}\/\d{1,2}\/\d{4}\s*$/, '');
      }

      // End-of-day ETA (last heat start of today's sessions)
      const eta = data.day_eta;
      const etaBar = document.getElementById('eta-bar');
      if (eta && eta.time) {
        const dayTxt = eta.days > 1 ? ' (Day ' + eta.day + ' of ' + eta.days + ')' : '';
        let html = '<span style="color:#888">Today ends ~</span> <span style="color:#fff">' + eta.time + '</span>';
        if (eta.avg_delta !== null && eta.avg_delta !== undefined) {
          const sign = eta.avg_delta > 0 ? '+' : '';
          html += ' <span style="color:' + etaColor(eta.avg_delta) + '">' + sign + eta.avg_delta + ' min</span>';
        }
        etaBar.innerHTML = html + '<span style="color:#888">' + dayTxt + '</span>';
        etaBar.title = "Projected start of the last heat in today's sessions, shifted by how far ahead/behind the latest heat ran.";
        etaBar.classList.add('show');
      } else {
        etaBar.classList.remove('show');
      }

      const sessionEtas = data.session_etas || {};

      // Pool status blocks
      const rows = data.rows || [];
      const p1Last    = rows.find(r => r.is_last_p1);
      const p2Last    = rows.find(r => r.is_last_p2);
      const p1Current = rows.find(r => r.is_current_p1);
      const p2Current = rows.find(r => r.is_current_p2);
      const p1Next = rows.find(r => r.is_next_p1);
      const p2Next = rows.find(r => r.is_next_p2);
      const cp1 = data.companion_p1;
      const cp2 = data.companion_p2;

      const pool2Detected = cp2 || rows.some(r => r.pool === 2);
      document.getElementById('block-p2').style.display = pool2Detected ? '' : 'none';

      const fmtHeat = r => r ? 'Ev ' + r.event_id + '  Heat ' + heatDisplay(r.heat, r.heat_label) : '\u2014';
      const fmtCompanion = (matched, raw) => {
        if (!raw) return '\u2014';
        if (matched) return 'Ev ' + raw.event_id + '  Heat ' + raw.heat;
        return '(no match: Ev ' + raw.event_id + ' Heat ' + raw.heat + ')';
      };
      document.getElementById('p1-last').textContent    = p1Last ? fmtHeat(p1Last) + '  #' + p1Last.cts_race_num : '\u2014';
      document.getElementById('p1-current').textContent = fmtCompanion(p1Current, cp1);
      document.getElementById('p1-next').textContent    = fmtHeat(p1Next);
      document.getElementById('p2-last').textContent    = p2Last ? fmtHeat(p2Last) + '  #' + p2Last.cts_race_num : '\u2014';
      document.getElementById('p2-current').textContent = fmtCompanion(p2Current, cp2);
      document.getElementById('p2-next').textContent    = fmtHeat(p2Next);

      renderScheduleRows();
    });
}

// Sorts/groups the last-fetched rows per the schedule-tab toggles and renders
// them — split out from loadDashboard() so toggling either button re-renders
// instantly from cached data instead of waiting on another fetch.
function renderScheduleRows() {
  if (!lastDashboardData) return;
  let rows = (lastDashboardData.rows || []).slice().sort(compareRows);
  // Session Grouping ON: make each session one contiguous block (blocks in
  // order of first appearance, rows keep their sorted order within a block)
  // so interleaved A/B sessions don't produce a header per event.
  if (sessionGroupingOn) {
    const blocks = new Map();
    rows.forEach(r => {
      if (!blocks.has(r.session)) blocks.set(r.session, []);
      blocks.get(r.session).push(r);
    });
    rows = [].concat(...blocks.values());
  }
  const sessionEtas = lastDashboardData.session_etas || {};
  lastEventId = null;
  lastSession = null;
  document.getElementById('race-table').innerHTML =
    rows.map((row, idx) => {
      let html = '';
      if (sessionGroupingOn && row.session !== lastSession) {
        const sEta = sessionEtas[row.session];
        const etaSpan = (sEta && sEta.time)
          ? '<span class="session-eta" style="color:' + etaColor(sEta.avg_delta) + '">' +
            'Final Heat: ' + etaText(sEta) + '</span>'
          : '';
        html += '<tr class="session-divider"><td colspan="16"><div class="session-divider-inner">' +
          etaSpan + sessionLabel(row.session) + '</div></td></tr>';
        lastSession = row.session;
      }
      html += renderRow(row);
      const nxt = rows[idx + 1];
      if (!nxt || String(nxt.event_id) !== String(row.event_id))
        html += breakRowsAfter(row.event_id, nxt);
      return html;
    }).join('');
  followActiveRow();
}

// ---------------------------------------------------------------------------
// BREAKS (display only; MM heat times already include them)
// ---------------------------------------------------------------------------
function breaksFor(eventId) {
  return ((lastDashboardData && lastDashboardData.breaks) || [])
    .filter(b => !b.hidden && String(b.after_event_id) === String(eventId));
}

// "HH:MM" minus N minutes -> "HH:MM" (null if no time).
function minusMinutes(hhmm, mins) {
  const m = /^(\d{1,2}):(\d{2})/.exec(hhmm || '');
  if (!m) return null;
  let t = (+m[1] * 60 + +m[2] - mins + 1440) % 1440;
  return String(Math.floor(t / 60)).padStart(2, '0') + ':' + String(t % 60).padStart(2, '0');
}

function breakText(b) {
  return 'Break' + (b.label ? ' \u00b7 ' + escHtml(b.label) : '') + ' \u00b7 ' + b.minutes + ' min';
}

function escHtml(t) {
  return String(t).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
}

function breakRowsAfter(eventId, nextRow) {
  return breaksFor(eventId).map(b => {
    const est = nextRow ? minusMinutes(projectedTimeFor(nextRow), b.minutes) : null;
    return '<tr class="break-row"><td colspan="16">\u2500\u2500 ' + breakText(b) +
      (est ? ' \u00b7 ~' + est : '') + ' \u2500\u2500' +
      '<button onclick="openBreak(' + b.id + ')">Edit</button>' +
      '<button onclick="setBreakHidden(' + b.id + ', true)">Hide</button></td></tr>';
  }).join('');
}

let editingBreakId = null;

function openBreak(id) {
  const b = id ? ((lastDashboardData && lastDashboardData.breaks) || []).find(x => x.id === id) : null;
  editingBreakId = b ? b.id : null;
  document.getElementById('br-title').textContent = b ? 'Edit Break' : '+ Add Break';
  document.getElementById('br-event').value   = b ? b.after_event_id : '';
  document.getElementById('br-minutes').value = b ? b.minutes : '';
  document.getElementById('br-label').value   = b ? (b.label || '') : '';
  document.getElementById('br-error').textContent = '';
  document.getElementById('break-overlay').classList.add('show');
  document.getElementById('br-event').focus();
}

function closeBreak() {
  document.getElementById('break-overlay').classList.remove('show');
}

function afterBreakChange() {
  loadDashboard().then(() => { if (currentView === 'reorder') renderBreaksList(); });
}

function submitBreak() {
  const errEl = document.getElementById('br-error');
  fetch('/api/schedule/break', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({
      id: editingBreakId,
      after_event_id: document.getElementById('br-event').value.trim(),
      minutes: document.getElementById('br-minutes').value.trim(),
      label: document.getElementById('br-label').value.trim()
    })
  })
  .then(r => r.json())
  .then(data => {
    if (data.ok) { closeBreak(); afterBreakChange(); }
    else errEl.textContent = data.message || 'Failed to save break.';
  })
  .catch(() => { errEl.textContent = 'Request failed.'; });
}

function setBreakHidden(id, hidden) {
  fetch('/api/schedule/break/hide', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({id: id, hidden: hidden ? 1 : 0})
  })
  .then(r => r.json())
  .then(data => { if (data.ok) afterBreakChange(); else alert('Failed to ' + (hidden ? 'hide' : 'unhide') + ' break.'); })
  .catch(() => alert('Request failed.'));
}

function renderBreaksList() {
  const el = document.getElementById('breaks-list');
  const breaks = (lastDashboardData && lastDashboardData.breaks) || [];
  if (!breaks.length) { el.innerHTML = '<span style="color:#666;">No breaks.</span>'; return; }
  el.innerHTML = '<b style="color:#b8b090;">Breaks:</b> ' + breaks.map(b =>
    '<span style="display:inline-block;margin:2px 10px 2px 0;color:#b8b090;' +
    (b.hidden ? 'opacity:0.4;text-decoration:line-through;' : '') + '">After Ev ' +
    escHtml(b.after_event_id) + ' \u00b7 ' + breakText(b) +
    (b.source === 'session_report' ? ' <span style="color:#666;">(Session Report)</span>' : '') +
    ' <button class="reorder-save" style="margin:0;padding:0 6px;" onclick="openBreak(' + b.id + ')">Edit</button>' +
    ' <button class="reorder-save" style="margin:0;padding:0 6px;' + (b.hidden ? '' : 'background:#3a1a1a;color:#ff9b6b;') +
    '" onclick="setBreakHidden(' + b.id + ', ' + (b.hidden ? 'false' : 'true') + ')">' +
    (b.hidden ? 'Unhide' : 'Hide') + '</button></span>'
  ).join('');
}

// Small P / F / TF tag from the program's heat type, so the prelims and
// finals rows of the same event+heat can be told apart at a glance.
function roundBadge(heatType) {
  const short = {'Prelims': 'P', 'Finals': 'F', 'Timed Finals': 'TF'}[heatType];
  return short ? ' <span class="badge badge-round" title="' + heatType + '">' + short + '</span>' : '';
}

// Import mismatch (Meet Program vs Session Report), see reconcile_schedule.
function flagBadge(flag) {
  if (!flag) return '';
  const t = String(flag).replace(/"/g, '&quot;');
  return ' <span class="badge badge-flag" title="' + t + '">\u26a0</span>';
}

// Returns "3 · A" when heat_label ends with a final letter, otherwise just heat number.
function heatDisplay(heat, heat_label) {
  if (!heat_label) return heat;
  const last = heat_label.trim().split(/\s+/).pop();
  if (/^[A-Z]$/i.test(last)) return heat + ' \u00b7 ' + last.toUpperCase();
  return heat;
}

// The server already applies the time source (Session Report cascade) to
// effective_start, so every screen and the ETA agree.
function projectedTimeFor(row) {
  return row.effective_start;
}

function raceNumCell(row) {
  const gapCls = row.cts_gap_flag ? ' class="gap-flag"' : '';
  if (!row.race_num_history) return '<td' + gapCls + '>—</td>';
  const nums = row.race_num_history.split('\\n');
  const lines = nums.map((n, i) =>
    i === nums.length - 1 ? n : '<span class="prior-race-num">' + n + '</span>'
  );
  return '<td' + gapCls + '>' + lines.join('<br>') + '</td>';
}

// Dolphin cell shows only the current matched number — full CTS->Dolphin
// match history (across re-swims) is available on hover, not stacked inline.
function dolphinCell(row) {
  const has = v => v !== null && v !== undefined;
  const parts = [];
  if (has(row.dolphin_race_num))  parts.push(row.dolphin_race_num);
  if (has(row.dolphin5_race_num)) parts.push(row.dolphin5_race_num);
  const val = parts.length ? parts.join('<br>') : '—';
  const history = row.dolphin_num_history ? row.dolphin_num_history.split('\\n') : [];
  const classes = [];
  if (row.dolphin_gap_flag) classes.push('gap-flag');
  if (history.length > 1) classes.push('has-history');
  const classAttr = classes.length ? ' class="' + classes.join(' ') + '"' : '';
  const titleAttr = history.length > 1 ? ' title="' + history.join('\\n').replace(/"/g, '&quot;') + '"' : '';
  return '<td' + classAttr + titleAttr + '>' + val + '</td>';
}

// GEN7 (lane has a time) vs Companion LaneIOString (lane left ON at RESET):
// both on = green, both off = red, disagree = orange. No matching post ->
// plain GEN7 green/red. A warning sign on lane 1 = several posts for this
// race, or the post's stamped heat isn't this row (hover for the posts).
function laneCells(row, hasRace) {
  const active = (hasRace && row.active_lanes != null)  // '' = race filed, no lane recorded -> all red
    ? row.active_lanes.split(',').map(Number)
    : null;
  if (active === null) return [1,2,3,4,5,6,7,8].map(() => '<td class="lane-unknown">—</td>').join('');
  const hasPost = row.lane_post_off !== null && row.lane_post_off !== undefined;
  const off = hasPost ? row.lane_post_off.split(',').filter(Boolean).map(Number) : [];
  const flag = hasPost && (row.lane_post_multi || row.lane_post_mismatch);
  const title = hasPost
    ? ' title="' + ((row.lane_post_mismatch ? 'Stamped heat differs from this row. ' : '') +
        'Lane posts: ' + (row.lane_post_info || '')).replace(/"/g, '&quot;') + '"'
    : '';
  return [1,2,3,4,5,6,7,8].map(n => {
    const gen = active.includes(n);
    let cls = gen ? 'lane-active' : 'lane-empty';
    if (hasPost && gen !== !off.includes(n)) cls = 'lane-disagree';
    const label = (flag && n === 1) ? '⚠' : n;
    return '<td class="' + cls + '"' + title + '>' + label + '</td>';
  }).join('');
}

function renderRow(row) {
  const hasRace = row.cts_race_num !== null && row.cts_race_num !== undefined;

  // Row class — pool current-heat highlights take priority over heat-one
  let cls = '';
  if      (row.is_current_p1)            cls = 'current-p1';
  else if (row.is_current_p2)            cls = 'current-p2';
  else if (String(row.heat) === '1')     cls = 'heat-one';
  else if (!hasRace)                     cls = 'unmatched';
  if (isNewRow(row)) cls += ' new-row';

  // Event — hide duplicate
  const showEv = row.event_id !== lastEventId;
  lastEventId = row.event_id;
  const evCell = '<td>' + (showEv ? row.event_id : '') + '</td>';

  // Delta
  let delta = '\u2014';
  if (row.delta_minutes !== null && row.delta_minutes !== undefined) {
    const d = row.delta_minutes;
    const rounded = Math.round(d);
    const dc = rounded > 0 ? 'late' : rounded < 0 ? 'early' : 'ontime';
    delta = '<span class="' + dc + '">' + (rounded > 0 ? '+' : '') + rounded + '</span>';
  }

  // Lane cells
  const lanes = laneCells(row, hasRace);

  // CTS # with gap flag \u2014 stacked history if there was a re-swim
  const ctsCell = raceNumCell(row);

  // Dolphin # with gap flag and hover history
  const dolCell = dolphinCell(row);

  // Finish = CTS file creation time
  let finish = '\u2014';
  if (row.cts_file_time) {
    const t = row.cts_file_time;
    finish = t.length >= 19 ? t.substring(11, 19) : t;
  }

  return '<tr class="' + cls + '" data-key="' + rowKey(row).replace(/"/g, '&quot;') + '">' +
    evCell +
    '<td>' + heatDisplay(row.heat, row.heat_label) + roundBadge(row.heat_type) + flagBadge(row.import_flag) + '</td>' +
    '<td>' + (projectedTimeFor(row) || '\u2014') + '</td>' +
    '<td>' + delta + '</td>' +
    lanes +
    ctsCell +
    dolCell +
    '<td>' + (row.cts_start_time || '\u2014') + '</td>' +
    '<td>' + finish + '</td>' +
    '</tr>';
}

// ---------------------------------------------------------------------------
// FULL LOG
// ---------------------------------------------------------------------------
function loadFullLog() {
  fetch('/api/log')
    .then(r => r.json())
    .then(data => {
      document.getElementById('log-table').innerHTML =
        (data.rows || []).map(row => {
          const time    = row.ingested_at ? row.ingested_at.substring(11, 19) : '\u2014';
          const type    = row.file_type ? row.file_type.toUpperCase() : '\u2014';
          const typeCls = row.file_type === 'cts' ? 'color:#a0c4ff' : row.file_type === 'dolphin' ? 'color:#ffd700' : '';
          let statusColor, statusText;
          if (row.status === 'error') {
            statusColor = '#ff6b6b';
            statusText  = row.error_message || 'error';
          } else if (row.status === 'pending' || row.status === 'queued') {
            statusColor = '#ffd700';
            statusText  = row.status;
          } else {
            statusColor = '#6bff6b';
            statusText  = row.status || '—';
          }
          const status = '<span style="color:' + statusColor + '">' + statusText + '</span>';
          const fname   = row.filename ? row.filename.substring(0, 40) : '\u2014';
          return '<tr>' +
            '<td>' + time + '</td>' +
            '<td style="' + typeCls + '">' + type + '</td>' +
            '<td>' + (row.source_machine ?? '\u2014') + '</td>' +
            '<td>' + (row.event_id ?? '\u2014') + '</td>' +
            '<td>' + (row.heat ?? '\u2014') + '</td>' +
            '<td>' + (row.cts_race_num ?? '\u2014') + '</td>' +
            '<td>' + (row.dolphin_race_num ?? '\u2014') + '</td>' +
            '<td>' + (row.cts_start_time ?? '\u2014') + '</td>' +
            '<td class="left" style="font-size:10px">' + fname + '</td>' +
            '<td>' + status + '</td>' +
            '</tr>';
        }).join('');
    });
}

// ---------------------------------------------------------------------------
// RESTART
// ---------------------------------------------------------------------------
function restartServer() {
  if (!confirm('Restart the server?')) return;
  const btn = document.getElementById('btn-restart');
  btn.textContent = 'Restarting...';
  btn.disabled = true;
  fetch('/admin/restart', {method: 'POST'}).catch(() => {});
  // Poll /health until the server responds again, then reload
  let attempts = 0;
  function waitForServer() {
    fetch('/health').then(r => {
      if (r.ok) { location.reload(); }
      else { if (++attempts < 30) setTimeout(waitForServer, 1000); else location.reload(); }
    }).catch(() => {
      if (++attempts < 30) setTimeout(waitForServer, 1000); else location.reload();
    });
  }
  setTimeout(waitForServer, 2000); // give the old process 2s to exit first
}

// ---------------------------------------------------------------------------
// REORDER
// ---------------------------------------------------------------------------
let reorderRows = [];

function loadReorderView() {
  fetch('/api/dashboard?include_hidden=1')
    .then(r => r.json())
    .then(data => {
      reorderRows = (data.rows || []).map(r => ({
        id:         r.schedule_id,
        event_id:   r.event_id,
        heat:       r.heat,
        event_name: r.event_name,
        projected:  r.effective_start,
        cts_race_num: r.cts_race_num,
        hidden:     !!r.hidden,
      }));
      renderReorderTable();
      if (!lastDashboardData) lastDashboardData = {rows: [], breaks: []};
      lastDashboardData.breaks = data.breaks || [];
      renderBreaksList();
    });
}

let dragSrcIndex = null;

function renderReorderTable() {
  document.getElementById('reorder-table').innerHTML = reorderRows.map((row, i) => {
    return '<tr draggable="true" data-index="' + i + '" ' +
      'ondragstart="onDragStart(event,' + i + ')" ' +
      'ondragover="onDragOver(event)" ' +
      'ondragleave="onDragLeave(event)" ' +
      'ondrop="onDrop(event,' + i + ')" ' +
      'ondragend="onDragEnd(event)"' +
      (row.hidden ? ' style="opacity:0.4;text-decoration:line-through;"' : '') + '>' +
      '<td><span class="drag-handle">&#9776;</span></td>' +
      '<td class="left">' + row.event_id + '</td>' +
      '<td>' + heatDisplay(row.heat, row.heat_label) + '</td>' +
      '<td class="left">' + (row.event_name || '\u2014') + '</td>' +
      '<td>' + (row.projected || '\u2014') + '</td>' +
      '<td>' + (row.cts_race_num ?? '\u2014') + '</td>' +
      '<td><button class="reorder-save" style="margin:0;padding:2px 10px;' +
        (row.hidden ? '' : 'background:#3a1a1a;color:#ff9b6b;') + '" ' +
        'onclick="toggleHeatHidden(' + i + ')">' + (row.hidden ? 'Unhide' : 'Hide') + '</button></td>' +
      '</tr>';
  }).join('');
}

// Hide/unhide in place (keeps any unsaved drag order on screen).
function toggleHeatHidden(i) {
  const row = reorderRows[i];
  const hidden = !row.hidden;
  fetch('/api/schedule/hide', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({id: row.id, hidden: hidden ? 1 : 0})
  })
  .then(r => r.json())
  .then(data => {
    if (data.ok) { row.hidden = hidden; renderReorderTable(); }
    else alert(data.message || 'Failed.');
  })
  .catch(() => alert('Request failed.'));
}

function onDragStart(e, i) {
  dragSrcIndex = i;
  e.dataTransfer.effectAllowed = 'move';
}

function onDragOver(e) {
  e.preventDefault();
  e.dataTransfer.dropEffect = 'move';
  e.currentTarget.classList.add('drag-over');
}

function onDragLeave(e) {
  e.currentTarget.classList.remove('drag-over');
}

function onDrop(e, i) {
  e.preventDefault();
  e.currentTarget.classList.remove('drag-over');
  if (dragSrcIndex === null || dragSrcIndex === i) return;
  const moved = reorderRows.splice(dragSrcIndex, 1)[0];
  reorderRows.splice(i, 0, moved);
  dragSrcIndex = null;
  renderReorderTable();
}

function onDragEnd(e) {
  dragSrcIndex = null;
  document.querySelectorAll('#reorder-table tr').forEach(r => r.classList.remove('drag-over'));
}

function saveReorder() {
  fetch('/api/schedule/reorder', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ordered_ids: reorderRows.map(r => r.id)})
  })
  .then(r => r.json())
  .then(() => loadReorderView());
}

function sortByEventHeat() {
  reorderRows.sort((a, b) => {
    const evA = parseFloat(a.event_id) || 0;
    const evB = parseFloat(b.event_id) || 0;
    if (evA !== evB) return evA - evB;
    const hA = parseFloat(a.heat) || 0;
    const hB = parseFloat(b.heat) || 0;
    return hA - hB;
  });
  renderReorderTable();
  saveReorder();
}

// ---------------------------------------------------------------------------
// HISTORY  (reads from snapshot .db files)
// ---------------------------------------------------------------------------
let historyMeetId   = null;
let historySnapFile = null;

function loadSnapshots() {
  fetch('/api/snapshots')
    .then(r => r.json())
    .then(snaps => {
      const sel  = document.getElementById('history-snapshot-select');
      const prev = sel.value;
      sel.innerHTML = '<option value="">-- Select a snapshot --</option>';
      snaps.forEach(s => {
        if (!s.exists) return;
        const opt = document.createElement('option');
        opt.value = s.snapshot_file;
        opt.dataset.meetId = s.meet_id || '';
        const kb   = s.size_bytes ? ' (' + Math.round(s.size_bytes / 1024) + ' KB)' : '';
        const name = s.meet_name ? s.meet_name + '  \u2014  ' : '';
        opt.textContent = name + s.local_time + kb;
        sel.appendChild(opt);
      });
      if (prev) { sel.value = prev; onSnapshotChange(prev); }
    });
}

function onSnapshotChange(filename) {
  historySnapFile = filename || null;
  historyMeetId   = null;
  document.getElementById('history-table').innerHTML = '';
  document.getElementById('history-meet-info').textContent = '';
  document.getElementById('btn-export-csv').disabled = true;
  if (!filename) return;

  const sel    = document.getElementById('history-snapshot-select');
  const meetId = sel.options[sel.selectedIndex].dataset.meetId;
  if (meetId) loadHistoryDashboard(meetId);
}

// History sort: 'schedule' (server order: session, then schedule position)
// or 'eventheat' (event number, then heat). Stable sort keeps re-swim
// attempts in their original order. Display only; CSV export is unchanged.
let historySortMode = localStorage.getItem('history_sort_mode') || 'schedule';
function updateHistorySortButton() {
  const b = document.getElementById('btn-history-sort');
  if (b) b.textContent = 'Sort: ' + (historySortMode === 'eventheat' ? 'Event/Heat' : 'Schedule');
}
function toggleHistorySort() {
  historySortMode = historySortMode === 'eventheat' ? 'schedule' : 'eventheat';
  localStorage.setItem('history_sort_mode', historySortMode);
  updateHistorySortButton();
  if (historyMeetId) loadHistoryDashboard(historyMeetId);
}
setTimeout(updateHistorySortButton, 0);

function loadHistoryDashboard(meetId) {
  if (!meetId || !historySnapFile) {
    document.getElementById('history-table').innerHTML = '';
    document.getElementById('history-meet-info').textContent = '';
    document.getElementById('btn-export-csv').disabled = true;
    historyMeetId = null;
    return;
  }
  historyMeetId = meetId;
  fetch('/api/snapshots/' + encodeURIComponent(historySnapFile) +
        '/dashboard/' + encodeURIComponent(meetId))
    .then(r => r.json())
    .then(data => {
      const meet = data.meet || {};
      document.getElementById('history-meet-info').textContent =
        [meet.location, meet.meet_date].filter(Boolean).join(' \u2014 ');
      document.getElementById('btn-export-csv').disabled = false;
      let lastEv = null;
      let hRows = (data.rows || []).slice();
      if (historySortMode === 'eventheat') {
        hRows.sort((a, b) =>
          ((parseFloat(a.event_id) || 0) - (parseFloat(b.event_id) || 0)) ||
          ((parseFloat(a.heat) || 0) - (parseFloat(b.heat) || 0)));
      }
      document.getElementById('history-table').innerHTML =
        hRows.map(row => {
          const hasRace = row.cts_race_num !== null && row.cts_race_num !== undefined;
          let cls = String(row.heat) === '1' ? 'heat-one' : (!hasRace ? 'unmatched' : '');
          const showEv = row.event_id !== lastEv;
          lastEv = row.event_id;
          let delta = '\u2014';
          if (row.delta_minutes !== null && row.delta_minutes !== undefined) {
            const rounded = Math.round(row.delta_minutes);
            const dc = rounded > 0 ? 'late' : rounded < 0 ? 'early' : 'ontime';
            delta = '<span class="' + dc + '">' + (rounded > 0 ? '+' : '') + rounded + '</span>';
          }
          const lanes = laneCells(row, hasRace);
          const ctsCell = raceNumCell(row);
          const dolCell = dolphinCell(row);
          const datasetCell = '<td>' + (row.dolphin_dataset ?? '\u2014') + '</td>';
          const finish = row.cts_file_time
            ? (row.cts_file_time.length >= 19 ? row.cts_file_time.substring(11,19) : row.cts_file_time)
            : '\u2014';
          return '<tr class="' + cls + '">' +
            '<td class="left">' + (showEv ? row.event_id : '') + '</td>' +
            '<td>' + heatDisplay(row.heat, row.heat_label) + '</td>' +
            '<td>' + (row.effective_start || '\u2014') + '</td>' +
            '<td>' + delta + '</td>' +
            lanes + ctsCell + dolCell + datasetCell +
            '<td>' + (row.cts_start_time || '\u2014') + '</td>' +
            '<td>' + finish + '</td>' +
            '</tr>';
        }).join('');
    });
}

function exportHistoryCSV() {
  if (!historyMeetId || !historySnapFile) return;
  const btn = document.getElementById('btn-export-csv');
  btn.textContent = 'Exporting...';
  btn.disabled = true;
  fetch('/api/snapshots/' + encodeURIComponent(historySnapFile) +
        '/export/' + encodeURIComponent(historyMeetId), {method: 'POST'})
    .then(r => r.json())
    .then(data => {
      btn.textContent = 'Export CSV';
      btn.disabled = false;
      alert('Exported to: ' + (data.exported || 'unknown path'));
    })
    .catch(() => { btn.textContent = 'Export CSV'; btn.disabled = false; });
}

// ---------------------------------------------------------------------------
// TRENDS
// ---------------------------------------------------------------------------
function loadTrends() {
  fetch('/api/trends')
    .then(r => r.json())
    .then(data => {
      if (data.error) {
        document.getElementById('trends-table').innerHTML =
          '<tr><td colspan="13" style="color:#888;padding:14px">' + data.error + '</td></tr>';
        return;
      }

      // Summary cell: one square per lane — green=present, red=missed, gray=inactive
      function summaryCell(active, arr) {
        const squares = [1,2,3,4,5,6,7,8].map(lane => {
          if (!active.includes(lane))
            return '<span style="display:inline-block;width:9px;height:9px;margin:0 1px;border-radius:2px;background:#2a2a2a;"></span>';
          const idx = lane - 1;
          const missed = idx < arr.length && arr[idx] === null;
          const color = missed ? '#ff4444' : '#44bb44';
          return '<span style="display:inline-block;width:9px;height:9px;margin:0 1px;border-radius:2px;background:' + color + ';"></span>';
        }).join('');
        return '<td style="white-space:nowrap">' + squares + '</td>';
      }

      let lastEvent = null;
      document.getElementById('trends-table').innerHTML =
        (data.rows || []).map(row => {
          const active  = row.active  || [];
          const off     = row.off     || [];
          const btnA    = row.btn_a   || [];
          const btnB    = row.btn_b   || [];
          const watchA  = row.watch_a || [];
          const watchB  = row.watch_b || [];
          const watchC  = row.watch_c || [];
          const hasDolphin = row.has_dolphin;
          const showEv = row.event_id !== lastEvent;
          lastEvent = row.event_id;

          function watchCell(active, arr, hasData) {
            if (!hasData) return '<td style="color:#333">\u2014</td>';
            return summaryCell(active, arr);
          }

          return '<tr>' +
            '<td>' + (showEv ? row.event_id : '') + '</td>' +
            '<td>' + heatDisplay(row.heat || '\u2014', row.heat_label) + '</td>' +
            summaryCell(active, off) +
            summaryCell(active, btnA) +
            summaryCell(active, btnB) +
            watchCell(active, watchA, hasDolphin) +
            watchCell(active, watchB, hasDolphin) +
            '</tr>';
        }).join('');
    });
}

// ---------------------------------------------------------------------------
// HARVESTED TIMES
// ---------------------------------------------------------------------------
const HARVESTED_SOURCES = [
  ['touchpad',  'Touchpad'],
  ['button_a',  'Button A'],
  ['button_b',  'Button B'],
  ['dolphin_a', 'Dolphin A'],
  ['dolphin_b', 'Dolphin B'],
  ['dolphin_c', 'Dolphin C'],
];

let harvestedHiddenCols = new Set(
  (localStorage.getItem('harvested_hidden_cols') || '').split(',').filter(Boolean)
);
// Which columns have at least one value in the most recently fetched rows --
// recomputed on every load, not persisted. A column with zero data is hidden
// regardless of the manual checkbox (nothing to show), but the checkbox
// itself still reflects the user's own preference so a column that later
// starts getting data reappears on its own, no re-toggling needed.
let harvestedColHasData = {};

function applyHarvestedColVisibility() {
  const wrap = document.getElementById('harvested-table-wrap');
  HARVESTED_SOURCES.forEach(([col]) => {
    const hide = harvestedHiddenCols.has(col) || harvestedColHasData[col] === false;
    wrap.classList.toggle('hide-' + col, hide);
  });
}

function toggleHarvestedCol(col, visible) {
  if (visible) harvestedHiddenCols.delete(col);
  else harvestedHiddenCols.add(col);
  localStorage.setItem('harvested_hidden_cols', Array.from(harvestedHiddenCols).join(','));
  applyHarvestedColVisibility();
}

function renderHarvestedColToggles() {
  document.getElementById('harvested-col-toggles').innerHTML =
    '<span style="color:#888;letter-spacing:1px;font-size:10px;">COLUMNS</span>' +
    HARVESTED_SOURCES.map(([col, label]) => {
      const checked = harvestedHiddenCols.has(col) ? '' : 'checked';
      const noData = harvestedColHasData[col] === false;
      const dimStyle = noData ? 'color:#555' : '';
      return '<label style="display:flex;align-items:center;gap:4px;cursor:pointer;' + dimStyle + '">' +
        '<input type="checkbox" ' + checked + ' onchange="toggleHarvestedCol(\\'' + col + '\\', this.checked)">' +
        label + (noData ? ' <span style="font-size:9px;">(no data)</span>' : '') + '</label>';
    }).join('');
}

function loadHarvestedTimes() {
  fetch('/api/harvested-times')
    .then(r => r.json())
    .then(data => {
      if (data.error) {
        document.getElementById('harvested-table').innerHTML =
          '<tr><td colspan="13" style="color:#888;padding:14px">' + data.error + '</td></tr>';
        return;
      }

      const rows = data.rows || [];
      HARVESTED_SOURCES.forEach(([col]) => {
        harvestedColHasData[col] = rows.some(r => r.sources[col] != null);
      });
      renderHarvestedColToggles();
      applyHarvestedColVisibility();

      const SOURCE_TAGS = { touchpad: 'pad', buttons: 'buttons', dolphin: 'Dolphin' };

      let lastEvent = null;
      document.getElementById('harvested-table').innerHTML =
        rows.map(row => {
          const showEv = row.event_id !== lastEvent;
          lastEvent = row.event_id;
          const cells = HARVESTED_SOURCES.map(([src]) => {
            const v = row.sources[src];
            if (v == null) return '<td class="col-' + src + '"><span style="color:#333">\\u2014</span></td>';
            const dev = row.deviations[src];
            const devStr = dev == null ? '' :
              '<br><span style="font-size:9px;color:#888">' + (dev > 0 ? '+' : '') + dev.toFixed(2) + '</span>';
            // Agreement is against the rule-adjudicated official time, not the
            // plain average -- same 0.30s threshold as the rulebook's own
            // malfunction indicator (102.23.4.C(1)), reused rather than
            // inventing a separate tolerance.
            let agreeClass = '';
            if (row.official_time != null) {
              agreeClass = Math.abs(v - row.official_time) < 0.30 ? ' cell-agree' : ' cell-disagree';
            }
            return '<td class="col-' + src + agreeClass + '">' + v.toFixed(2) + devStr + '</td>';
          }).join('');

          const officialCell = row.official_time == null
            ? '<span style="color:#333">\\u2014</span>'
            : row.official_time.toFixed(2) + '<br><span style="font-size:9px;color:#888">' +
              (SOURCE_TAGS[row.official_source] || row.official_source) + '</span>';

          const confidenceCell = row.flagged
            ? '<span style="color:#ff6b6b">&#9679; Check</span><br><span style="font-size:9px;color:#888">' +
              row.flags.map(escapeHtml).join('<br>') + '</span>'
            : (row.official_time == null
                ? '<span style="color:#555">&#9679; N/A</span>'
                : '<span style="color:#6bff6b">&#9679; OK</span>');

          return '<tr>' +
            '<td>' + (showEv ? row.event_id : '') + '</td>' +
            '<td>' + heatDisplay(row.heat || '\\u2014', row.heat_label) + '</td>' +
            '<td>' + row.lane + '</td>' +
            '<td>' + officialCell + '</td>' +
            '<td>' + confidenceCell + '</td>' +
            cells +
            '<td>' + row.average.toFixed(2) + '</td>' +
            '<td>' + row.max_deviation.toFixed(2) + '</td>' +
            '</tr>';
        }).join('');
    })
    .catch(() => {});
}

// ---------------------------------------------------------------------------
// CHECKLIST
// ---------------------------------------------------------------------------

function escapeHtml(s) {
  const div = document.createElement('div');
  div.textContent = s;
  return div.innerHTML;
}

function renderNoteLines(text) {
  const lines = text.split('\\n');
  let html = '';
  let bullets = [];
  const flushBullets = () => {
    if (bullets.length) {
      html += '<ul class="checklist-note-list">' +
        bullets.map(l => '<li>' + escapeHtml(l) + '</li>').join('') + '</ul>';
      bullets = [];
    }
  };
  lines.forEach(line => {
    if (line.startsWith('- ')) {
      bullets.push(line.slice(2));
    } else {
      flushBullets();
      html += '<div>' + escapeHtml(line) + '</div>';
    }
  });
  flushBullets();
  return html;
}

function loadChecklist() {
  fetch('/api/checklist')
    .then(r => r.json())
    .then(data => {
      document.getElementById('checklist-no-meet').style.display = data.meet ? 'none' : '';
      const items = data.items || [];
      const tbody = document.getElementById('checklist-table');
      tbody.innerHTML = items.map(item => {
        const checkbox = '<input type="checkbox" ' + (item.checked ? 'checked' : '') +
          (data.meet ? '' : ' disabled') +
          ' onchange="toggleChecklistItem(' + item.id + ', this.checked)">';
        const manualTag = item.category === 'manual'
          ? '<span class="checklist-item-manual">MANUAL</span>' : '';
        const noteLine = item.notes
          ? '<div class="checklist-item-note">' + renderNoteLines(item.notes) + '</div>' : '';
        let status = '<span style="color:#555">—</span>';
        if (item.category === 'auto') {
          const cls = item.auto_status === 'ok' ? 'ok'
                    : item.auto_status === 'fail' ? 'fail' : 'unknown';
          const label = item.auto_detail || (
            cls === 'unknown' ? 'Unknown' : cls === 'ok' ? 'OK' : 'Failed'
          );
          const lines = label.split('\\n');
          // A line may start with [ok]/[fail]/[unknown] (see checklist._line)
          // to get its own dot; untagged lines render as plain text.
          const renderLine = l => {
            const m = l.match(/^\\[(ok|fail|unknown)\\] (.*)$/);
            return m ? '<span class="cl-dot ' + m[1] + '"></span>' + escapeHtml(m[2]) : escapeHtml(l);
          };
          // Dotted lines drop the list bullet -- the dot is the marker.
          const liOpen = l => /^\\[(ok|fail|unknown)\\] /.test(l) ? '<li class="has-dot">' : '<li>';
          // Lines starting "  - " nest as sub-bullets under the previous line.
          let listHtml = '';
          lines.forEach((l, i) => {
            const sub = l.startsWith('  - ');
            const prevSub = i > 0 && lines[i - 1].startsWith('  - ');
            if (sub && !prevSub) listHtml += '<ul class="checklist-detail-sublist">';
            if (!sub && prevSub) listHtml += '</ul></li>';
            else if (!sub && i > 0) listHtml += '</li>';
            listHtml += sub ? liOpen(l.slice(4)) + renderLine(l.slice(4)) + '</li>' : liOpen(l) + renderLine(l);
          });
          if (lines.length && lines[lines.length - 1].startsWith('  - ')) listHtml += '</ul>';
          listHtml += '</li>';
          const body = lines.length > 1
            ? '<ul class="checklist-detail-list">' + listHtml + '</ul>'
            : renderLine(label);
          // Multi-entry rows already show a dot per line, so skip the overall one.
          const hasLineDots = lines.length > 1 || /^\\[(ok|fail|unknown)\\] /.test(label);
          const mainDot = hasLineDots ? '' : '<span class="cl-dot ' + cls + '"></span>';
          status = '<span class="checklist-status">' + mainDot + body + '</span>';
        }
        return '<tr>' +
          '<td>' + checkbox + '</td>' +
          '<td class="left"><div class="checklist-item-label">' + item.label + manualTag +
            '</div>' + noteLine + '</td>' +
          '<td class="left">' + status + '</td>' +
          '</tr>';
      }).join('');
    })
    .catch(() => {});
  loadChecklistNotes();
}

function toggleChecklistItem(itemId, checked) {
  fetch('/api/checklist/check', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ item_id: itemId, checked: checked })
  }).catch(() => {});
}

function loadChecklistNotes() {
  fetch('/api/checklist/notes')
    .then(r => r.json())
    .then(data => {
      const notes = data.notes || [];
      const list = document.getElementById('checklist-notes-list');
      if (!notes.length) {
        list.innerHTML = '<div style="color:#555;font-size:11px;">No notes yet.</div>';
        return;
      }
      list.innerHTML = notes.map(n =>
        '<div class="checklist-note-row">' +
          '<div class="checklist-note-text">' + escapeHtml(n.note_text) + '</div>' +
          '<div class="checklist-note-meta">' + n.created_at +
            ' <button class="checklist-note-del" onclick="deleteChecklistNote(' + n.id + ')" title="Remove">&times;</button>' +
          '</div>' +
        '</div>'
      ).join('');
    })
    .catch(() => {});
}

function addChecklistNote() {
  const input = document.getElementById('checklist-note-input');
  const text = input.value.trim();
  if (!text) return;
  fetch('/api/checklist/notes', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ text: text })
  })
    .then(r => r.json())
    .then(() => {
      input.value = '';
      loadChecklistNotes();
    })
    .catch(() => {});
}

function deleteChecklistNote(noteId) {
  fetch('/api/checklist/notes/' + noteId, { method: 'DELETE' })
    .then(() => loadChecklistNotes())
    .catch(() => {});
}

// ---------------------------------------------------------------------------
// OBS CONTROL
// ---------------------------------------------------------------------------

function loadObsStatus() {
  fetch('/api/obs/status')
    .then(r => r.json())
    .then(data => {
      _renderObsInstance(1, data.obs1, data.configs && data.configs['1']);
      _renderObsInstance(2, data.obs2, data.configs && data.configs['2']);
      _renderObsSched(1, data.scheduled && data.scheduled['1']);
      _renderObsSched(2, data.scheduled && data.scheduled['2']);
      _renderObsSettingsAt(1, data.settings_at && data.settings_at['1']);
      _renderObsSettingsAt(2, data.settings_at && data.settings_at['2']);
    })
    .catch(() => {});
}

function _renderObsInstance(num, status, cfg) {
  const connDot     = document.getElementById('obs' + num + '-conn-dot');
  const connLabel   = document.getElementById('obs' + num + '-conn-label');
  const streamDot   = document.getElementById('obs' + num + '-stream-dot');
  const streamLabel = document.getElementById('obs' + num + '-stream-label');

  // Populate host from server config (only if user hasn't typed in the field)
  if (cfg) {
    const hostEl = document.getElementById('obs' + num + '-host');
    if (hostEl && !hostEl.dataset.edited) hostEl.value = cfg.host || 'localhost';
  }

  if (!status || !status.connected) {
    connDot.className     = 'obs-dot off';
    connLabel.textContent = status && status.error
      ? 'Offline \u2014 ' + status.error.substring(0, 50)
      : 'Offline';
    connLabel.style.color = '#888';
    streamDot.className     = 'obs-dot off';
    streamLabel.textContent = '--';
    streamLabel.style.color = '#888';
    return;
  }

  connDot.className     = 'obs-dot ok';
  connLabel.textContent = 'Connected' + (status.obs_version ? '  v' + status.obs_version : '');
  connLabel.style.color = '#6bff6b';

  if (status.streaming) {
    streamDot.className     = 'obs-dot live';
    streamLabel.textContent = 'LIVE';
    streamLabel.style.color = '#e94560';
  } else {
    streamDot.className     = 'obs-dot warn';
    streamLabel.textContent = 'Idle';
    streamLabel.style.color = '#ffd700';
  }
}

function _renderObsSettingsAt(num, t) {
  const msg = document.getElementById('obs' + num + '-settings-msg');
  if (!msg) return;
  // Only update the timestamp line; don't clobber a freshly-set status message
  if (t && !msg._userMsg) {
    msg.textContent = 'Last applied: ' + t;
    msg.style.color = '#555';
  }
}

function _renderObsSched(num, fireTime) {
  const label     = document.getElementById('obs' + num + '-sched-label');
  const cancelBtn = document.getElementById('obs' + num + '-cancel-btn');
  if (fireTime) {
    label.textContent   = 'Stream starts at ' + fireTime;
    cancelBtn.style.display = '';
  } else {
    label.textContent   = '';
    cancelBtn.style.display = 'none';
  }
}

function obsSaveConfig(num) {
  const host = document.getElementById('obs' + num + '-host').value.trim();
  const pass = document.getElementById('obs' + num + '-pass').value;
  const body = {};
  body['obs' + num] = { host: host, password: pass };
  fetch('/api/obs/config', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify(body)
  }).then(() => loadObsStatus());
}

// Mark host fields as user-edited so auto-populate never overwrites them
['obs1-host','obs2-host'].forEach(function(id) {
  const el = document.getElementById(id);
  if (el) el.addEventListener('input', function() { el.dataset.edited = '1'; });
});

function obsApplySettings(num) {
  const url = document.getElementById('obs' + num + '-url').value.trim();
  const key = document.getElementById('obs' + num + '-key').value.trim();
  const msg = document.getElementById('obs' + num + '-settings-msg');
  if (!url) { msg.textContent = 'RTMP URL is required.'; msg.style.color = '#ff6b6b'; return; }
  msg.textContent = 'Applying...'; msg.style.color = '#888';
  msg._userMsg = true;
  fetch('/api/obs/stream_settings', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ instance: num, url: url, key: key })
  })
  .then(r => r.json())
  .then(data => {
    if (data.ok) {
      msg.textContent = 'Settings applied.'; msg.style.color = '#6bff6b';
    } else {
      msg.textContent = data.error || 'Failed.'; msg.style.color = '#ff6b6b';
    }
    setTimeout(() => { msg._userMsg = false; loadObsStatus(); }, 3000);
  })
  .catch(() => {
    msg.textContent = 'Request failed.'; msg.style.color = '#ff6b6b';
    setTimeout(() => { msg._userMsg = false; }, 3000);
  });
}

function obsStartNow(num) {
  const msg = document.getElementById('obs' + num + '-start-msg');
  msg.textContent = 'Switching to Intro...'; msg.style.color = '#888';
  fetch('/api/obs/start', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ instance: num })
  })
  .then(r => r.json())
  .then(data => {
    if (data.ok) {
      msg.textContent = 'Stream started.'; msg.style.color = '#6bff6b';
    } else {
      msg.textContent = data.error || 'Failed.'; msg.style.color = '#ff6b6b';
    }
    loadObsStatus();
  })
  .catch(() => { msg.textContent = 'Request failed.'; msg.style.color = '#ff6b6b'; });
}

function obsSetSchedule(num) {
  const t      = document.getElementById('obs' + num + '-sched-time').value;
  const offset = parseInt(document.getElementById('obs' + num + '-offset').value, 10) || 10;
  const label  = document.getElementById('obs' + num + '-sched-label');
  if (!t) { label.textContent = 'Enter a time first.'; label.style.color = '#ff6b6b'; return; }
  fetch('/api/obs/schedule', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ instance: num, time: t, offset_minutes: offset })
  })
  .then(r => r.json())
  .then(data => {
    if (data.error) {
      label.textContent = 'Error: ' + data.error; label.style.color = '#ff6b6b';
    } else {
      label.style.color = '#ffd700';
      loadObsStatus();
    }
  })
  .catch(() => { label.textContent = 'Request failed.'; label.style.color = '#ff6b6b'; });
}

function obsCancelSchedule(num) {
  fetch('/api/obs/schedule', {
    method: 'DELETE',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ instance: num })
  }).then(() => loadObsStatus());
}

// ---------------------------------------------------------------------------
// DOLPHIN5 CONTROL
// ---------------------------------------------------------------------------

let dolphin5MsgAgeTimers = { 1: null, 2: null };

function loadDolphin5Status() {
  loadAhkImportMode();
  fetch('/api/dolphin5/status')
    .then(r => r.json())
    .then(data => {
      dolphin5Running = data.running;
      const btn = document.getElementById('dolphin5-toggle');
      btn.textContent = data.running ? 'ON' : 'OFF';
      btn.style.background = data.running ? '#1a4a1a' : '#4a1a1a';
      btn.style.color = data.running ? '#6bff6b' : '#ff6b6b';
      const label = document.getElementById('dolphin5-running-label');
      label.textContent = data.running ? 'Following GEN7' : 'Not sending to Dolphin5';
      label.style.color = data.running ? '#6bff6b' : '#888';
      _renderDolphin5Pool(1, data.pool1, data.configs && data.configs['1']);
      _renderDolphin5Pool(2, data.pool2, data.configs && data.configs['2']);
    })
    .catch(() => {});
}

function _renderDolphin5Pool(num, status, cfg) {
  const prefix = 'dolphin5-' + num + '-';

  if (cfg) {
    const hostEl = document.getElementById(prefix + 'host');
    const portEl = document.getElementById(prefix + 'port');
    if (hostEl && !hostEl.dataset.edited) hostEl.value = cfg.host || '';
    if (portEl && !portEl.dataset.edited) portEl.value = cfg.port || '';
  }

  const connDot   = document.getElementById(prefix + 'conn-dot');
  const connLabel = document.getElementById(prefix + 'conn-label');
  if (!status || !status.connected) {
    connDot.className     = 'obs-dot off';
    connLabel.textContent = 'Offline';
    connLabel.style.color = '#888';
  } else {
    connDot.className     = 'obs-dot ok';
    connLabel.textContent = 'Connected';
    connLabel.style.color = '#6bff6b';
  }

  const sentEl = document.getElementById(prefix + 'sent');
  sentEl.textContent = (status && status.last_sent_event_index != null)
    ? ('event ' + status.last_sent_event_index + ' / heat ' + status.last_sent_heat)
    : '—';

  const seenEl = document.getElementById(prefix + 'seen');
  seenEl.textContent = (status && (status.last_seen_event_index != null || status.last_seen_event_number != null))
    ? ('index ' + (status.last_seen_event_index || '—') + ' / number ' + (status.last_seen_event_number || '—'))
    : '—';

  const msgEl = document.getElementById(prefix + 'last-msg');
  msgEl.textContent = (status && status.last_message) ? status.last_message : '—';

  clearInterval(dolphin5MsgAgeTimers[num]);
  dolphin5MsgAgeTimers[num] = (status && status.last_message_at)
    ? startAgeTicker(status.last_message_at, prefix + 'last-msg-age')
    : null;
  if (!status || !status.last_message_at) {
    document.getElementById(prefix + 'last-msg-age').textContent = '';
  }
}

// Mark host/port fields as user-edited so auto-populate never overwrites them mid-typing
['dolphin5-1-host','dolphin5-1-port','dolphin5-2-host','dolphin5-2-port'].forEach(function(id) {
  const el = document.getElementById(id);
  if (el) el.addEventListener('input', function() { el.dataset.edited = '1'; });
});

function dolphin5SaveConfig(num) {
  const host = document.getElementById('dolphin5-' + num + '-host').value.trim();
  const port = document.getElementById('dolphin5-' + num + '-port').value.trim();
  const body = {};
  body['pool' + num] = { host: host, port: port };
  fetch('/api/dolphin5/config', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify(body)
  }).then(() => {
    // Allow auto-populate to reflect the just-saved value again
    document.getElementById('dolphin5-' + num + '-host').dataset.edited = '';
    document.getElementById('dolphin5-' + num + '-port').dataset.edited = '';
    loadDolphin5Status();
  });
}

function dolphin5LoadEvents(num) {
  if (!confirm('Pool ' + num + ': CLEAR all Dolphin5 events and load events 1-200 + 999 (1 heat each)?\\n\\n' +
               'Only do this when NO race is running or displayed in the Dolphin5 Live view ' +
               '-- Dolphin5 can crash otherwise.')) return;
  const label = document.getElementById('dolphin5-' + num + '-load-label');
  label.textContent = 'Loading...';
  fetch('/api/dolphin5/pool' + num + '/load_events', { method: 'POST' })
    .then(r => r.json())
    .then(d => { label.textContent = d.message; label.style.color = d.ok ? '#4caf50' : '#f44336'; })
    .catch(e => { label.textContent = 'Request failed: ' + e; label.style.color = '#f44336'; });
}

function dolphin5LoadProgram(num) {
  if (!confirm('Pool ' + num + ': CLEAR all Dolphin5 events and load every event from the Meet Program + 999?\\n\\n' +
               'Only do this when NO race is running or displayed in the Dolphin5 Live view ' +
               '-- Dolphin5 can crash otherwise.')) return;
  const label = document.getElementById('dolphin5-' + num + '-load-label');
  label.textContent = 'Loading...';
  fetch('/api/dolphin5/pool' + num + '/load_program_events', { method: 'POST' })
    .then(r => r.json())
    .then(d => { label.textContent = d.message; label.style.color = d.ok ? '#4caf50' : '#f44336'; })
    .catch(e => { label.textContent = 'Request failed: ' + e; label.style.color = '#f44336'; });
}

let dolphin5Running = null;

// Per mode: label text, label colour, dot / selected-button colour, (unused) background.
const AHK_MODE_STYLE = {
  none:       ['AHK leaves Meet Manager alone',                 '#ef5350', '#ef5350', '#2e1414'],
  dolphin:    ['Meet Manager pulls Dolphin only',               '#888',    '#4a6fa5', '#16202e'],
  both:       ['Meet Manager pulls CTS + Dolphin',              '#ffb74d', '#ffb74d', '#2e2410'],
  adjudicate: ['Meet Manager pulls CTS + Dolphin, adjudicates', '#ff8a65', '#ff7043', '#2e1810'],
};

function loadAhkImportMode() {
  fetch('/api/ahk/import_mode')
    .then(r => r.json())
    .then(data => {
      [1, 2].forEach(pool => {
        const mode = data.modes[String(pool)];
        const st = AHK_MODE_STYLE[mode] || AHK_MODE_STYLE.dolphin;
        document.querySelectorAll('.ahk-mode-btn[data-pool="' + pool + '"]').forEach(b => {
          const on = b.dataset.mode === mode;
          b.style.background = on ? st[2] : '';
          b.style.color = on ? '#111' : '';
          b.style.fontWeight = on ? 'bold' : '';
        });
        const label = document.getElementById('ahk-cts-label-' + pool);
        label.textContent = st[0];
        label.style.color = st[1];
        const dot = document.getElementById('ahk-cts-dot-' + pool);
        dot.className = 'obs-dot';
        dot.style.background = st[2];
        const lp = data.last_poll[String(pool)];
        document.getElementById('ahk-poll-' + pool).textContent =
          lp ? lp.at.replace('T', ' ') + ' from ' + lp.ip : 'never (since server start)';
      });
      const um = data.last_poll.unmatched;
      document.getElementById('ahk-poll-unmatched').textContent = um
        ? '⚠ AHK at ' + um.ip + ' (' + um.at.replace('T', ' ') + ") matches neither pool's Dolphin5 host, so it got No MM."
        : '';
    })
    .catch(() => {});
}

function ahkSetMode(pool, mode) {
  fetch('/api/ahk/import_mode', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ pool: pool, mode: mode })
  }).then(() => loadAhkImportMode());
}

function dolphin5Toggle() {
  if (dolphin5Running && !confirm('Turn Dolphin5 TCP control OFF?\\n\\n' +
      'Both pools stop following GEN7 until it is turned back on.')) return;
  fetch(dolphin5Running ? '/api/dolphin5/stop' : '/api/dolphin5/start', { method: 'POST' })
    .then(() => loadDolphin5Status());
}

// ---------------------------------------------------------------------------
// PA ANNOUNCER
// ---------------------------------------------------------------------------

let annState = {enabled: null, reset_duck: null};

function _annBtn(id, on) {
  const b = document.getElementById(id);
  b.textContent = on ? 'ON' : 'OFF';
  b.style.background = on ? '#1a4a1a' : '#4a1a1a';
  b.style.color = on ? '#6bff6b' : '#ff6b6b';
}

function _annSet(id, text) { const el = document.getElementById(id); if (el) el.textContent = text; }

function loadAnnouncerStatus() {
  fetch('/api/announcer/status')
    .then(r => r.json())
    .then(d => {
      annState.enabled = d.enabled; annState.reset_duck = d.reset_duck;
      _annBtn('ann-enabled-btn', d.enabled);
      _annBtn('ann-duck-btn', d.reset_duck);
      const h = d.helper || {};
      const dot = document.getElementById('ann-dot'), on = document.getElementById('ann-online');
      if (h.online) {
        dot.className = 'obs-dot ok'; on.textContent = 'Online (' + _agoText(Math.round(h.seconds_since_heard)) + ')'; on.style.color = '#6bff6b';
      } else {
        dot.className = 'obs-dot off'; on.style.color = '#f44336';
        on.textContent = h.last_seen ? 'Offline (last ' + _agoText(Math.round(h.seconds_since_heard)) + ')' : 'Never heard from';
      }
      _annSet('ann-pc', h.ip ? (h.machine || '?') + ' ' + h.ip + ':' + h.port : '—');
      _annSet('ann-voice', h.voice ? h.voice + (h.voice_loaded ? '' : ' (not loaded)') + (h.helper_version ? '  v' + h.helper_version : '') : (h.voice_loaded ? 'loaded' : '—'));
      annVoiceHelper = h.online ? h : null; annVoiceSaved = d.voice;
      annVoiceFill(false);
      let music = '—';
      if (h.online) {
        if (h.volume_error) music = 'Error: ' + h.volume_error;
        else if (!h.duck_app_running) music = h.duck_app + ' not playing';
        else music = h.duck_app + ' at ' + Math.round((h.music_volume || 0) * 100) + '%' +
          (h.in_reset_break ? ', reset break' : '') +
          (h.reset_duck_enabled === false ? ', reset duck OFF on helper' : '');
      }
      _annSet('ann-music', music);
      _annSet('ann-spoken', h.last_spoken ? h.last_spoken.at + '  ' + h.last_spoken.text +
        (h.last_spoken.engine ? '  (' + h.last_spoken.engine + ')' : '') : '—');
      _annSet('ann-state', !h.online ? '—' : h.speaking ? 'Speaking' :
        h.in_reset_break ? 'Reset break (music down)' : 'Idle');
      let eng = '—';
      if (h.online && h.helper_version >= '0.4.0') {
        eng = 'Using ' + h.engine_in_use + (h.engine_in_use === 'kokoro' ? ' ' + h.kokoro_voice : '');
        if (h.engine === 'kokoro' && h.engine_in_use !== 'kokoro')
          eng += h.kokoro_loading ? ' (Kokoro loading...)' : ' (Kokoro not available: ' + (h.kokoro_error || '?') + ')';
        eng += ', ' + (h.prepared || 0) + ' line(s) made ahead';
      } else if (h.online) eng = 'Piper (helper v' + h.helper_version + ': update to 0.4.0 for Kokoro)';
      _annSet('ann-engine', eng);
      annRenderLines(h, d.next_text);
      _annSet('ann-problem', h.last_error ? h.last_error_at + '  ' + h.last_error : '—');
      annKokoroVoices(h.kokoro_voices || []);
      annOutputDevices(h.output_devices || []);
      _annSet('ann-label', d.label || '—');
      const L = d.lock;
      annLastLock = L;
      _annSet('ann-lock', !L ? 'No Reset yet' :
        (L.event_id ? 'E' + L.event_id + ' H' + L.heat : 'Nothing') +
        ' (' + (L.reason || '') + (L.from_event ? ', after E' + L.from_event + ' H' + L.from_heat : '') + ', ' + (L.set_at || '').slice(11) + ')');
    })
    .catch(() => {});
}

function annToggle(which) {
  const now = annState[which];
  const url = which === 'enabled' ? '/api/announcer/enabled' : '/api/announcer/reset_duck';
  if (now && !confirm(which === 'enabled'
      ? 'Turn announcements OFF? The Announce button will stay silent.'
      : 'Turn reset duck OFF? Companion Reset / 7 s will no longer move the music; it stays where it is now.')) return;
  fetch(url + '?on=' + (now ? '0' : '1'), {method: 'POST'}).then(() => loadAnnouncerStatus());
}

let annLastLock = null;

// Fills the boxes with the heat Announce would say right now (the lock),
// not GEN7's heat in the water -- the lock is always the NEXT heat.
function annLoadLocked() {
  const L = annLastLock;
  if (!L || !L.event_id) { _annSet('ann-lock-msg', 'Nothing locked yet'); return; }
  document.getElementById('ann-ev').value = L.event_id;
  document.getElementById('ann-ht').value = L.heat;
  _annSet('ann-lock-msg', 'Loaded locked heat: E' + L.event_id + ' H' + L.heat);
}

function annManualLock() {
  const ev = encodeURIComponent(document.getElementById('ann-ev').value.trim());
  const ht = encodeURIComponent(document.getElementById('ann-ht').value.trim());
  fetch('/api/announcer/lock_check?event=' + ev + '&heat=' + ht).then(r => r.json()).then(c => {
    if (!c.ok) { _annSet('ann-lock-msg', 'Not locked: ' + c.error); return; }
    const warn = c.warnings.length ? '  WARNING: ' + c.warnings.join(', ') + '.' : '';
    if (!confirm('Lock E' + c.event + ' H' + c.heat + '? Announce will say: "' + c.text + '"' + warn)) return;
    fetch('/api/announcer/lock?event=' + ev + '&heat=' + ht, {method: 'POST'}).then(r => r.json()).then(d => {
      _annSet('ann-lock-msg', d.ok ? 'Locked E' + d.event + ' H' + d.heat : 'Not locked: ' + d.error);
      loadAnnouncerStatus();
    });
  });
}

function annMusicUp() {
  fetch('/api/announcer/music_up', {method: 'POST'}).then(r => r.json())
    .then(d => _annSet('ann-msg', d.ok ? 'Music up sent' : 'Failed: ' + d.error));
}

// Recent lines the helper made/played, newest first; the locked next line is marked.
function annRenderLines(h, nextText) {
  const box = document.getElementById('ann-lines');
  if (!box) return;
  if (!h.online || !Array.isArray(h.recent_lines)) {
    box.textContent = h.online ? 'Update helper to 0.6.0 to see lines' : '—';
    return;
  }
  const COLORS = {making: '#ffb74d', ready: '#6bff6b', played: '#888', failed: '#f44336'};
  const esc = s => String(s).replace(/[&<>"]/g, ch => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;'}[ch]));
  const items = h.recent_lines.slice().reverse();
  let html = items.map(it => {
    const isNext = nextText && it.text === nextText;
    const info = it.state === 'ready' && it.secs != null ? ' ' + it.secs + 's' : '';
    return '<div' + (isNext ? ' style="font-weight:bold;"' : '') + '>' +
      '<span style="color:#888">' + esc(it.at) + '</span> ' +
      '<span style="color:' + (COLORS[it.state] || '#e0e0e0') + '">' + esc(it.state) + info + '</span> ' +
      esc(it.text) + (isNext ? ' <span style="color:#4fc3f7">◀ next</span>' : '') + '</div>';
  }).join('');
  if (nextText && !items.some(it => it.text === nextText))
    html = '<div style="color:#ffb74d">Next not made yet: ' + esc(nextText) + '</div>' + html;
  box.innerHTML = html || 'None yet';
}

const ANN_VOICE_KEYS = ['event_speed', 'event_pause', 'heat_speed', 'speech_volume', 'engine', 'kokoro_voice',
                        'output_device', 'announce_duck', 'fade_down_seconds', 'fade_up_seconds', 'announce_duck_seconds', 'announce_return_seconds'];

// Kokoro voice list comes from the helper (only the voices it actually has).
function annKokoroVoices(list) {
  const sel = document.getElementById('ann-v-kokoro_voice');
  const have = Array.from(sel.options).map(o => o.value).join(',');
  if (!list.length || have === list.join(',') || document.activeElement === sel) return;
  const cur = sel.value;
  sel.innerHTML = list.map(v => '<option value="' + v + '">' + v + '</option>').join('');
  if (cur) sel.value = cur;
}
let annVoiceHelper = null, annVoiceSaved = null, annVoiceEdited = false;

// Output list comes from the helper (0.7.0+). Values are lower case: that's how they're saved.
function annOutputDevices(list) {
  const sel = document.getElementById('ann-v-output_device');
  const want = ['default'].concat(list.map(n => n.toLowerCase()));
  const have = Array.from(sel.options).map(o => o.value);
  if (document.activeElement === sel || want.every(v => have.includes(v))) return;
  const cur = sel.value;
  const esc = s => String(s).replace(/[&<>"]/g, ch => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;'}[ch]));
  sel.innerHTML = '<option value="default">Windows default (PA)</option>' +
    list.map(n => '<option value="' + esc(n.toLowerCase()) + '">' + esc(n) + '</option>').join('');
  if (cur) annSelectValue(sel, cur);
}

// Set a dropdown, adding the value if the list doesn't have it (e.g. a device that's unplugged).
function annSelectValue(sel, v) {
  if (v && !Array.from(sel.options).some(o => o.value === v)) {
    const o = document.createElement('option');
    o.value = v; o.textContent = v + (sel.id === 'ann-v-output_device' ? ' (not found)' : '');
    sel.appendChild(o);
  }
  sel.value = v;
}

// Boxes show what's saved here, else what the helper reports it is using.
// The 5 s status refresh leaves them alone while you're typing.
function annVoiceFill(force) {
  if (force) annVoiceEdited = false;
  if (!force && (annVoiceEdited || ANN_VOICE_KEYS.some(k => document.activeElement && document.activeElement.id === 'ann-v-' + k))) return;
  const h = annVoiceHelper || {};
  ANN_VOICE_KEYS.forEach(k => {
    let v = annVoiceSaved && annVoiceSaved[k] != null ? annVoiceSaved[k] : h[k];
    if (v == null && k === 'heat_speed') v = h.speech_speed;   // helper before 0.3.0
    if (v == null && k === 'engine') v = 'piper';
    if (v == null && k === 'output_device') v = 'default';
    if (v == null && k === 'announce_duck') v = 'on';
    const box = document.getElementById('ann-v-' + k);
    if (k === 'kokoro_voice' || k === 'output_device') { annSelectValue(box, v); return; }
    box.value = v == null ? '' : v;
  });
  let src = annVoiceSaved ? 'Using the values saved here.' : 'Nothing saved here yet: showing the values from announcer.ini on the helper PC.';
  if (annVoiceHelper && annVoiceHelper.helper_version && annVoiceHelper.helper_version < '0.3.0')
    src += ' The helper is v' + annVoiceHelper.helper_version + ': update it to 0.3.0 for these to take effect.';
  else if (annVoiceSaved && annVoiceHelper && ANN_VOICE_KEYS.some(k => annVoiceHelper[k] != null && annVoiceHelper[k] !== annVoiceSaved[k]))
    src += ' Waiting for the helper to pick them up.';
  _annSet('ann-v-src', src);
}

document.addEventListener('input', e => { if (e.target.id && e.target.id.startsWith('ann-v-')) annVoiceEdited = true; });
document.addEventListener('change', e => { if (e.target.id && e.target.id.startsWith('ann-v-')) annVoiceEdited = true; });

function annVoiceSave(msgId) {
  msgId = msgId || 'ann-v-msg';
  const body = new URLSearchParams();
  ANN_VOICE_KEYS.forEach(k => body.append(k, document.getElementById('ann-v-' + k).value.trim()));
  fetch('/api/announcer/voice', {method: 'POST', body: body}).then(r => r.json()).then(d => {
    if (!d.ok) { _annSet(msgId, 'Not saved: ' + d.error); return; }
    annVoiceEdited = false; annVoiceSaved = d.voice;
    _annSet(msgId, d.sent ? 'Saved and sent to the helper' : 'Saved: ' + d.error);
    loadAnnouncerStatus();
  });
}

function annTest() {
  fetch('/api/announcer/test', {method: 'POST'}).then(r => r.json())
    .then(d => _annSet('ann-v-msg', d.ok ? 'Test sent: listen on the PA' : 'Failed: ' + d.error));
}

// ---------------------------------------------------------------------------
// COMPANION PEERS
// ---------------------------------------------------------------------------

function _agoText(s) {
  if (s == null) return '—';
  if (s < 60) return s + 's ago';
  if (s < 3600) return Math.round(s / 60) + ' min ago';
  return Math.round(s / 3600) + ' h ago';
}

function loadCompanionStatus() {
  fetch('/api/companion_peers/status')
    .then(r => r.json())
    .then(data => {
      ['pool1', 'pool2', 'streaming'].forEach(function(role) {
        const p = data.peers[role];
        const dot = document.getElementById('companion-' + role + '-dot');
        const label = document.getElementById('companion-' + role + '-label');
        if (!p.configured) {
          dot.className = 'obs-dot off'; label.textContent = 'Not assigned'; label.style.color = '#888';
        } else if (p.reachable === null) {
          dot.className = 'obs-dot off'; label.textContent = 'Checking...'; label.style.color = '#888';
        } else if (p.reachable) {
          dot.className = 'obs-dot ok'; label.textContent = 'Reachable'; label.style.color = '#6bff6b';
        } else {
          dot.className = 'obs-dot off'; label.textContent = 'Unreachable'; label.style.color = '#f44336';
          label.title = p.error || '';
        }
        document.getElementById('companion-' + role + '-heard').textContent =
          p.last_heard_ago == null ? 'never (implementation pending)' : _agoText(p.last_heard_ago) + ' (' + p.last_path + ')';
        if (role === 'streaming') {
          document.getElementById('companion-streaming-addr').textContent = p.host + ':' + p.port;
        } else {
          const num = role === 'pool1' ? 1 : 2;
          const hostEl = document.getElementById('companion-' + num + '-host');
          const portEl = document.getElementById('companion-' + num + '-port');
          if (!hostEl.dataset.edited) hostEl.value = p.host || '';
          if (!portEl.dataset.edited) portEl.value = p.port || '';
        }
      });
      document.getElementById('companion-unassigned').textContent = data.unassigned.length
        ? '⚠ Requests from unassigned IPs: ' + data.unassigned.map(u => u.ip + ' (' + _agoText(u.last_heard_ago) + ')').join(', ')
        : '';
    })
    .catch(() => {});
}

['companion-1-host','companion-1-port','companion-2-host','companion-2-port'].forEach(function(id) {
  const el = document.getElementById(id);
  if (el) el.addEventListener('input', function() { el.dataset.edited = '1'; });
});

function poolSwapBoth() {
  if (!confirm('Swap Pool 1 and Pool 2 for BOTH Companion (GEN7) and Dolphin5?')) return;
  fetch('/api/pools/swap', { method: 'POST' })
    .then(r => r.json())
    .then(d => {
      if (!d.ok) { alert('Swap failed: ' + d.error); return; }
      ['companion', 'dolphin5'].forEach(kind => [1, 2].forEach(n => ['host', 'port'].forEach(f => {
        const el = document.getElementById(kind + '-' + n + '-' + f);
        if (el) el.dataset.edited = '';
      })));
      loadDolphin5Status();
      setTimeout(loadCompanionStatus, 500);
    })
    .catch(e => alert('Swap request failed: ' + e));
}

function poolSwap(kind) {
  const name = kind === 'dolphin5' ? 'Dolphin5' : 'Companion';
  if (!confirm('Swap ' + name + ' Pool 1 and Pool 2 hosts?')) return;
  const url = kind === 'dolphin5' ? '/api/dolphin5/swap' : '/api/companion_peers/swap';
  fetch(url, { method: 'POST' })
    .then(r => r.json())
    .then(d => {
      if (!d.ok) { alert(name + ' swap failed: ' + d.error); return; }
      [1, 2].forEach(n => ['host', 'port'].forEach(f => {
        const el = document.getElementById(kind + '-' + n + '-' + f);
        if (el) el.dataset.edited = '';
      }));
      if (kind === 'dolphin5') loadDolphin5Status(); else setTimeout(loadCompanionStatus, 500);
    })
    .catch(e => alert(name + ' swap request failed: ' + e));
}

function companionSaveConfig(num) {
  const body = {};
  body['pool' + num] = {
    host: document.getElementById('companion-' + num + '-host').value.trim(),
    port: document.getElementById('companion-' + num + '-port').value.trim()
  };
  fetch('/api/companion_peers/config', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify(body)
  }).then(() => {
    document.getElementById('companion-' + num + '-host').dataset.edited = '';
    document.getElementById('companion-' + num + '-port').dataset.edited = '';
    setTimeout(loadCompanionStatus, 500);  // give the immediate re-probe a moment
  });
}

// ---------------------------------------------------------------------------
// POLL
// ---------------------------------------------------------------------------
function checkPoolMismatch() {
  fetch('/api/pool_mismatch')
    .then(r => r.json())
    .then(data => {
      const el = document.getElementById('pool-mismatch-banner');
      if (data.active) {
        el.textContent = '\u26a0 Dolphin5 files held in pending: Companion and Dolphin5 pools look swapped '
          + 'relative to each other (Peripherals). Last at ' + data.last.slice(11) + ' \u2014 ' + data.detail;
        el.classList.add('show');
      } else {
        el.classList.remove('show');
      }
    })
    .catch(() => {});
}

// PA announcer problems (helper offline, failed line, music stuck silent).
// Hide dismisses it until the set of problems changes.
let annBannerHiddenKey = null, annBannerKey = '';
function checkAnnouncerProblems() {
  fetch('/api/announcer/problems')
    .then(r => r.json())
    .then(data => {
      const el = document.getElementById('announcer-banner');
      const list = data.problems || [];
      annBannerKey = list.map(p => p.level + p.text.replace(/[0-9]+/g, '')).join('|');
      if (!list.length || annBannerKey === annBannerHiddenKey) { el.classList.remove('show'); return; }
      const esc = t => String(t).replace(/[&<>]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;'}[c]));
      el.innerHTML = list.map(p => '\u26a0 ' + esc(p.text) +
          (p.action === 'music_up' ? '<button onclick="annMusicUp()">Music up</button>' : '')).join(' &nbsp;|&nbsp; ') +
        '<button onclick="annBannerHiddenKey = annBannerKey; checkAnnouncerProblems();">Hide</button>';
      el.classList.toggle('error', list.some(p => p.level === 'error'));
      el.classList.add('show');
    })
    .catch(() => {});
}

function poll() {
  checkPoolMismatch();
  checkAnnouncerProblems();
  checkPendingSchedule();
  checkSessionReportNotice();
  if (currentView === 'schedule') loadDashboard();
  else if (currentView === 'log') loadFullLog();
  else if (currentView === 'trends') loadTrends();
  else if (currentView === 'harvested') loadHarvestedTimes();
  else if (currentView === 'peripherals') { loadObsStatus(); loadDolphin5Status(); loadCompanionStatus(); loadAnnouncerStatus(); }
  else if (currentView === 'checklist') loadChecklist();
  // history view is not auto-refreshed — it's read-only static data
}

function updateHeaderHeight() {
  // getBoundingClientRect gives the exact sub-pixel height — offsetHeight rounds
  // to a whole pixel, which left a hairline gap where the sticky session-divider
  // row's computed top didn't quite match the thead's true rendered bottom edge.
  const h = document.getElementById('sticky-top').getBoundingClientRect().height;
  document.documentElement.style.setProperty('--header-height', h + 'px');
  const thead = document.getElementById('schedule-thead');
  if (thead) document.documentElement.style.setProperty('--thead-height', thead.getBoundingClientRect().height + 'px');
}
updateHeaderHeight();
window.addEventListener('resize', updateHeaderHeight);
// Re-measure whenever the sticky header changes size on its own (e.g. the
// "Today ends" line or a banner appearing after load) -- 2026-12-19.
if (window.ResizeObserver) new ResizeObserver(updateHeaderHeight).observe(document.getElementById('sticky-top'));

function loadVersion() {
  fetch('/api/version')
    .then(r => r.json())
    .then(data => {
      const el = document.getElementById('version-tag');
      if (!data.commit) { el.textContent = ''; return; }
      el.textContent = data.commit + (data.dirty ? ' (uncommitted)' : '');
      el.classList.toggle('dirty', !!data.dirty);
    })
    .catch(() => {});
}

function initialLoad(attempt) {
  loadDashboard()
    .then(() => updateHeaderHeight())
    .catch(() => {
      updateHeaderHeight();
      if ((attempt || 0) < 15) setTimeout(() => initialLoad((attempt || 0) + 1), 1000);
    });
}
initialLoad();
loadVersion();
checkPendingSchedule();
checkSessionReportNotice();
checkPoolMismatch();
updateScheduleToggleButtons();
setInterval(poll, {{ poll_interval }});
</script>
</body>
</html>
"""


# ===========================================================================
# HELPERS
# ===========================================================================

def _compute_final_eta(rows):
    """
    Compute ETA for the final heat based on the running average schedule delta.

    Takes the average delta_minutes across all heats that have been run,
    applies it to the projected start of the last scheduled heat.

    Uses the most recently run heat's delta, not a running average.
    Returns dict with time, projected, avg_delta — or None if insufficient data.
    """
    # Use the most recently run heat's delta (last heat with delta data by heat_order)
    run_rows = [r for r in rows if r.get("delta_minutes") is not None]
    if not run_rows:
        return None

    last_run = max(run_rows, key=lambda r: r["heat_order"])
    last_delta = round(last_run["delta_minutes"], 1)

    scheduled = [r for r in rows if r.get("effective_start")]
    if not scheduled:
        return None

    last_heat = max(scheduled, key=lambda r: r["heat_order"])
    projected = last_heat["effective_start"]  # "HH:MM"

    try:
        base = datetime.strptime(projected, "%H:%M")
        eta_dt = base + timedelta(minutes=last_delta)
        eta_time = eta_dt.strftime("%I:%M %p").lstrip("0")
    except ValueError:
        return None

    return {
        "time":       eta_time,
        "projected":  projected,
        "avg_delta":  last_delta,
    }


def _compute_day_eta(meet, rows):
    """Step 6 (2026-12-19): ETA for the last start of TODAY's sessions
    (latest heat time or Session Report event start), shifted by the latest
    run heat's delta.
    Today's Day of Meet comes from the dates at the end of the meet title
    ("... - 12/10/2026 to 12/13/2026", day N = first date + N-1) and each
    session's "Day of Meet" in the Session Report. None (header line hidden)
    when there is no Session Report, no dates, or today isn't a meet day."""
    try:
        import heat_resolve_log
        from datetime import date as _date
        dates = heat_resolve_log.meet_dates((meet or {}).get("meet_name"))
        if not dates or not (dates[0] <= _date.today() <= dates[1]):
            return None
        day = (_date.today() - dates[0]).days + 1
        with database.get_conn() as conn:
            entries = [dict(r) for r in conn.execute(
                "SELECT session, starts_at FROM session_report_entries WHERE meet_id=? AND day=?",
                (meet["meet_id"], day))]
        sessions = {e["session"] for e in entries}
        if not sessions:
            return None
        today_rows = [r for r in rows if r.get("session") in sessions]

        def mins(t):
            try:
                h, m = str(t).split(":")[:2]
                return int(h) * 60 + int(m)
            except (ValueError, AttributeError):
                return None
        # Latest known time today: any heat's time, or a Session Report event
        # start (unseeded finals have no Meet Program times yet).
        times = [mins(r.get("effective_start")) for r in today_rows] + \
                [mins(r.get("session_report_start")) for r in today_rows] + \
                [mins(e["starts_at"]) for e in entries]
        times = [t for t in times if t is not None]
        if not times:
            return None
        last = max(times)
        run = [r for r in today_rows if r.get("delta_minutes") is not None]
        delta = round(max(run, key=lambda r: r["heat_order"])["delta_minutes"], 1) if run else None
        end = last + (delta or 0)
        eta = {"time": datetime.strptime("%02d:%02d" % ((int(round(end)) // 60) % 24, int(round(end)) % 60),
                                         "%H:%M").strftime("%I:%M %p").lstrip("0"),
               "projected": "%02d:%02d" % (last // 60, last % 60), "avg_delta": delta}
        eta["day"] = day
        eta["days"] = (dates[1] - dates[0]).days + 1
        return eta
    except Exception as e:
        log.debug(f"Day ETA failed: {e}")
        return None


# ===========================================================================
# ROUTES — DASHBOARD
# ===========================================================================

@app.route("/")
def dashboard():
    return render_template_string(
        DASHBOARD_HTML,
        poll_interval=config.DASHBOARD_POLL_INTERVAL_MS
    )


# ===========================================================================
# ROUTES — API
# ===========================================================================

@app.route("/api/version")
def api_version():
    return jsonify(get_git_version())


@app.route("/api/harvested-times")
def api_harvested_times():
    meet = get_active_meet()
    if not meet:
        return jsonify({"error": "No active meet", "rows": [], "meet": None})
    session = request.args.get("session")
    return jsonify({"meet": meet, "rows": get_harvested_times(meet["meet_id"], session)})


@app.route("/api/dashboard")
def api_dashboard():
    meet = get_active_meet()
    if not meet:
        return jsonify({"error": "No active meet", "rows": [], "meet": None, "pending": {}})
    session = request.args.get("session")
    rows = get_race_dashboard(meet["meet_id"], session,
                              include_hidden=request.args.get("include_hidden") == "1")

    # Apply Companion current heat overrides if set -- but not for a pool whose
    # own Companion is configured and unreachable: posts for that pool then come
    # from elsewhere (e.g. the streaming Companion) and aren't a heat being swum.
    companion_p1 = companion_state.get_raw(1)
    companion_p2 = companion_state.get_raw(2)
    try:
        peers = companion_peers.get_status().get("peers", {})
        if peers.get("pool1", {}).get("configured") and peers["pool1"].get("reachable") is False:
            companion_p1 = None
        if peers.get("pool2", {}).get("configured") and peers["pool2"].get("reachable") is False:
            companion_p2 = None
    except Exception as e:
        log.debug(f"Companion peer status unavailable: {e}")
    if companion_p1 or companion_p2:
        for row in rows:
            row["is_current_p1"] = False
            row["is_current_p2"] = False

        def _resolve_companion(companion):
            """Return the single schedule row that best matches companion
            {event_id, heat} -- see database.resolve_heat_row() for the
            exact/ordinal-letter matching logic (shared with
            get_current_heat_state() so dashboard highlighting and the
            Dolphin5 chase loop agree on the same resolved heat)."""
            return resolve_heat_row(companion["event_id"], companion["heat"], rows)

        if companion_p1:
            match = _resolve_companion(companion_p1)
            if match:
                match["is_current_p1"] = True
        if companion_p2:
            match = _resolve_companion(companion_p2)
            if match:
                match["is_current_p2"] = True

    # Compute next heat per pool — first unrun row after each pool's current in schedule order
    ordered = sorted(rows, key=lambda r: r["heat_order"])
    for pool_key, next_key in [("is_current_p1", "is_next_p1"), ("is_current_p2", "is_next_p2")]:
        current = next((r for r in ordered if r.get(pool_key)), None)
        if current:
            nxt = next((r for r in ordered if r["heat_order"] > current["heat_order"]), None)
            if nxt:
                nxt[next_key] = True

    # Same ETA logic as the overall final_eta, scoped to each session's own rows
    session_etas = {
        sess: _compute_final_eta([r for r in rows if r["session"] == sess])
        for sess in {r["session"] for r in rows}
    }

    return jsonify({
        "meet":        meet,
        "rows":        rows,
        "pending":     get_pending_summary(),
        "final_eta":   _compute_final_eta(rows),
        "day_eta":     _compute_day_eta(meet, rows),
        "session_etas": session_etas,
        "companion_p1": companion_p1,
        "companion_p2": companion_p2,
        "time_source": database.get_time_source(),
        "breaks":      get_breaks(meet["meet_id"], include_hidden=True),
    })


@app.route("/api/settings/time-source", methods=["GET", "POST"])
def api_time_source():
    """Server-wide Projected Time source: 'meetprogram' | 'sessionreport'.
    Drives the Projected column, ahead/behind and the ETA for every screen."""
    if request.method == "POST":
        v = (request.values.get("value") or (request.get_json(silent=True) or {}).get("value") or "").strip()
        if v not in database.TIME_SOURCES:
            return jsonify({"ok": False, "error": "value must be meetprogram or sessionreport"}), 400
        database.set_setting("time_source", v)
        log.info("Projected time source set to %s", v)
    return jsonify({"ok": True, "value": database.get_time_source()})


@app.route("/api/sessions")
def api_sessions():
    meet = get_active_meet()
    if not meet:
        return jsonify({"sessions": []})
    return jsonify({"sessions": get_sessions(meet["meet_id"])})


@app.route("/api/meets", methods=["GET"])
def api_meets():
    return jsonify(get_all_meets())


@app.route("/api/meets", methods=["POST"])
def api_create_meet():
    data = request.json or {}
    if not data.get("meet_id") or not data.get("meet_name"):
        abort(400, "meet_id and meet_name are required")
    ok = create_meet(
        data["meet_id"], data["meet_name"],
        data.get("meet_date"), data.get("location"),
        data.get("set_active", True)
    )
    return jsonify({"created": ok})


@app.route("/api/meets/<meet_id>/activate", methods=["POST"])
def api_activate_meet(meet_id):
    return jsonify({"activated": set_active_meet(meet_id)})


@app.route("/api/schedule", methods=["GET"])
def api_schedule():
    meet = get_active_meet()
    if not meet:
        return jsonify({"error": "No active meet", "rows": []})
    session = request.args.get("session")
    return jsonify({"rows": get_schedule(meet["meet_id"], session)})


@app.route("/api/schedule/override", methods=["POST"])
def api_override_start():
    data = request.json or {}
    meet = get_active_meet()
    if not meet:
        abort(400, "No active meet")
    ok = override_start_time(
        meet["meet_id"], data["session"], data["event_id"],
        data["heat"], data["new_time"]
    )
    return jsonify({"updated": ok})


@app.route("/api/schedule/override", methods=["DELETE"])
def api_clear_override():
    data = request.json or {}
    meet = get_active_meet()
    if not meet:
        abort(400, "No active meet")
    ok = clear_override(meet["meet_id"], data["session"], data["event_id"], data["heat"])
    return jsonify({"cleared": ok})


@app.route("/api/schedule/reorder", methods=["POST"])
def api_reorder():
    data = request.json or {}
    meet = get_active_meet()
    if not meet:
        abort(400, "No active meet")
    ok = reorder_heats(meet["meet_id"], data["ordered_ids"], session=data.get("session"))
    return jsonify({"reordered": ok})


@app.route("/api/schedule/heat", methods=["POST"])
def api_add_heat():
    data = request.json or {}
    meet = get_active_meet()
    if not meet:
        abort(400, "No active meet")
    ok = add_manual_heat(
        meet["meet_id"], data["session"], data["event_id"], data["event_name"],
        data["heat"], data.get("projected_start"), data.get("heat_label"), data.get("heat_type")
    )
    return jsonify({"added": ok})


@app.route("/api/schedule/break", methods=["POST"])
def api_save_break():
    """Add (no id) or edit (id given) a break. Body: after_event_id, minutes, label."""
    data = request.json or {}
    meet = get_active_meet()
    if not meet:
        return jsonify({"ok": False, "message": "No active meet"}), 400
    ev = str(data.get("after_event_id") or "").strip()
    try:
        minutes = int(data.get("minutes"))
    except (TypeError, ValueError):
        minutes = 0
    if not ev or minutes <= 0:
        return jsonify({"ok": False, "message": "Event # and minutes (> 0) are required."}), 400
    label = (data.get("label") or "").strip() or None
    if data.get("id"):
        ok = update_break(meet["meet_id"], data["id"], ev, minutes, label) > 0
    else:
        session = next((r["session"] for r in get_schedule(meet["meet_id"]) if str(r["event_id"]) == ev), None)
        ok = bool(add_break(meet["meet_id"], ev, minutes, label, session=session))
    return jsonify({"ok": ok})


@app.route("/api/schedule/break/delete", methods=["POST"])
def api_delete_break():
    data = request.json or {}
    meet = get_active_meet()
    if not meet:
        return jsonify({"ok": False, "message": "No active meet"}), 400
    return jsonify({"ok": delete_break(meet["meet_id"], data.get("id")) > 0})


@app.route("/api/schedule/break/hide", methods=["POST"])
def api_hide_break():
    """Hide (hidden=1, default) or unhide (hidden=0) a break. Non-destructive."""
    data = request.json or {}
    meet = get_active_meet()
    if not meet:
        return jsonify({"ok": False, "message": "No active meet"}), 400
    return jsonify({"ok": set_break_hidden(meet["meet_id"], data.get("id"),
                                           bool(data.get("hidden", 1))) > 0})


@app.route("/api/schedule/hidden")
def api_hidden_heats():
    meet = get_active_meet()
    return jsonify({"rows": get_hidden_heats(meet["meet_id"]) if meet else []})


@app.route("/api/schedule/hide", methods=["POST"])
def api_hide_heat():
    """Hide (hidden=1, default) or unhide (hidden=0) a heat. Non-destructive."""
    data = request.json or {}
    meet = get_active_meet()
    if not meet:
        return jsonify({"ok": False, "message": "No active meet"}), 400
    if data.get("id") is not None:
        n = set_heat_hidden_by_id(meet["meet_id"], data["id"], bool(data.get("hidden", 1)))
        if not n:
            return jsonify({"ok": False, "message": "No such heat"}), 404
        return jsonify({"ok": True, "changed": n})
    event_id, heat = str(data.get("event_id") or "").strip(), str(data.get("heat") or "").strip()
    if not event_id or not heat:
        return jsonify({"ok": False, "message": "Event # and Heat # are required."}), 400
    n = set_heat_hidden(meet["meet_id"], event_id, heat, bool(data.get("hidden", 1)))
    if not n:
        return jsonify({"ok": False, "message": f"No heat found: event {event_id} heat {heat}"}), 404
    return jsonify({"ok": True, "changed": n})


@app.route("/api/race", methods=["POST"])
def api_add_race():
    data = request.json or {}
    meet = get_active_meet()
    if not meet:
        abort(400, "No active meet")
    race_id = add_manual_race_entry(
        meet["meet_id"], data["event_id"], data["heat"],
        data.get("cts_race_num"), data.get("cts_start_time"), data.get("dolphin_race_num")
    )
    return jsonify({"race_log_id": race_id})


@app.route("/api/race/<int:race_id>", methods=["PATCH"])
def api_update_race(race_id):
    data = request.json or {}
    ok = update_race_entry(race_id, **data)
    return jsonify({"updated": ok})


@app.route("/api/ingestion_log")
def api_ingestion_log():
    limit = int(request.args.get("limit", 100))
    return jsonify(get_ingestion_log(limit))


# A detected Companion/Dolphin5 pool mismatch (see ingestion._note_pool_mismatch)
# stays on the dashboard banner this long after the latest one.
POOL_MISMATCH_SHOW_SECONDS = 15 * 60


@app.route("/api/pool_mismatch")
def api_pool_mismatch():
    from ingestion import pool_mismatch
    last = pool_mismatch.get("last")
    active = bool(last) and (datetime.now() - datetime.fromisoformat(last)).total_seconds() \
        <= POOL_MISMATCH_SHOW_SECONDS
    return jsonify({"active": active, **pool_mismatch})


@app.route("/api/watch_health")
def api_watch_health():
    from watchdog_monitor import watch_health
    return jsonify(watch_health)


@app.route("/api/snapshot", methods=["POST"])
def api_snapshot():
    path = snapshot_db("manual")
    return jsonify({"snapshot": path})


@app.route("/api/pending")
def api_pending():
    return jsonify(get_pending_summary())


@app.route("/health")
def health():
    meet = get_active_meet()
    return jsonify({
        "status": "ok",
        "active_meet": meet["meet_id"] if meet else None,
        "time": datetime.now().isoformat(),
    })


@app.route("/api/log")
def api_full_log():
    meet = get_active_meet()
    if not meet:
        return jsonify({"error": "No active meet", "rows": []})
    return jsonify({"rows": get_full_log(meet["meet_id"])})


# ---------------------------------------------------------------------------
# LOGS PAGE -- server log + each timing PC's client.log (mirrored to the share
# by CTS_Client every 5 min). Read-only; sources are looked up by id, never by
# a path taken from the request.
# ---------------------------------------------------------------------------

LOG_TAIL_MAX_LINES = 2000
LOGS_WATCH_WINDOW_SEC = 90     # Logs page counts as open this long after its last poll
AHK_LOG_NAME = "ahk.log"       # CTS_Client 2.4.0+ mirrors the PC's AHK log under this name

_logs_last_viewed = 0.0        # time.time() of the last Logs page poll
_redeploy_requests = {}        # share folder name -> time requested; handed out once by the heartbeat
_redeploy_lock = threading.Lock()


def logs_page_watched():
    return time.time() - _logs_last_viewed <= LOGS_WATCH_WINDOW_SEC


def _log_sources():
    """[{id, label, path, mtime, size}] -- server first, then PCs newest first."""
    sources = []

    def add(sid, label, path):
        try:
            st = os.stat(path)
            sources.append({"id": sid, "label": label, "path": path,
                            "mtime": st.st_mtime, "size": st.st_size})
        except OSError:
            pass

    add("server", "CTSTracking server", config.LOG_FILE)
    import announcer_server as _ann
    add("announcer", "PA announcer helper", _ann.HELPER_LOG_FILE)
    pcs = []
    try:
        for name in os.listdir(config.WATCH_DIR):
            if name.lower().startswith("ip") and "_" in name:
                p = os.path.join(config.WATCH_DIR, name, "client.log")
                if os.path.isfile(p):
                    octet, _, host = name[2:].partition("_")
                    pcs.append((f"pc:{name}", f".{octet} {host}", p))
    except OSError as e:
        log.debug(f"Logs page: share not readable: {e}")
    for sid, label, p in pcs:
        add(sid, label, p)
    fixed = sum(1 for s in sources if s["id"] in ("server", "announcer"))
    sources[fixed:] = sorted(sources[fixed:], key=lambda s: -s["mtime"])
    return sources


def _tail_lines(path, n):
    """Last n lines of a text file, reading backwards from the end (the
    server log is tens of MB, so never read it whole)."""
    block, data = 65536, b""
    with open(path, "rb") as f:
        f.seek(0, os.SEEK_END)
        pos = f.tell()
        while pos > 0 and data.count(b"\n") <= n:
            step = min(block, pos)
            pos -= step
            f.seek(pos)
            data = f.read(step) + data
    lines = data.decode("utf-8", errors="replace").splitlines()
    return lines[-n:]


_CLIENT_TS = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})")
_AHK_TS = re.compile(r"^(\d{2}:\d{2}:\d{2}) ?(.*)$")


def _merge_pc_logs(client_lines, ahk_path, n):
    """One timeline from client.log + the mirrored AHK log. AHK lines carry
    only HH:MM:SS, so they take the AHK file's date (or the day before, for a
    time later than the file was last written). Lines without a timestamp keep
    the one above them. AHK lines are tagged [AHK]."""
    try:
        ahk_lines = _tail_lines(ahk_path, n)
        ahk_mtime = datetime.fromtimestamp(os.path.getmtime(ahk_path))
    except OSError:
        return client_lines
    merged, last = [], ""
    for i, line in enumerate(client_lines):
        m = _CLIENT_TS.match(line)
        last = m.group(1) if m else last
        merged.append((last, 0, i, line))
    last = ""
    for i, line in enumerate(ahk_lines):
        m = _AHK_TS.match(line)
        if m:
            day = ahk_mtime.date()
            if m.group(1) > (ahk_mtime + timedelta(seconds=60)).strftime("%H:%M:%S"):
                day -= timedelta(days=1)
            last = f"{day.isoformat()} {m.group(1)}"
            text = f"{last}     [AHK] {m.group(2)}"
        else:
            text = f"{last}     [AHK] {line}" if line.strip() else ""
        if text:
            merged.append((last, 1, i, text))
    merged.sort(key=lambda t: (t[0], t[1], t[2]))
    return [t[3] for t in merged][-n:]


def _online_share_folders():
    """{share folder: client_version} for clients heard from recently."""
    now = datetime.now()
    with _clients_lock:
        return {c.get("share_folder"): c.get("client_version") for c in _clients.values()
                if c.get("share_folder") and (now - c["last_seen"]).total_seconds() <= HEARTBEAT_STALE}


def _pc_assignments():
    """{last IP octet: "Pool 1 Dolphin5" / "Pool 2 GEN7" ...} from the Peripherals
    settings (Dolphin5 TCP hosts; Companion hosts are the GEN7 PCs)."""
    from database import get_dolphin5_configs, get_companion_configs
    out = {}
    for configs, role in ((get_companion_configs(), "GEN7"), (get_dolphin5_configs(), "Dolphin5")):
        for pool, cfg in sorted(configs.items()):
            host = (cfg.get("host") or "").strip()
            if host:
                octet = host.rsplit(".", 1)[-1]
                out[octet] = (out[octet] + " + " if octet in out else "") + f"Pool {pool} {role}"
    return out


@app.route("/api/logs/sources")
def api_log_sources():
    global _logs_last_viewed
    _logs_last_viewed = time.time()
    now = time.time()
    online = _online_share_folders()
    assignments = _pc_assignments()
    out = []
    for s in _log_sources():
        folder = s["id"][3:] if s["id"].startswith("pc:") else None
        octet = folder[2:].partition("_")[0] if folder else None
        out.append({"id": s["id"], "label": s["label"], "size": s["size"],
                    "assignment": assignments.get(octet) if octet else None,
                    "age_sec": max(0, now - s["mtime"]),
                    "online": folder in online if folder else None,
                    "client_version": online.get(folder) if folder else None})
    return jsonify({"sources": out, "fast_mirror": logs_page_watched()})


@app.route("/api/logs/redeploy", methods=["POST"])
def api_log_redeploy():
    """Ask one PC's CTS_Client to open any missing programs and restart its
    AHK script if needed. Delivered with that PC's next heartbeat reply."""
    sid = (request.json or {}).get("source", "")
    folder = sid[3:] if sid.startswith("pc:") else ""
    if folder not in _online_share_folders():
        return jsonify({"error": "That PC's CTS_Client isn't online"}), 400
    with _redeploy_lock:
        _redeploy_requests[folder] = time.time()
    log.info(f"Re-deploy requested for {folder}")
    return jsonify({"ok": True})


@app.route("/api/logs/tail")
def api_log_tail():
    sid = request.args.get("source", "")
    try:
        n = max(1, min(int(request.args.get("lines", 300)), LOG_TAIL_MAX_LINES))
    except ValueError:
        n = 300
    src = next((s for s in _log_sources() if s["id"] == sid), None)
    if not src:
        return jsonify({"error": "Unknown log source"}), 404
    try:
        lines = _tail_lines(src["path"], n)
    except OSError as e:
        return jsonify({"error": f"Could not read log: {e}"}), 500
    if sid.startswith("pc:"):
        ahk_path = os.path.join(os.path.dirname(src["path"]), AHK_LOG_NAME)
        if os.path.isfile(ahk_path):
            lines = _merge_pc_logs(lines, ahk_path, n)
    return jsonify({"source": sid, "label": src["label"], "lines": lines,
                    "age_sec": max(0, time.time() - src["mtime"])})


# ---------------------------------------------------------------------------
# PENDING SCHEDULE MODAL
# ---------------------------------------------------------------------------

@app.route("/api/schedule/pending")
def api_pending_schedule():
    pending = get_pending_schedule() or {}
    if pending:
        # The pop-up warns before a Scrub import erases these.
        active = get_active_meet()
        pending["race_count"] = 0
        if active:
            from database import get_conn
            with get_conn() as conn:
                pending["race_count"] = conn.execute(
                    "SELECT COUNT(*) FROM race_log WHERE meet_id=?", (active["meet_id"],)).fetchone()[0]
    return jsonify(pending)


@app.route("/api/schedule/approve", methods=["POST"])
def api_approve_schedule():
    data = request.json or {}
    mode = data.get("mode")
    if mode not in ("new", "update"):
        # old clients: scrub_races / append
        mode = "update" if (data.get("append") or data.get("scrub_races") is False) else "new"
    result = approve_schedule(mode=mode)
    return jsonify(result)


@app.route("/api/schedule/dismiss", methods=["POST"])
def api_dismiss_schedule():
    dismiss_pending_schedule()
    return jsonify({"status": "dismissed"})


@app.route("/api/session_report/notice")
def api_session_report_notice():
    return jsonify(get_session_report_notice() or {})


@app.route("/api/session_report/dismiss", methods=["POST"])
def api_dismiss_session_report_notice():
    dismiss_session_report_notice()
    return jsonify({"status": "dismissed"})


# ---------------------------------------------------------------------------
# BITFOCUS COMPANION ENDPOINTS
# ---------------------------------------------------------------------------

import companion_peers


@app.before_request
def _record_companion_request():
    # Which Companion sent this is known from its source IP alone, so
    # Companion needs no per-machine identifier in its requests.
    if request.path.startswith("/api/companion/") or request.path == "/api/companion":
        companion_peers.record_request(request.remote_addr, request.path)


@app.route("/api/companion_peers/status")
def api_companion_peers_status():
    return jsonify(companion_peers.get_status())


@app.route("/api/companion_peers/config", methods=["POST"])
def api_companion_peers_config():
    """Save host/port for one pool's Companion. Persists across restarts."""
    data = request.json or {}
    for i in (1, 2):
        key = f"pool{i}"
        if key in data:
            host = (data[key].get("host") or "").strip() or None
            port = data[key].get("port")
            port = int(port) if port not in (None, "") else None
            companion_peers.update_config(i, host=host, port=port)
    return jsonify({"ok": True})


@app.route("/api/pools/swap", methods=["POST"])
def api_pools_swap():
    """Swap Pool 1 and Pool 2 for Companion (= the GEN7 PCs) and Dolphin5
    together, so the two never disagree (a half swap holds every Dolphin5
    file in pending -- see the pool mismatch banner). Both are checked
    before either changes."""
    c1, c2 = companion_peers.get_config("pool1"), companion_peers.get_config("pool2")
    d1, d2 = dolphin5_control.get_effective_config(1), dolphin5_control.get_effective_config(2)
    missing = [name for name, a, b in (("Companion", c1, c2), ("Dolphin5", d1, d2))
               if not a.get("host") or not b.get("host")]
    if missing:
        return jsonify({"ok": False,
                        "error": " and ".join(missing) + " need a host saved for both pools before swapping"})
    companion_peers.update_config(1, host=c2["host"], port=c2.get("port"))
    companion_peers.update_config(2, host=c1["host"], port=c1.get("port"))
    dolphin5_control.update_config(1, host=d2["host"], port=d2.get("port"))
    dolphin5_control.update_config(2, host=d1["host"], port=d1.get("port"))
    log.info("Both pools swapped: Companion pool1=%s pool2=%s, Dolphin5 pool1=%s pool2=%s",
             c2["host"], c1["host"], d2["host"], d1["host"])
    return jsonify({"ok": True})


@app.route("/api/companion_peers/swap", methods=["POST"])
def api_companion_peers_swap():
    """Swap the saved Pool 1 and Pool 2 Companion host/port (prelims <-> finals)."""
    c1, c2 = companion_peers.get_config("pool1"), companion_peers.get_config("pool2")
    if not c1.get("host") or not c2.get("host"):
        return jsonify({"ok": False, "error": "Both pools need a saved host before swapping"})
    companion_peers.update_config(1, host=c2["host"], port=c2.get("port"))
    companion_peers.update_config(2, host=c1["host"], port=c1.get("port"))
    log.info("Companion pools swapped: pool1=%s pool2=%s", c2["host"], c1["host"])
    return jsonify({"ok": True})


@app.route("/api/companion/me")
def api_companion_me():
    """Same as /api/companion/poolN, with the pool picked from the caller's IP
    via the Peripherals assignment -- so both pool Companions can share one
    unchanging URL even when a machine swaps pools between meets."""
    pool_num = companion_peers.pool_for_ip(request.remote_addr)
    if pool_num is None:
        return jsonify({"active": False, "error": f"{request.remote_addr} is not assigned to a pool in Peripherals"})
    meet = get_active_meet()
    if not meet:
        return jsonify({"active": False, "pool": pool_num})
    state = get_current_heat_state(meet["meet_id"]).get(f"pool{pool_num}", {"active": False})
    return jsonify(dict(state, pool=pool_num))


@app.route("/api/companion/me/<field>")
def api_companion_me_field(field):
    """One field of /api/companion/me as a bare JSON value (e.g. "NEXT HEAT"),
    for Companion versions with no JSONPath action: the Generic HTTP GET's
    response variable then holds the value itself."""
    pool_num = companion_peers.pool_for_ip(request.remote_addr)
    if pool_num is None:
        return jsonify("NO POOL")
    meet = get_active_meet()
    if not meet:
        return jsonify("")
    state = get_current_heat_state(meet["meet_id"]).get(f"pool{pool_num}", {})
    value = state.get(field)
    return jsonify("" if value is None else value)


@app.route("/api/companion/lanes", methods=["GET", "POST"])
def api_companion_lanes():
    """LaneIOString from a pool Companion's RESET action:
    /api/companion/lanes?s=$(custom:LaneIOString). Pool comes from the
    caller's IP (Peripherals). Stored every time, never rejected -- an
    unassigned IP is kept with pool NULL."""
    lane_str = request.values.get("s", "")
    if lane_str == "$NA":
        lane_str = ""
    ip = request.remote_addr
    pool_num = companion_peers.pool_for_ip(ip)
    meet = get_active_meet()
    meet_id = meet["meet_id"] if meet else None
    ev = ht = None
    if meet and pool_num:
        state = get_current_heat_state(meet_id).get(f"pool{pool_num}", {})
        ev, ht = state.get("current_event"), state.get("current_heat")
    received = datetime.now().isoformat(timespec="milliseconds")
    post_id, lanes_off = add_lane_post(meet_id, received, ip, pool_num, lane_str, ev, ht)
    log.info(f"Lane post #{post_id} from {ip} (pool {pool_num}): '{lane_str}' -> off [{lanes_off}] stamped {ev}-{ht}")
    if meet and pool_num:
        raw = companion_state.get_fresh(pool_num)
        announcer_server.on_reset(meet_id, pool_num, raw["heat"] if raw else None, ev, ht)
    return jsonify({"ok": True, "id": post_id, "pool": pool_num, "lanes_off": lanes_off,
                    "stamped_event": ev, "stamped_heat": ht})


@app.route("/api/companion/pool1")
def api_companion_pool1():
    meet = get_active_meet()
    if not meet:
        return jsonify({"active": False})
    state = get_current_heat_state(meet["meet_id"])
    return jsonify(state.get("pool1", {"active": False}))


@app.route("/api/companion/pool2")
def api_companion_pool2():
    meet = get_active_meet()
    if not meet:
        return jsonify({"active": False})
    state = get_current_heat_state(meet["meet_id"])
    return jsonify(state.get("pool2", {"active": False}))


@app.route("/api/companion/pool1/set_heat", methods=["POST"])
def api_companion_set_heat_p1():
    """Set Pool 1 current heat from Bitfocus Companion.
    POST /api/companion/pool1/set_heat?event=$(streamline:event)&heat=$(streamline:heat)
    """
    event = request.args.get("event")
    heat  = request.args.get("heat")
    if event is None or heat is None:
        return jsonify({"error": "Missing event or heat parameter"}), 400
    if event == "$NA" or heat == "$NA":
        # Bitfocus Companion's own "variable unresolved" sentinel — not a real
        # heat, so ignore it rather than letting it reach Dolphin5 chase.
        log.info(f"Companion P1 heat set ignored (unresolved $NA): Event={event} Heat={heat}")
        return jsonify({"status": "ignored", "reason": "unresolved $NA"}), 200
    companion_state.set_heat(1, event, heat)
    log.info(f"Companion P1 heat set: Event={event} Heat={heat}")
    import heat_resolve_log   # step 5, log only
    threading.Thread(target=heat_resolve_log.check_companion,
                     args=(get_active_meet(), 1, event, heat), daemon=True).start()
    return jsonify({"status": "ok", "pool": 1, "event_id": event, "heat": heat})


@app.route("/api/companion/pool1/clear_heat", methods=["POST"])
def api_companion_clear_heat_p1():
    """Clear Pool 1 Companion override — reverts to auto-detection."""
    companion_state.clear_heat(1)
    log.info("Companion P1 heat override cleared")
    return jsonify({"status": "ok", "pool": 1})


@app.route("/api/companion/pool2/set_heat", methods=["POST"])
def api_companion_set_heat_p2():
    """Set Pool 2 current heat from Bitfocus Companion.
    POST /api/companion/pool2/set_heat?event=$(streamline_2:event)&heat=$(streamline_2:heat)
    """
    event = request.args.get("event")
    heat  = request.args.get("heat")
    if event is None or heat is None:
        return jsonify({"error": "Missing event or heat parameter"}), 400
    if event == "$NA" or heat == "$NA":
        # Bitfocus Companion's own "variable unresolved" sentinel — not a real
        # heat, so ignore it rather than letting it force the Pool 2 block visible.
        log.info(f"Companion P2 heat set ignored (unresolved $NA): Event={event} Heat={heat}")
        return jsonify({"status": "ignored", "reason": "unresolved $NA"}), 200
    companion_state.set_heat(2, event, heat)
    log.info(f"Companion P2 heat set: Event={event} Heat={heat}")
    import heat_resolve_log   # step 5, log only
    threading.Thread(target=heat_resolve_log.check_companion,
                     args=(get_active_meet(), 2, event, heat), daemon=True).start()
    return jsonify({"status": "ok", "pool": 2, "event_id": event, "heat": heat})


@app.route("/api/companion/pool2/clear_heat", methods=["POST"])
def api_companion_clear_heat_p2():
    """Clear Pool 2 Companion override — reverts to auto-detection."""
    companion_state.clear_heat(2)
    log.info("Companion P2 heat override cleared")
    return jsonify({"status": "ok", "pool": 2})


@app.route("/api/companion")
def api_companion_both():
    """Returns state for both pools in one call."""
    meet = get_active_meet()
    if not meet:
        return jsonify({"pool1": {"active": False}, "pool2": {"active": False}})
    return jsonify(get_current_heat_state(meet["meet_id"]))


# ---------------------------------------------------------------------------
# ADMIN
# ---------------------------------------------------------------------------

@app.route("/admin/restart", methods=["POST"])
def admin_restart():
    """Restart the server process. Picks up any code changes."""
    def _do_restart():
        time.sleep(1)  # let Flask finish sending the response
        subprocess.Popen([sys.executable] + sys.argv)
        os._exit(0)
    threading.Thread(target=_do_restart, daemon=True).start()
    log.info("Server restart requested via dashboard")
    return jsonify({"status": "restarting"})


# ---------------------------------------------------------------------------
# RACE LOG EXPORT
# ---------------------------------------------------------------------------

@app.route("/api/export/race_log")
def api_export_race_log():
    meet = get_active_meet()
    if not meet:
        abort(400, "No active meet")
    path = export_race_log_csv(meet["meet_id"])
    return jsonify({"exported": path})


# ---------------------------------------------------------------------------
# TRENDS
# ---------------------------------------------------------------------------

@app.route("/api/trends")
def api_trends():
    meet = get_active_meet()
    if not meet:
        return jsonify({"error": "No active meet", "rows": []})

    from database import get_conn
    with get_conn() as conn:
        race_rows = conn.execute(
            """SELECT r.event_id, r.heat, r.active_lanes, r.off_times,
                      r.button_a_times, r.button_b_times,
                      r.dolphin_watch_a, r.dolphin_watch_b, r.dolphin_watch_c,
                      r.dolphin_filename IS NOT NULL AS has_dolphin,
                      s.heat_label, s.heat_order
               FROM race_log r
               LEFT JOIN schedule s
                 ON s.meet_id = r.meet_id
                 AND s.event_id = r.event_id
                 AND s.heat = r.heat
               WHERE r.meet_id = ? AND r.active_lanes IS NOT NULL
               ORDER BY r.id ASC""",
            (meet["meet_id"],)
        ).fetchall()

    def parse_arr(raw):
        try:
            return json.loads(raw) if raw else [None] * 8
        except Exception:
            return [None] * 8

    rows = []
    for row in race_rows:
        try:
            active = [int(x) for x in row["active_lanes"].split(",") if x.strip()]
        except Exception:
            active = []
        rows.append({
            "event_id":   row["event_id"],
            "heat":       row["heat"],
            "heat_label": row["heat_label"],
            "active":     active,
            "off":        parse_arr(row["off_times"]),
            "btn_a":      parse_arr(row["button_a_times"]),
            "btn_b":      parse_arr(row["button_b_times"]),
            "has_dolphin": bool(row["has_dolphin"]),
            "watch_a":    parse_arr(row["dolphin_watch_a"]),
            "watch_b":    parse_arr(row["dolphin_watch_b"]),
            "watch_c":    parse_arr(row["dolphin_watch_c"]),
        })

    return jsonify({"meet": meet, "rows": rows})


# ---------------------------------------------------------------------------
# SNAPSHOT HISTORY ROUTES (read-only, from snapshot .db files)
# ---------------------------------------------------------------------------

def _resolve_snapshot(filename):
    """Validate snapshot filename and return its absolute path, or abort."""
    if not filename.startswith("cts_tracker_"):
        abort(400, "Invalid snapshot filename")
    path = os.path.join(config.SNAPSHOT_DIR, filename)
    snap_root = os.path.normpath(config.SNAPSHOT_DIR) + os.sep
    if not os.path.normpath(path).startswith(snap_root):
        abort(400, "Invalid snapshot path")
    if not os.path.isfile(path):
        abort(404, "Snapshot file not found")
    return path


@app.route("/api/snapshots")
def api_snapshots():
    snaps = get_snapshots()
    for s in snaps:
        path = os.path.join(config.SNAPSHOT_DIR, s["snapshot_file"])
        s["exists"]     = os.path.isfile(path)
        s["size_bytes"] = os.path.getsize(path) if s["exists"] else None
        # created_at is UTC — derive local time from the filename instead
        # filename format: cts_tracker_YYYY-MM-DD_HH-MM-SS.db
        try:
            ts = s["snapshot_file"].replace("cts_tracker_", "").replace(".db", "")
            date_part, time_part = ts.split("_", 1)
            s["local_time"] = date_part + " " + time_part.replace("-", ":")
        except Exception:
            s["local_time"] = s["created_at"]
        # Pull meet name and meet_id directly from the snapshot file
        s["meet_name"] = None
        s["meet_id"]   = None
        if s["exists"]:
            try:
                meets = get_all_meets(db_path=path)
                if meets:
                    s["meet_name"] = meets[0]["meet_name"]
                    s["meet_id"]   = meets[0]["meet_id"]
            except Exception:
                pass
    return jsonify(snaps)


@app.route("/api/snapshots/<filename>/meets")
def api_snapshot_meets(filename):
    snap_path = _resolve_snapshot(filename)
    return jsonify(get_all_meets(db_path=snap_path))


@app.route("/api/snapshots/<filename>/dashboard/<meet_id>")
def api_snapshot_dashboard(filename, meet_id):
    snap_path = _resolve_snapshot(filename)
    meets = {m["meet_id"]: m for m in get_all_meets(db_path=snap_path)}
    if meet_id not in meets:
        abort(404, "Meet not found in snapshot")
    rows = get_race_dashboard(meet_id, db_path=snap_path)
    return jsonify({"meet": meets[meet_id], "rows": rows})


@app.route("/api/snapshots/<filename>/export/<meet_id>", methods=["POST"])
def api_snapshot_export(filename, meet_id):
    snap_path = _resolve_snapshot(filename)
    meets = {m["meet_id"]: m for m in get_all_meets(db_path=snap_path)}
    if meet_id not in meets:
        abort(404, "Meet not found in snapshot")
    rows = get_full_log(meet_id, db_path=snap_path)
    timestamp  = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    snap_tag   = filename.replace("cts_tracker_", "").replace(".db", "")
    export_path = os.path.join(config.BACKUP_DIR, f"{timestamp}_snapshot_{snap_tag}_{meet_id}.csv")
    if rows:
        with open(export_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=rows[0].keys())
            writer.writeheader()
            writer.writerows(rows)
    return jsonify({"exported": export_path})


# ---------------------------------------------------------------------------
# CLIENT HEARTBEAT
# ---------------------------------------------------------------------------

@app.route("/api/heartbeat", methods=["POST"])
def api_heartbeat():
    """Receive a status heartbeat from a client machine."""
    data = request.json or {}
    machine_id = data.get("machine_id")
    if not machine_id:
        return jsonify({"error": "machine_id required"}), 400
    with _clients_lock:
        _clients[machine_id] = {
            "machine_id":     machine_id,
            "machine_type":   data.get("machine_type"),
            "last_seen":      datetime.now(),
            "ahk_scripts":    data.get("ahk_scripts", []),
            "vicreo_running": data.get("vicreo_running"),
            "programs":       data.get("programs"),
            "share_ok":       data.get("share_ok"),
            "dolphin_ok":     data.get("dolphin_ok"),
            "cts_ok":         data.get("cts_ok"),
            "dolphin5_running": data.get("dolphin5_running"),
            "client_version": data.get("client_version"),
            "share_folder":   data.get("share_folder"),
            "install_dir":    data.get("install_dir"),
            "install_ok":     data.get("install_ok"),
        }
    reply = {"ok": True, "log_mirror_fast": logs_page_watched()}
    folder = data.get("share_folder")
    if folder:
        with _redeploy_lock:
            requested = _redeploy_requests.pop(folder, None)
        if requested and time.time() - requested <= 300:   # stale requests are dropped
            reply["redeploy"] = True
            log.info(f"Re-deploy sent to {machine_id} ({folder})")
    return jsonify(reply)


# ---------------------------------------------------------------------------
# PRE-SESSION CHECKLIST
# ---------------------------------------------------------------------------

def _client_rows():
    """Last known status for all client.py machines, used by the Timing
    Machine Clients checklist item (this used to be its own Clients tab --
    retired 2026-08-02, folded into the checklist instead)."""
    now = datetime.now()
    with _clients_lock:
        rows = [
            {
                "machine_id":     c["machine_id"],
                "machine_type":   c.get("machine_type"),
                "online":         (now - c["last_seen"]).total_seconds() <= HEARTBEAT_STALE,
                "last_seen":      c["last_seen"].strftime("%H:%M:%S"),
                "ahk_scripts":    c["ahk_scripts"],
                "vicreo_running": c["vicreo_running"],
                "programs":       c.get("programs"),
                "share_ok":       c["share_ok"],
                "dolphin_ok":     c["dolphin_ok"],
                "cts_ok":         c["cts_ok"],
                "dolphin5_running": c["dolphin5_running"],
                "client_version": c.get("client_version"),
                "share_folder":   c.get("share_folder"),
                "install_dir":    c.get("install_dir"),
                "install_ok":     c.get("install_ok"),
            }
            for c in _clients.values()
        ]
    rows.sort(key=lambda r: r["machine_id"])
    return rows


@app.route("/api/checklist")
def api_checklist():
    meet = get_active_meet()
    items = get_checklist_items()
    context = {
        "meet": meet,
        "clients": _client_rows(),
    }
    items = checklist.evaluate_items(items, context)
    state = get_checklist_state(meet["meet_id"]) if meet else {}
    for item in items:
        s = state.get(item["id"])
        item["checked"] = bool(s and s["checked"])
        item["checked_at"] = s["checked_at"] if s else None
    return jsonify({"items": items, "meet": meet})


@app.route("/api/checklist/check", methods=["POST"])
def api_checklist_check():
    meet = get_active_meet()
    if not meet:
        return jsonify({"error": "No active meet"}), 400
    data = request.json or {}
    item_id = data.get("item_id")
    checked = bool(data.get("checked"))
    if not item_id:
        return jsonify({"error": "item_id required"}), 400
    set_checklist_state(item_id, meet["meet_id"], checked)
    return jsonify({"ok": True})


@app.route("/api/checklist/notes", methods=["GET"])
def api_checklist_notes_get():
    return jsonify({"notes": get_checklist_notes()})


@app.route("/api/checklist/notes", methods=["POST"])
def api_checklist_notes_post():
    data = request.json or {}
    text = (data.get("text") or "").strip()
    if not text:
        return jsonify({"error": "text required"}), 400
    note_id = add_checklist_note(text)
    return jsonify({"ok": True, "id": note_id})


@app.route("/api/checklist/notes/<int:note_id>", methods=["DELETE"])
def api_checklist_notes_delete(note_id):
    ok = delete_checklist_note(note_id)
    return jsonify({"ok": ok})


# ---------------------------------------------------------------------------
# OBS CONTROL
# ---------------------------------------------------------------------------

import obs_control


@app.route("/api/obs/status")
def api_obs_status():
    """Return connection + stream status for both OBS instances."""
    return jsonify({
        "obs1":        obs_control.get_status(1),
        "obs2":        obs_control.get_status(2),
        "configs":     {str(k): v for k, v in obs_control.get_configs().items()},
        "scheduled":   {str(k): v for k, v in obs_control.get_scheduled_times().items()},
        "settings_at": {str(k): v for k, v in obs_control.get_settings_applied_at().items()},
    })


@app.route("/api/obs/config", methods=["POST"])
def api_obs_config():
    """Update host/password for one or both OBS instances."""
    data = request.json or {}
    for i in [1, 2]:
        key = f"obs{i}"
        if key in data:
            obs_control.update_config(i, **{
                k: v for k, v in data[key].items()
                if k in ("host", "port", "password")
            })
    return jsonify({"ok": True})


@app.route("/api/obs/stream_settings", methods=["POST"])
def api_obs_stream_settings():
    """Push RTMP URL and stream key to one OBS instance."""
    data     = request.json or {}
    instance = int(data.get("instance", 0))
    url      = data.get("url", "").strip()
    key      = data.get("key", "").strip()
    if instance not in (1, 2):
        return jsonify({"error": "instance must be 1 or 2"}), 400
    if not url:
        return jsonify({"error": "url is required"}), 400
    return jsonify(obs_control.set_stream_settings(instance, url, key))


@app.route("/api/obs/start", methods=["POST"])
def api_obs_start():
    """Switch to Intro scene, wait 5s, then start streaming on one OBS instance."""
    data     = request.json or {}
    instance = int(data.get("instance", 0))
    if instance not in (1, 2):
        return jsonify({"error": "instance must be 1 or 2"}), 400
    return jsonify(obs_control.start_stream(instance))


@app.route("/api/obs/schedule", methods=["POST"])
def api_obs_schedule():
    """Schedule one OBS instance to start streaming at a given time."""
    data           = request.json or {}
    instance       = int(data.get("instance", 0))
    t              = data.get("time", "").strip()
    offset_minutes = int(data.get("offset_minutes", 10))
    if instance not in (1, 2):
        return jsonify({"error": "instance must be 1 or 2"}), 400
    if not t:
        return jsonify({"error": "time is required"}), 400
    try:
        result = obs_control.schedule_stream_start(instance, t, offset_minutes)
        return jsonify(result)
    except ValueError as e:
        return jsonify({"error": str(e)}), 400


@app.route("/api/obs/schedule", methods=["DELETE"])
def api_obs_cancel_schedule():
    """Cancel a pending scheduled stream start for one OBS instance."""
    data     = request.json or {}
    instance = int(data.get("instance", 0))
    if instance not in (1, 2):
        return jsonify({"error": "instance must be 1 or 2"}), 400
    obs_control.cancel_schedule(instance)
    return jsonify({"cancelled": True})


import dolphin5_control


@app.route("/api/dolphin5/status")
def api_dolphin5_status():
    """Return connection/chase status + current config for both pools."""
    return jsonify({
        "running": dolphin5_control.is_running(),
        "pool1":   dolphin5_control.get_connection_status(1),
        "pool2":   dolphin5_control.get_connection_status(2),
        "configs": {
            "1": dolphin5_control.get_effective_config(1),
            "2": dolphin5_control.get_effective_config(2),
        },
    })


@app.route("/api/dolphin5/config", methods=["POST"])
def api_dolphin5_config():
    """Save host/port for one Dolphin5 pool. Persists and reconnects immediately."""
    data = request.json or {}
    for i in (1, 2):
        key = f"pool{i}"
        if key in data:
            host = (data[key].get("host") or "").strip() or None
            port = data[key].get("port")
            port = int(port) if port not in (None, "") else None
            dolphin5_control.update_config(i, host=host, port=port)
    return jsonify({"ok": True})


@app.route("/api/dolphin5/swap", methods=["POST"])
def api_dolphin5_swap():
    """Swap Pool 1 and Pool 2 Dolphin5 host/port (prelims <-> finals). Both
    connections drop and reconnect to the new hosts. AHK MM modes stay with
    the pool, so they follow the swap to the other PC."""
    c1, c2 = dolphin5_control.get_effective_config(1), dolphin5_control.get_effective_config(2)
    if not c1.get("host") or not c2.get("host"):
        return jsonify({"ok": False, "error": "Both pools need a host before swapping"})
    dolphin5_control.update_config(1, host=c2["host"], port=c2.get("port"))
    dolphin5_control.update_config(2, host=c1["host"], port=c1.get("port"))
    log.info("Dolphin5 pools swapped: pool1=%s pool2=%s", c2["host"], c1["host"])
    return jsonify({"ok": True})


# Saved in the database so a restart keeps each pool's mode; config's
# AHK_IMPORT_MODE is only the starting value for a pool never set.
AHK_IMPORT_MODES = ("none", "dolphin", "both", "adjudicate")
_ahk_import_mode = {1: config.AHK_IMPORT_MODE, 2: config.AHK_IMPORT_MODE}
_ahk_modes_loaded = False


def _load_ahk_modes_once():
    """Read the saved modes on first use (after init_db has made the table)."""
    global _ahk_modes_loaded
    if _ahk_modes_loaded:
        return
    _ahk_modes_loaded = True
    import database
    try:
        for p, m in database.get_ahk_import_modes().items():
            if p in _ahk_import_mode and m in AHK_IMPORT_MODES:
                _ahk_import_mode[p] = m
    except Exception:
        log.exception("Could not load saved AHK import modes; using %s", config.AHK_IMPORT_MODE)
# Last AHK poll per pool, plus the last poll whose IP matched neither pool.
_ahk_last_poll = {1: None, 2: None, "unmatched": None}


def _ahk_pool_for_ip(ip):
    """Which pool an AHK poll came from: the pool whose Dolphin5 TCP host
    (Peripherals > Dolphin5) is this IP, since the AHK runs on that pool's
    Dolphin PC. Hostnames are resolved. None if neither matches."""
    for pool in (1, 2):
        host = (dolphin5_control.get_effective_config(pool).get("host") or "").strip()
        if not host:
            continue
        try:
            host_ip = socket.gethostbyname(host)
        except OSError:
            host_ip = host
        if ip in (host, host_ip):
            return pool
    return None


@app.route("/api/ahk/import_mode", methods=["GET", "POST"])
def api_ahk_import_mode():
    """What the Dolphin5 AHK does in Meet Manager each heat, per pool:
    "none" (no Meet Manager interaction at all -- only the reset-dialog
    autoclick), "dolphin" (Dolphin only), "both" (CTS F3 + Dolphin), or
    "adjudicate" (CTS F3, Dolphin, adjudicate ^K).

    AHK GET (?plain=1): plain-text mode for the calling PC's pool, found from
    its IP via _ahk_pool_for_ip; ?pool=N overrides; an unmatched PC gets
    "none". Dashboard GET (no plain): JSON for both pools.
    POST {"pool": 1|2, "mode": ...}. Older AHK copies only recognise "both";
    anything else (including "none") is Dolphin-only to them.
    """
    _load_ahk_modes_once()
    if request.method == "POST":
        body = request.json or {}
        mode = (body.get("mode") or "").strip().lower()
        try:
            pool = int(body.get("pool") or 1)
        except (TypeError, ValueError):
            pool = 0
        if mode not in AHK_IMPORT_MODES or pool not in (1, 2):
            return jsonify({"error": "pool must be 1 or 2 and mode one of " + ", ".join(AHK_IMPORT_MODES)}), 400
        _ahk_import_mode[pool] = mode
        try:
            import database
            database.save_ahk_import_mode(pool, mode)
        except Exception:
            log.exception("Could not save AHK import mode for pool %s", pool)
        log.info("AHK import mode for pool %s set to %s", pool, mode)

    if request.args.get("plain"):
        ip = request.remote_addr
        pool = request.args.get("pool", type=int)
        if pool not in (1, 2):
            pool = _ahk_pool_for_ip(ip)
            if pool is None:
                # Unknown PC (pool's Dolphin5 host blank or wrong): safest is to
                # leave Meet Manager alone rather than guess a pool.
                _ahk_last_poll["unmatched"] = {"ip": ip, "at": datetime.now().isoformat(timespec="seconds")}
                return "none", 200, {"Content-Type": "text/plain"}
        _ahk_last_poll[pool] = {"ip": ip, "at": datetime.now().isoformat(timespec="seconds")}
        return _ahk_import_mode[pool], 200, {"Content-Type": "text/plain"}
    return jsonify({"modes": {str(p): m for p, m in _ahk_import_mode.items()},
                    "last_poll": {str(k): v for k, v in _ahk_last_poll.items()}})


@app.route("/api/dolphin5/start", methods=["POST"])
def api_dolphin5_start():
    """Turn Dolphin5 TCP control on. Idempotent."""
    dolphin5_control.start()
    return jsonify({"running": dolphin5_control.is_running()})


@app.route("/api/dolphin5/stop", methods=["POST"])
def api_dolphin5_stop():
    """Stop Dolphin5 TCP control: chase off, connections dropped. Idempotent."""
    dolphin5_control.stop()
    return jsonify({"running": dolphin5_control.is_running()})


@app.route("/api/dolphin5/pool<int:pool_num>/load_events", methods=["POST"])
def api_dolphin5_load_events(pool_num):
    """Manual button only: clearEvents + setEventInfo 1-200 on one pool."""
    import dolphin5_events
    if pool_num not in (1, 2):
        return jsonify({"ok": False, "message": "Unknown pool"}), 400
    ok, message = dolphin5_events.load_events(pool_num)
    return jsonify({"ok": ok, "message": message}), (200 if ok else 409)


@app.route("/api/dolphin5/pool<int:pool_num>/load_program_events", methods=["POST"])
def api_dolphin5_load_program_events(pool_num):
    """Manual button only: clearEvents + every Meet Program event (+999) on one pool."""
    import dolphin5_events
    if pool_num not in (1, 2):
        return jsonify({"ok": False, "message": "Unknown pool"}), 400
    ok, message = dolphin5_events.load_program_events(pool_num)
    return jsonify({"ok": ok, "message": message}), (200 if ok else 409)


# ---------------------------------------------------------------------------
# PA ANNOUNCER  (announcer_server.py; helper runs on the PC wired to the PA)
# ---------------------------------------------------------------------------

import announcer_server


@app.route("/api/announcer/heartbeat", methods=["POST"])
def api_announcer_heartbeat():
    announcer_server.record_heartbeat(request.remote_addr, request.json or {})
    return jsonify({"ok": True, "enabled": announcer_server.is_enabled(),
                    "reset_duck": announcer_server.reset_duck_enabled(),
                    "voice": announcer_server.voice_settings()})


@app.route("/api/announcer/status")
def api_announcer_status():
    return jsonify({
        "enabled": announcer_server.is_enabled(),
        "reset_duck": announcer_server.reset_duck_enabled(),
        "ready": announcer_server.ready_word(),
        "helper": announcer_server.helper_status(),
        "last": announcer_server.last_announcement(),
        "lock": announcer_server.get_lock(),
        "label": announcer_server.label_word(1),
        "next_text": announcer_server.next_text(1),
        "voice": announcer_server.voice_settings(),
        "problems": announcer_server.problems(),
    })


@app.route("/api/announcer/problems")
def api_announcer_problems():
    """Dashboard banner (polled with the main view): light, no schedule work."""
    return jsonify({"problems": announcer_server.problems()})


@app.route("/api/announcer/voice", methods=["POST"])
def api_announcer_voice():
    """Peripherals: save voice settings (heat_speed, event_speed, event_pause,
    speech_volume) and send them to the helper."""
    r = announcer_server.set_voice_settings(request.values.to_dict())
    return jsonify(r), (200 if r["ok"] else 400)


@app.route("/api/announcer/test", methods=["POST"])
def api_announcer_test():
    """Peripherals: sample event line + heat line over the PA."""
    try:
        announcer_server.test_voice()
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 503


@app.route("/api/announcer/reset_duck", methods=["POST"])
def api_announcer_reset_duck():
    announcer_server.set_reset_duck(request.values.get("on", "1") not in ("0", "false", "off"))
    return jsonify({"ok": True, "reset_duck": announcer_server.reset_duck_enabled()})


@app.route("/api/announcer/lock_check")
def api_announcer_lock_check():
    """Peripherals: what a manual lock of ?event=&heat= would say, plus warnings."""
    return jsonify(announcer_server.check_manual(request.values.get("event"),
                                                 request.values.get("heat")))


@app.route("/api/announcer/lock", methods=["POST"])
def api_announcer_lock():
    """Peripherals: lock ?event=&heat= by hand (replaced by the next refresh)."""
    return jsonify(announcer_server.manual_lock(request.values.get("event"),
                                                request.values.get("heat")))


@app.route("/api/announcer/current_heat")
def api_announcer_current_heat():
    return jsonify(announcer_server.current_heat(1) or {})


@app.route("/api/announcer/music_up", methods=["POST"])
def api_announcer_music_up():
    try:
        announcer_server.music_up()
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 503


@app.route("/api/announcer/enabled", methods=["POST"])
def api_announcer_enabled():
    announcer_server.set_enabled(request.values.get("on", "1") not in ("0", "false", "off"))
    return jsonify({"ok": True, "enabled": announcer_server.is_enabled()})


def _announcer_pool():
    """Pool from ?pool=, else from the calling Companion's IP, else pool 1."""
    p = request.values.get("pool")
    if p in ("1", "2"):
        return int(p)
    return companion_peers.pool_for_ip(request.remote_addr) or 1


@app.route("/api/announcer/preview")
def api_announcer_preview():
    """What the announce button would say right now, without saying it."""
    return jsonify(dict(announcer_server.plan(_announcer_pool()),
                        lock=announcer_server.get_lock()))


@app.route("/api/announcer/say", methods=["GET", "POST"])
def api_announcer_say():
    """Test: speak any text (?text=...)."""
    try:
        announcer_server.say_text((request.values.get("text") or "").strip()[:300])
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 503


@app.route("/api/companion/announce", methods=["GET", "POST"])
def api_companion_announce():
    """The Companion announce button: says the heat locked at the last Reset.
    (An old ?which= in the button URL is ignored.)"""
    return jsonify(announcer_server.announce(_announcer_pool()))


@app.route("/api/companion/announce_refresh", methods=["GET", "POST"])
def api_companion_announce_refresh():
    """Race clock 7 s (.119 Companion): lock the heat after the one being
    swum. Always pool 1 for now (single-pool announcer)."""
    return jsonify(announcer_server.refresh_from_clock(1))


@app.route("/api/companion/announce_label")
def api_companion_announce_label():
    """Label for the Announce button: "ANN E10 H4", or "ANN --" when it
    would stay silent."""
    return jsonify(announcer_server.label_word(_announcer_pool()))


@app.route("/api/companion/announcer_ready")
def api_companion_announcer_ready():
    """Bare word for a Companion button label: READY / OFFLINE / OFF / NO VOICE."""
    return jsonify(announcer_server.ready_word())
