"""
database.py - Database connection, schema, and all query/write functions.
"""

import csv
import json
import logging
import math
import os
import re
import sqlite3
import threading
import time
from contextlib import contextmanager
from datetime import datetime

import config
import companion_state

log = logging.getLogger("cts_tracker")

# ===========================================================================
# CONNECTION MANAGEMENT
# ===========================================================================

_write_lock = threading.Lock()


@contextmanager
def get_conn():
    """Yield a read-only connection. WAL mode allows unlimited concurrent readers."""
    conn = sqlite3.connect(config.DB_PATH, detect_types=sqlite3.PARSE_DECLTYPES)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
    finally:
        conn.close()


@contextmanager
def get_write_conn():
    """Yield an exclusive write connection protected by a thread lock."""
    with _write_lock:
        conn = sqlite3.connect(config.DB_PATH, detect_types=sqlite3.PARSE_DECLTYPES)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()


# ===========================================================================
# SCHEMA
# ===========================================================================

SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS meets (
    meet_id     TEXT PRIMARY KEY,
    meet_name   TEXT NOT NULL,
    meet_date   TEXT,
    location    TEXT,
    active      INTEGER NOT NULL DEFAULT 0,
    created_at  TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS schedule (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    meet_id          TEXT NOT NULL REFERENCES meets(meet_id),
    session          TEXT NOT NULL,
    event_id         TEXT NOT NULL,
    event_name       TEXT NOT NULL,
    heat             TEXT NOT NULL,
    heat_label       TEXT,
    heat_type        TEXT,
    projected_start  TEXT,
    heat_order       INTEGER,
    override_start   TEXT,
    session_report_start TEXT,
    session_report_imported_at TEXT,
    imported_at      TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE(meet_id, session, event_id, heat)
);

CREATE TABLE IF NOT EXISTS race_log (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    meet_id                 TEXT NOT NULL REFERENCES meets(meet_id),
    session                 TEXT,
    event_id                TEXT,
    heat                    TEXT,
    source                  TEXT NOT NULL DEFAULT 'cts',
    round                   TEXT,
    cts_race_num            INTEGER,
    cts_start_time          TEXT,
    cts_file_time           TEXT,
    cts_source_machine      TEXT,
    cts_filename            TEXT,
    dolphin_race_num        INTEGER,
    dolphin_dataset         INTEGER,
    dolphin_file_time       TEXT,
    dolphin_source_machine  TEXT,
    dolphin_filename        TEXT,
    match_delta_sec         REAL,
    matched                 INTEGER NOT NULL DEFAULT 0,
    manually_edited         INTEGER NOT NULL DEFAULT 0,
    active_lanes            TEXT,
    missing_lanes           TEXT,
    off_times               TEXT,
    button_a_times          TEXT,
    button_b_times          TEXT,
    dolphin_watch_a         TEXT,
    dolphin_watch_b         TEXT,
    dolphin_watch_c         TEXT,
    dolphin_source_format   TEXT NOT NULL DEFAULT 'do3',
    dolphin5_race_num       INTEGER,
    dolphin5_file_time      TEXT,
    dolphin5_source_machine TEXT,
    dolphin5_filename       TEXT,
    dolphin5_match_delta_sec REAL,
    dolphin5_watch_a        TEXT,
    dolphin5_watch_b        TEXT,
    dolphin5_watch_c        TEXT,
    ingested_at             TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS pending_dolphin (
    id                     INTEGER PRIMARY KEY AUTOINCREMENT,
    dolphin_race_num       INTEGER NOT NULL,
    dolphin_dataset        INTEGER,
    file_time              TEXT NOT NULL,
    source_machine         TEXT NOT NULL,
    filename               TEXT NOT NULL,
    raw_data               TEXT,
    dolphin_source_format  TEXT NOT NULL DEFAULT 'do3',
    arrived_at             TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS pending_cts (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    source          TEXT NOT NULL DEFAULT 'cts',
    cts_race_num    INTEGER,
    event_id        TEXT,
    heat            TEXT,
    cts_start_time  TEXT,
    file_time       TEXT,
    source_machine  TEXT,
    filename        TEXT,
    raw_data        TEXT,
    arrived_at      TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS ingestion_log (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    filename        TEXT NOT NULL,
    file_type       TEXT NOT NULL,
    source_machine  TEXT,
    file_time       TEXT,
    status          TEXT NOT NULL,
    error_message   TEXT,
    ingested_at     TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS snapshots (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    snapshot_file  TEXT NOT NULL,
    trigger        TEXT NOT NULL,
    created_at     TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS checklist_items (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    label           TEXT NOT NULL,
    category        TEXT NOT NULL DEFAULT 'manual',
    checker_type    TEXT,
    checker_params  TEXT,
    sort_order      INTEGER NOT NULL DEFAULT 0,
    active          INTEGER NOT NULL DEFAULT 1,
    created_at      TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS checklist_state (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    item_id     INTEGER NOT NULL REFERENCES checklist_items(id),
    meet_id     TEXT NOT NULL REFERENCES meets(meet_id),
    checked     INTEGER NOT NULL DEFAULT 0,
    checked_at  TEXT,
    UNIQUE(item_id, meet_id)
);

CREATE TABLE IF NOT EXISTS checklist_notes (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    note_text   TEXT NOT NULL,
    created_at  TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS dolphin5_config (
    pool_num    INTEGER PRIMARY KEY,
    host        TEXT,
    port        INTEGER,
    updated_at  TEXT NOT NULL DEFAULT (datetime('now'))
);

-- Peripherals > AHK MM import mode per pool, kept across restarts.
CREATE TABLE IF NOT EXISTS ahk_import_mode (
    pool_num    INTEGER PRIMARY KEY,
    mode        TEXT NOT NULL,
    updated_at  TEXT NOT NULL DEFAULT (datetime('now'))
);

-- Event names as listed in MM's Session Report: a backup to schedule.event_name
-- (from the Meet Program), and the only name source for an event that's in
-- the Session Report but not the Meet Program.
CREATE TABLE IF NOT EXISTS session_report_events (
    meet_id     TEXT NOT NULL,
    event_id    TEXT NOT NULL,
    event_name  TEXT NOT NULL,
    session     TEXT,
    imported_at TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (meet_id, event_id)
);

-- Session Report, one row per event + round (session-report-first schedule,
-- 2026-12-15). A P/F meet lists an event twice (prelims + finals session), and
-- a split final twice (Finals-S + Finals-2). first_heat numbers heats across
-- the parts of one round: Finals-S 1-3, Finals-2 4-5.
CREATE TABLE IF NOT EXISTS session_report_entries (
    meet_id       TEXT NOT NULL,
    session       TEXT NOT NULL,
    session_order INTEGER,
    day           INTEGER,
    round         TEXT NOT NULL,
    event_id      TEXT NOT NULL,
    event_name    TEXT,
    heats         INTEGER,
    first_heat    INTEGER,
    starts_at     TEXT,
    PRIMARY KEY (meet_id, session, event_id, round)
);

-- Breaks between events (display only). Kept apart from schedule so
-- next-heat, Companion, the announcer and auto-scroll never see them. MM's
-- heat times already include breaks, so these never shift heat times.
-- source: 'session_report' (replaced on each re-import) or 'manual' (kept).
CREATE TABLE IF NOT EXISTS schedule_breaks (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    meet_id         TEXT NOT NULL,
    session         TEXT,
    after_event_id  TEXT NOT NULL,
    minutes         INTEGER NOT NULL,
    label           TEXT,
    source          TEXT NOT NULL DEFAULT 'manual',
    created_at      TEXT NOT NULL DEFAULT (datetime('now'))
);

-- Server-wide settings, kept across restarts (key/value).
CREATE TABLE IF NOT EXISTS app_settings (
    key         TEXT PRIMARY KEY,
    value       TEXT,
    updated_at  TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS companion_config (
    pool_num    INTEGER PRIMARY KEY,
    host        TEXT,
    port        INTEGER,
    updated_at  TEXT NOT NULL DEFAULT (datetime('now'))
);

-- Every LaneIOString post from a pool Companion's RESET action, kept as-is
-- (nothing dismissed). Matched to a .gen by pool + time at display time;
-- stamped_event/heat is the pool's current heat when the post arrived, kept
-- as a cross-check on that time match.
CREATE TABLE IF NOT EXISTS lane_posts (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    meet_id         TEXT,
    received_at     TEXT NOT NULL,      -- local time, same clock as .gen receipt
    source_ip       TEXT,
    pool_num        INTEGER,            -- NULL = IP not assigned in Peripherals
    lane_io_string  TEXT,
    lanes_off       TEXT,               -- e.g. "3,7" (odd press count)
    stamped_event   TEXT,
    stamped_heat    TEXT
);
"""


# Dolphin5 .xml gets its own slot on race_log so it doesn't compete with
# Dolphin4 .do3 (dolphin_* columns) while both run in parallel.
DOLPHIN5_COLUMN_MIGRATIONS = [
    "ALTER TABLE race_log ADD COLUMN dolphin5_race_num INTEGER",
    "ALTER TABLE race_log ADD COLUMN dolphin5_file_time TEXT",
    "ALTER TABLE race_log ADD COLUMN dolphin5_source_machine TEXT",
    "ALTER TABLE race_log ADD COLUMN dolphin5_filename TEXT",
    "ALTER TABLE race_log ADD COLUMN dolphin5_match_delta_sec REAL",
    "ALTER TABLE race_log ADD COLUMN dolphin5_watch_a TEXT",
    "ALTER TABLE race_log ADD COLUMN dolphin5_watch_b TEXT",
    "ALTER TABLE race_log ADD COLUMN dolphin5_watch_c TEXT",
]


# Session-report-first schedule (2026-12-15):
#   sr_round       Session Report round of the row (Prelims/Finals/Finals-S/Finals-2)
#   program_batch  time of the last Meet Program import that listed this heat
#   import_flag    mismatch note shown as a badge (extra/missing heat, not in SR)
#   auto_hidden    1 = hidden by an import (heat missing from the program);
#                  only these are unhidden again when the program lists them
#   row_source     'manual' for Add Heat rows: imports never move or hide them
SCHEDULE_SR_FIRST_MIGRATIONS = [
    "ALTER TABLE schedule ADD COLUMN sr_round TEXT",
    "ALTER TABLE schedule ADD COLUMN program_batch TEXT",
    "ALTER TABLE schedule ADD COLUMN import_flag TEXT",
    "ALTER TABLE schedule ADD COLUMN auto_hidden INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE schedule ADD COLUMN row_source TEXT",
]


def init_db():
    """Create all tables if they don't exist. Safe to call on every startup."""
    log.info(f"Initializing database at {config.DB_PATH}")
    with get_write_conn() as conn:
        conn.executescript(SCHEMA)
        # Migrations for columns added after initial schema
        for sql in [
            "ALTER TABLE race_log ADD COLUMN dolphin_dataset INTEGER",
            "ALTER TABLE pending_dolphin ADD COLUMN dolphin_dataset INTEGER",
            "ALTER TABLE race_log ADD COLUMN button_a_times TEXT",
            "ALTER TABLE race_log ADD COLUMN button_b_times TEXT",
            "ALTER TABLE race_log ADD COLUMN dolphin_watch_a TEXT",
            "ALTER TABLE race_log ADD COLUMN dolphin_watch_b TEXT",
            "ALTER TABLE race_log ADD COLUMN dolphin_watch_c TEXT",
            "ALTER TABLE pending_dolphin ADD COLUMN raw_data TEXT",
            "ALTER TABLE race_log ADD COLUMN source TEXT NOT NULL DEFAULT 'cts'",
            "ALTER TABLE race_log ADD COLUMN round TEXT",
            "ALTER TABLE pending_cts ADD COLUMN source TEXT NOT NULL DEFAULT 'cts'",
            "ALTER TABLE schedule ADD COLUMN session_report_start TEXT",
            "ALTER TABLE race_log ADD COLUMN dolphin_source_format TEXT NOT NULL DEFAULT 'do3'",
            "ALTER TABLE pending_dolphin ADD COLUMN dolphin_source_format TEXT NOT NULL DEFAULT 'do3'",
            "ALTER TABLE schedule ADD COLUMN session_report_imported_at TEXT",
            "ALTER TABLE checklist_items ADD COLUMN notes TEXT",
            "ALTER TABLE schedule ADD COLUMN hidden INTEGER NOT NULL DEFAULT 0",
            *SCHEDULE_SR_FIRST_MIGRATIONS,
            "ALTER TABLE schedule_breaks ADD COLUMN hidden INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE race_log ADD COLUMN schedule_id INTEGER",
            *DOLPHIN5_COLUMN_MIGRATIONS,
        ]:
            try:
                conn.execute(sql)
            except Exception:
                pass  # Column already exists
    _seed_checklist_items()
    _backfill_checklist_notes()
    link_active_meet()
    _split_timing_clients_item()
    log.info("Database ready.")


# ===========================================================================
# RACE -> SCHEDULE ROW LINKING (2026-12-12)
# ===========================================================================
# The same event+heat can appear on more than one schedule row (prelims in
# the morning, finals at night). Each race is linked to exactly one row via
# race_log.schedule_id, so each row shows its own race. Hybrid rule:
#   1. GEN7's round letter (from the .gen name) picks the row whose type fits
#      (P -> Prelims/Timed Finals, F -> Finals/Timed Finals) when exactly one
#      row fits. Reliable when GEN7's sessions are built from per-session
#      .sch files (12-12: 310/310 prelims were P, 55/55 finals F).
#   2. Otherwise the row scheduled closest to when the race happened.
#   3. Guard: if the letter's row is more than LINK_LETTER_MAX_HOURS from the
#      race while another row is closer, time wins (a day when GEN7 sessions
#      were loaded the old way, everything marked P -- 10-25).
# Re-run for the whole meet after every schedule import/append/session
# report/heat change and every new race; imports re-number schedule rows.
# Races with no link (NULL, or a since-deleted row) fall back to event+heat.

LINK_LETTER_MAX_HOURS = 3
_ROUND_FITS = {"P": ("Prelims", "Timed Finals"), "F": ("Finals", "Timed Finals")}
_FAR = 10 ** 6


def _minutes_of_day(hhmm):
    try:
        h, m = hhmm.split(":")[:2]
        return int(h) * 60 + int(m)
    except (AttributeError, ValueError):
        return None


def _choose_schedule_row(race, rows):
    """(schedule id, reason) for one race among its same event+heat rows."""
    if len(rows) == 1:
        return rows[0]["id"], "only row"
    rt = race["cts_file_time"] or ""
    race_min = _minutes_of_day(rt[11:16]) if len(rt) >= 16 else None

    def dist(r):
        t = _minutes_of_day(r["sched_time"])
        return abs(t - race_min) if (t is not None and race_min is not None) else _FAR

    by_time = min(rows, key=lambda r: (dist(r), r["heat_order"] or 0))
    fits = [r for r in rows if r["heat_type"] in _ROUND_FITS.get((race["round"] or "").upper(), ())]
    if len(fits) == 1:
        pick = fits[0]
        if pick["id"] != by_time["id"] and LINK_LETTER_MAX_HOURS * 60 < dist(pick) < _FAR:
            return by_time["id"], (f"time -- letter {race['round']} pointed to a {pick['heat_type']} "
                                   f"row {dist(pick) // 60}h+ from the race")
        if pick["id"] == by_time["id"]:
            return pick["id"], "letter (agrees with time)"
        return pick["id"], f"letter -- time alone would pick the {by_time['heat_type']} row"
    return by_time["id"], "time"


def link_races(meet_id):
    """Link every race in the meet to one schedule row; returns how many
    links changed. Cheap enough to run after every change."""
    with get_conn() as conn:
        sched = conn.execute(
            """SELECT id, event_id, heat, heat_type, heat_order,
                      COALESCE(override_start, session_report_start, projected_start) AS sched_time
               FROM schedule WHERE meet_id=?""", (meet_id,)).fetchall()
        races = conn.execute(
            "SELECT id, event_id, heat, round, cts_file_time, schedule_id FROM race_log WHERE meet_id=?",
            (meet_id,)).fetchall()
    groups = {}
    for s in sched:
        groups.setdefault((str(s["event_id"]), str(s["heat"])), []).append(s)
    changes = []
    for r in races:
        rows = groups.get((str(r["event_id"]), str(r["heat"])))
        new_id, reason = _choose_schedule_row(r, rows) if rows else (None, "no row")
        if new_id != r["schedule_id"]:
            changes.append((new_id, r["id"]))
            if rows and len(rows) > 1:
                log.info(f"Race {r['id']} (E{r['event_id']} H{r['heat']} round {r['round'] or '-'}) "
                         f"-> schedule row {new_id} by {reason}")
    if changes:
        with get_write_conn() as conn:
            conn.executemany("UPDATE race_log SET schedule_id=? WHERE id=?", changes)
    return len(changes)


def link_active_meet():
    """link_races for the active meet, never raising: called after imports,
    heat changes and new races, where a linking hiccup must not break them."""
    try:
        active = get_active_meet()
        if active:
            link_races(active["meet_id"])
    except Exception as e:
        log.warning(f"Race linking failed: {e}")


# ===========================================================================
# MEET MANAGEMENT
# ===========================================================================

def create_meet(meet_id, meet_name, meet_date=None, location=None, set_active=True):
    try:
        with get_write_conn() as conn:
            if set_active:
                conn.execute("UPDATE meets SET active=0")
            conn.execute(
                "INSERT INTO meets (meet_id, meet_name, meet_date, location, active) VALUES (?,?,?,?,?)",
                (meet_id, meet_name, meet_date, location, 1 if set_active else 0)
            )
        log.info(f"Meet created: {meet_id} ({meet_name})")
        return True
    except sqlite3.IntegrityError:
        log.warning(f"Meet already exists: {meet_id}")
        return False


def get_active_meet():
    with get_conn() as conn:
        row = conn.execute(
            "SELECT * FROM meets WHERE active=1 ORDER BY created_at DESC LIMIT 1"
        ).fetchone()
    return dict(row) if row else None


def get_all_meets(db_path=None):
    if db_path:
        conn = sqlite3.connect(db_path, detect_types=sqlite3.PARSE_DECLTYPES)
        conn.row_factory = sqlite3.Row
        try:
            rows = conn.execute("SELECT * FROM meets ORDER BY created_at DESC").fetchall()
        finally:
            conn.close()
    else:
        with get_conn() as conn:
            rows = conn.execute("SELECT * FROM meets ORDER BY created_at DESC").fetchall()
    return [dict(r) for r in rows]


def get_snapshots():
    """Return all snapshot records from the live DB's snapshots table."""
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT id, snapshot_file, trigger, created_at FROM snapshots ORDER BY created_at DESC"
        ).fetchall()
    return [dict(r) for r in rows]


def set_active_meet(meet_id):
    with get_write_conn() as conn:
        conn.execute("UPDATE meets SET active=0")
        result = conn.execute("UPDATE meets SET active=1 WHERE meet_id=?", (meet_id,))
    return result.rowcount > 0


# ===========================================================================
# SCHEDULE
# ===========================================================================

def get_schedule(meet_id, session=None):
    query = """
        SELECT *, COALESCE(override_start, projected_start) AS effective_start
        FROM schedule WHERE meet_id=?
    """
    params = [meet_id]
    if session:
        query += " AND session=?"
        params.append(session)
    query += " ORDER BY heat_order ASC"
    with get_conn() as conn:
        rows = conn.execute(query, params).fetchall()
    return [dict(r) for r in rows]


def get_sessions(meet_id):
    """Return list of distinct session names for a meet, ordered by first appearance."""
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT session FROM schedule WHERE meet_id=? GROUP BY session ORDER BY MIN(heat_order)",
            (meet_id,)
        ).fetchall()
    return [r["session"] for r in rows]


def override_start_time(meet_id, session, event_id, heat, new_time):
    """Manually set start time for a heat. Survives re-imports."""
    with get_write_conn() as conn:
        result = conn.execute(
            "UPDATE schedule SET override_start=? WHERE meet_id=? AND session=? AND event_id=? AND heat=?",
            (new_time, meet_id, session, event_id, heat)
        )
    link_races(meet_id)
    return result.rowcount > 0


def clear_override(meet_id, session, event_id, heat):
    with get_write_conn() as conn:
        result = conn.execute(
            "UPDATE schedule SET override_start=NULL WHERE meet_id=? AND session=? AND event_id=? AND heat=?",
            (meet_id, session, event_id, heat)
        )
    link_races(meet_id)
    return result.rowcount > 0


def reorder_heats(meet_id, ordered_ids, session=None):
    """Reorder heats by providing schedule row IDs in desired order.
    If session is provided, only rows in that session are updated.
    """
    with get_write_conn() as conn:
        for new_order, row_id in enumerate(ordered_ids, start=1):
            if session:
                conn.execute(
                    "UPDATE schedule SET heat_order=? WHERE id=? AND meet_id=? AND session=?",
                    (new_order, row_id, meet_id, session)
                )
            else:
                conn.execute(
                    "UPDATE schedule SET heat_order=? WHERE id=? AND meet_id=?",
                    (new_order, row_id, meet_id)
                )
    return True


def add_manual_heat(meet_id, session, event_id, event_name, heat,
                    projected_start=None, heat_label=None, heat_type=None):
    """Manually add a heat to the schedule."""
    with get_conn() as conn:
        max_order = conn.execute(
            "SELECT MAX(heat_order) FROM schedule WHERE meet_id=? AND session=?",
            (meet_id, session)
        ).fetchone()[0] or 0

    with get_write_conn() as conn:
        conn.execute(
            """INSERT INTO schedule
               (meet_id, session, event_id, event_name, heat, heat_label,
                heat_type, projected_start, heat_order, row_source)
               VALUES (?,?,?,?,?,?,?,?,?,'manual')""",
            (meet_id, session, event_id, event_name, heat,
             heat_label, heat_type, projected_start, max_order + 1)
        )
    log.info(f"Manual heat added: meet={meet_id} event={event_id} heat={heat}")
    link_races(meet_id)
    return True


# ---------------------------------------------------------------------------
# BREAKS (display-only rows, always "after event X")
# ---------------------------------------------------------------------------

def get_breaks(meet_id, include_hidden=False):
    """Breaks for a meet. Hidden breaks are left out unless include_hidden
    (the dashboard asks for them so they can be unhidden)."""
    with get_conn() as conn:
        return [dict(r) for r in conn.execute(
            "SELECT id, session, after_event_id, minutes, label, source, COALESCE(hidden, 0) AS hidden "
            "FROM schedule_breaks WHERE meet_id=? " +
            ("" if include_hidden else "AND COALESCE(hidden, 0)=0 ") +
            "ORDER BY CAST(after_event_id AS INTEGER), id", (meet_id,)).fetchall()]


def add_break(meet_id, after_event_id, minutes, label=None, session=None, source="manual"):
    with get_write_conn() as conn:
        cur = conn.execute(
            "INSERT INTO schedule_breaks (meet_id, session, after_event_id, minutes, label, source) "
            "VALUES (?,?,?,?,?,?)",
            (meet_id, session, str(after_event_id).strip(), int(minutes), label or None, source))
    log.info(f"Break added ({source}): meet={meet_id} after event {after_event_id}, {minutes} min")
    return cur.lastrowid


def update_break(meet_id, break_id, after_event_id, minutes, label=None):
    """Edit a break. An edited Session Report break becomes manual, so a
    re-import won't overwrite the change."""
    with get_write_conn() as conn:
        n = conn.execute(
            "UPDATE schedule_breaks SET after_event_id=?, minutes=?, label=?, source='manual' "
            "WHERE meet_id=? AND id=?",
            (str(after_event_id).strip(), int(minutes), label or None, meet_id, int(break_id))).rowcount
    log.info(f"Break {break_id} edited: after event {after_event_id}, {minutes} min (rows={n})")
    return n


def set_break_hidden(meet_id, break_id, hidden):
    """Hide or unhide a break (non-destructive). A hidden Session Report break
    becomes manual, so a re-import neither brings it back nor adds a duplicate."""
    with get_write_conn() as conn:
        n = conn.execute(
            "UPDATE schedule_breaks SET hidden=?, source='manual' WHERE meet_id=? AND id=?",
            (1 if hidden else 0, meet_id, int(break_id))).rowcount
    log.info(f"Break {break_id} {'hidden' if hidden else 'unhidden'} (rows={n})")
    return n


def delete_break(meet_id, break_id):
    with get_write_conn() as conn:
        n = conn.execute("DELETE FROM schedule_breaks WHERE meet_id=? AND id=?",
                         (meet_id, int(break_id))).rowcount
    log.info(f"Break {break_id} deleted (rows={n})")
    return n


def replace_session_report_breaks(meet_id, breaks):
    """Swap in the Session Report's breaks; manual breaks are kept, and an
    event that already has a manual break doesn't get a second one.
    breaks: [{"after_event_id", "minutes", "label", "session"}]"""
    with get_write_conn() as conn:
        conn.execute("DELETE FROM schedule_breaks WHERE meet_id=? AND source='session_report'", (meet_id,))
        # A manual (or edited) break after the same event wins -- no duplicate.
        manual = {r[0] for r in conn.execute(
            "SELECT after_event_id FROM schedule_breaks WHERE meet_id=? AND source='manual'", (meet_id,))}
        breaks = [b for b in breaks if str(b["after_event_id"]) not in manual]
        for b in breaks:
            conn.execute(
                "INSERT INTO schedule_breaks (meet_id, session, after_event_id, minutes, label, source) "
                "VALUES (?,?,?,?,?,'session_report')",
                (meet_id, b.get("session"), str(b["after_event_id"]), int(b["minutes"]), b.get("label")))
    log.info(f"Session Report breaks replaced: meet={meet_id} count={len(breaks)}")
    return len(breaks)


def set_heat_hidden(meet_id, event_id, heat, hidden, session=None):
    """Hide or unhide a heat (non-destructive; the row stays in schedule).
    Returns the number of rows changed (0 = no such heat)."""
    q = "UPDATE schedule SET hidden=? WHERE meet_id=? AND event_id=? AND heat=?"
    params = [1 if hidden else 0, meet_id, str(event_id).strip(), str(heat).strip()]
    if session:
        q += " AND session=?"
        params.append(session)
    with get_write_conn() as conn:
        n = conn.execute(q, params).rowcount
    log.info(f"Heat {'hidden' if hidden else 'unhidden'}: meet={meet_id} event={event_id} heat={heat} rows={n}")
    return n


def set_heat_hidden_by_id(meet_id, schedule_id, hidden):
    """Hide/unhide one schedule row by id. Returns rows changed."""
    with get_write_conn() as conn:
        n = conn.execute("UPDATE schedule SET hidden=? WHERE meet_id=? AND id=?",
                         (1 if hidden else 0, meet_id, int(schedule_id))).rowcount
    log.info(f"Heat {'hidden' if hidden else 'unhidden'}: meet={meet_id} schedule_id={schedule_id} rows={n}")
    return n


def get_hidden_heats(meet_id):
    with get_conn() as conn:
        return [dict(r) for r in conn.execute(
            "SELECT id, session, event_id, event_name, heat FROM schedule "
            "WHERE meet_id=? AND hidden=1 ORDER BY heat_order", (meet_id,)).fetchall()]


# ===========================================================================
# RACE LOG
# ===========================================================================

# Pool split threshold — CTS race numbers below this are Pool 1, at or above are Pool 2
POOL2_THRESHOLD = 2000


# Session groups (rows sharing the leading session number, e.g. 8A and 8B run
# side by side in the two pools) are ordered by when the group starts, so an
# appended finals program whose session has no number ("Meet Program -
# Saturday Finals", CAST -> 0) sorts after the day's prelims instead of on
# top. Inside a group the order is unchanged (heat_order). Without times
# ('99:99'), or with every row on the same placeholder, this is a no-op.
_SESSION_START_SQL = """(SELECT COALESCE(MIN(COALESCE(s2.override_start, s2.session_report_start,
                                                     s2.projected_start)), '99:99')
         FROM schedule s2
         WHERE s2.meet_id = s.meet_id
           AND CAST(s2.session AS INTEGER) = CAST(s.session AS INTEGER))"""


def get_race_dashboard(meet_id, session=None, db_path=None, include_hidden=False):
    """
    - Hidden heats (schedule.hidden=1, e.g. combined into another heat) are
      dropped unless include_hidden, so current/next-heat logic, Companion and
      the announcer skip them. A hidden heat that has race data anyway stays in.

    Main dashboard query. Schedule rows joined with race_log data.

    - A 'gen' sourced race wins over any 'cts' (.oxps) race for the same event/heat,
      regardless of race number — .gen is the preferred source wherever it's present.
      Within a single source, the highest race number wins (last run wins, e.g. a
      false-start re-run). This lets .gen and .oxps run in parallel indefinitely:
      .gen covers a heat the moment it arrives, .oxps covers the gaps until then.
    - Adds pool assignment (1 or 2) based on CTS race number vs POOL2_THRESHOLD
    - Adds current_heat flag per pool (row with highest CTS num in that pool)
    - Adds cts_gap_flag and dolphin_gap_flag for sequence break detection
    """
    query = """
        SELECT
            s.id AS schedule_id,
            """ + _SESSION_START_SQL + """ AS session_start,
            s.event_id,
            s.event_name,
            s.heat,
            s.heat_label,
            COALESCE(s.hidden, 0) AS hidden,
            s.heat_type,
            s.session,
            s.heat_order,
            COALESCE(s.override_start, s.projected_start) AS effective_start,
            s.projected_start,
            s.override_start,
            s.session_report_start,
            s.import_flag,
            s.sr_round,
            s.override_start IS NOT NULL AS has_override,
            r.id AS race_log_id,
            r.source,
            r.round,
            r.cts_race_num,
            r.cts_start_time,
            r.cts_file_time,
            r.cts_source_machine,
            r.dolphin_race_num,
            r.dolphin5_race_num,
            r.dolphin_dataset,
            r.dolphin_file_time,
            r.dolphin_source_machine,
            r.match_delta_sec,
            r.matched,
            r.manually_edited,
            r.active_lanes,
            r.missing_lanes,
            r.ingested_at,
            CASE
                WHEN r.cts_start_time IS NOT NULL
                 AND COALESCE(s.override_start, s.projected_start) IS NOT NULL
                THEN ROUND(
                    (strftime('%s','1970-01-01 '||r.cts_start_time) -
                     strftime('%s','1970-01-01 '||COALESCE(s.override_start,s.projected_start))
                    ) / 60.0, 2)
                ELSE NULL
            END AS delta_minutes,
            (
                SELECT GROUP_CONCAT(cts_race_num, char(10)) FROM (
                    SELECT cts_race_num FROM race_log rh
                    WHERE rh.meet_id = s.meet_id
                    AND rh.event_id = s.event_id
                    AND rh.heat = s.heat
                    AND (rh.schedule_id = s.id OR rh.schedule_id IS NULL OR NOT EXISTS (SELECT 1 FROM schedule sx WHERE sx.id = rh.schedule_id))
                    AND rh.cts_race_num IS NOT NULL
                    ORDER BY rh.cts_file_time ASC
                )
            ) AS race_num_history,
            (
                SELECT GROUP_CONCAT(cts_race_num || ' → ' || dolphin_race_num, char(10)) FROM (
                    SELECT cts_race_num, dolphin_race_num FROM race_log rh
                    WHERE rh.meet_id = s.meet_id
                    AND rh.event_id = s.event_id
                    AND rh.heat = s.heat
                    AND (rh.schedule_id = s.id OR rh.schedule_id IS NULL OR NOT EXISTS (SELECT 1 FROM schedule sx WHERE sx.id = rh.schedule_id))
                    AND rh.dolphin_race_num IS NOT NULL
                    ORDER BY rh.cts_file_time ASC
                )
            ) AS dolphin_num_history
        FROM schedule s
        LEFT JOIN race_log r
            ON r.meet_id = s.meet_id
            AND r.event_id = s.event_id
            AND r.heat = s.heat
            AND r.id = (
                SELECT id FROM race_log rl
                WHERE rl.meet_id = s.meet_id
                AND rl.event_id = s.event_id
                AND rl.heat = s.heat
                AND (rl.schedule_id = s.id OR rl.schedule_id IS NULL OR NOT EXISTS (SELECT 1 FROM schedule sx WHERE sx.id = rl.schedule_id))
                ORDER BY
                    CASE WHEN rl.source = 'gen' THEN 0 ELSE 1 END,
                    rl.cts_race_num DESC
                LIMIT 1
            )
        WHERE s.meet_id=?
    """
    params = [meet_id]
    if session:
        query += " AND s.session=?"
        params.append(session)
    # Group by session first (extracted from the leading number in the session
    # label, e.g. "1   Girls Individual Medley" -> 1), wall time within a session
    # as the tiebreaker. Falls back to pure wall-time automatically when no real
    # session data has been backfilled yet — every row still carries the constant
    # "Meet Program" placeholder, which CAST(...AS INTEGER) reduces to 0 for all
    # rows alike, collapsing this back to a plain heat_order sort.
    query += " ORDER BY " + _SESSION_START_SQL + " ASC, CAST(s.session AS INTEGER) ASC, s.heat_order ASC"

    if db_path:
        conn = sqlite3.connect(db_path, detect_types=sqlite3.PARSE_DECLTYPES)
        conn.row_factory = sqlite3.Row
        try:
            # Migrate older snapshot files that predate new columns
            for sql in [
                "ALTER TABLE race_log ADD COLUMN dolphin_dataset INTEGER",
                "ALTER TABLE pending_dolphin ADD COLUMN dolphin_dataset INTEGER",
                "ALTER TABLE race_log ADD COLUMN button_a_times TEXT",
                "ALTER TABLE race_log ADD COLUMN button_b_times TEXT",
                "ALTER TABLE race_log ADD COLUMN dolphin_watch_a TEXT",
                "ALTER TABLE race_log ADD COLUMN dolphin_watch_b TEXT",
                "ALTER TABLE race_log ADD COLUMN dolphin_watch_c TEXT",
                "ALTER TABLE race_log ADD COLUMN source TEXT NOT NULL DEFAULT 'cts'",
                "ALTER TABLE race_log ADD COLUMN round TEXT",
                "ALTER TABLE schedule ADD COLUMN session_report_start TEXT",
                "ALTER TABLE race_log ADD COLUMN dolphin_source_format TEXT NOT NULL DEFAULT 'do3'",
                "ALTER TABLE pending_dolphin ADD COLUMN dolphin_source_format TEXT NOT NULL DEFAULT 'do3'",
                "ALTER TABLE schedule ADD COLUMN session_report_imported_at TEXT",
                "ALTER TABLE schedule ADD COLUMN hidden INTEGER NOT NULL DEFAULT 0",
            *SCHEDULE_SR_FIRST_MIGRATIONS,
                "ALTER TABLE race_log ADD COLUMN schedule_id INTEGER",
                *DOLPHIN5_COLUMN_MIGRATIONS,
            ]:
                try:
                    conn.execute(sql)
                except Exception:
                    pass
            rows =[dict(r) for r in conn.execute(query, params).fetchall()]
        finally:
            conn.close()
    else:
        with get_conn() as conn:
            rows = [dict(r) for r in conn.execute(query, params).fetchall()]

    sr_ordered = _has_session_report_entries(meet_id, db_path)
    if sr_ordered:
        # Session-Report-first meet: heat_order already holds the printed
        # order across every day. session_start (used by the dashboard to
        # order session groups) becomes each session's first position, so a
        # multi-day report isn't grouped by time of day.
        first = {}
        for r in rows:
            o = r.get("heat_order") or 0
            first[r.get("session")] = min(first.get(r.get("session"), o), o)
        for r in rows:
            r["session_start"] = "%06d" % first[r.get("session")]
        rows.sort(key=lambda r: (r["session_start"], r.get("heat_order") or 0))

    if get_time_source() == "sessionreport":
        _apply_session_report_cascade(rows)
        # Meets imported Session-Report-first already store the Session
        # Report's order (2026-12-19); only older meets get the time re-sort.
        if not sr_ordered:
            _resort_by_effective_start(rows)

    if not include_hidden:
        rows = [r for r in rows if not r.get("hidden") or r.get("race_log_id") is not None]

    if not rows:
        return rows

    # Pool assignment
    for row in rows:
        n = row.get("cts_race_num")
        if n is None:
            row["pool"] = None
        elif n < POOL2_THRESHOLD:
            row["pool"] = 1
        else:
            row["pool"] = 2

    _attach_lane_posts(rows, meet_id, db_path)

    # Last ingested heat per pool (row with highest CTS race number in each pool)
    p1_max = max((r["cts_race_num"] for r in rows if r["pool"] == 1), default=None)
    p2_max = max((r["cts_race_num"] for r in rows if r["pool"] == 2), default=None)
    for row in rows:
        n = row.get("cts_race_num")
        row["is_last_p1"] = (n is not None and row["pool"] == 1 and n == p1_max)
        row["is_last_p2"] = (n is not None and row["pool"] == 2 and n == p2_max)

    # Current heat = row immediately after the last run heat in schedule order (auto-detection).
    # Companion overrides this in routes.py. Falls back to first heat if nothing has run.
    run = [r for r in rows if r.get("cts_race_num") is not None]
    if run:
        last_run_order = max(r["heat_order"] for r in run)
        ordered = sorted(rows, key=lambda r: r["heat_order"])
        current_row = next((r for r in ordered if r["heat_order"] > last_run_order), None)
        current_id = current_row["schedule_id"] if current_row else None
    else:
        ordered = sorted(rows, key=lambda r: r["heat_order"])
        current_id = ordered[0]["schedule_id"] if ordered else None
    for row in rows:
        row["is_current_p1"]  = (row["schedule_id"] == current_id)
        row["is_current_p2"]  = False  # Only set by Companion in routes.py
        row["is_next_p1"]     = False
        row["is_next_p2"]     = False

    # Sequence gap flagging per pool. Sorted by actual ingestion time, not
    # heat_order — heat_order is schedule *print* position (assigned by import
    # order, e.g. per-session files appended over the course of a meet), not
    # the order races actually happened in, and only real race order can tell
    # us whether a number was actually skipped.
    for pool_num, threshold_check in [(1, lambda n: n < POOL2_THRESHOLD),
                                       (2, lambda n: n >= POOL2_THRESHOLD)]:
        pool_rows = [r for r in rows if r.get("cts_race_num") is not None
                     and threshold_check(r["cts_race_num"])]
        pool_rows_sorted = sorted(pool_rows, key=lambda r: (r.get("cts_file_time") or "", r["heat_order"]))

        flagged_ids = set()
        for i in range(1, len(pool_rows_sorted)):
            prev = pool_rows_sorted[i-1]["cts_race_num"]
            curr = pool_rows_sorted[i]["cts_race_num"]
            if curr != prev + 1:
                flagged_ids.add(pool_rows_sorted[i-1]["schedule_id"])
                flagged_ids.add(pool_rows_sorted[i]["schedule_id"])

        for row in rows:
            if "cts_gap_flag" not in row:
                row["cts_gap_flag"] = row["schedule_id"] in flagged_ids
            else:
                row["cts_gap_flag"] = row["cts_gap_flag"] or (row["schedule_id"] in flagged_ids)

    # Dolphin gap flagging (single sequence, no pool split) — same actual-time
    # sort as the CTS gap check above, for the same reason.
    dolphin_rows = [r for r in rows if r.get("dolphin_race_num") is not None]
    dolphin_sorted = sorted(dolphin_rows, key=lambda r: (r.get("dolphin_file_time") or "", r["heat_order"]))
    dolphin_flagged = set()
    for i in range(1, len(dolphin_sorted)):
        prev = dolphin_sorted[i-1]["dolphin_race_num"]
        curr = dolphin_sorted[i]["dolphin_race_num"]
        if curr != prev + 1:
            dolphin_flagged.add(dolphin_sorted[i-1]["schedule_id"])
            dolphin_flagged.add(dolphin_sorted[i]["schedule_id"])
    for row in rows:
        row["dolphin_gap_flag"] = row["schedule_id"] in dolphin_flagged
        if "cts_gap_flag" not in row:
            row["cts_gap_flag"] = False

    return rows


# Per-lane raw time sources harvested for the timing-reliability view --
# label shown to the recorder, and the race_log column it comes from.
# GEN7's own .gen file carries the touchpad plus its two backup buttons;
# Dolphin's .xml/.do3 carries up to three separate backup watches. See
# [[ctstracking-timing-reliability-analysis]] for the full design context.
_HARVEST_SOURCE_FIELDS = [
    ("touchpad",   "off_times"),
    ("button_a",   "button_a_times"),
    ("button_b",   "button_b_times"),
    ("dolphin_a",  "dolphin_watch_a"),
    ("dolphin_b",  "dolphin_watch_b"),
    ("dolphin_c",  "dolphin_watch_c"),
]

# USA Swimming Rule 102.23.4.C(1): a ~0.30s-or-greater gap between the
# primary system and a backup system is itself one of the listed indicators
# a malfunction may have occurred. Reused here as the cross-tier divergence
# threshold for flagging a lane, not just for the primary/pad case the rule
# describes it for.
MALFUNCTION_THRESHOLD_SECONDS = 0.30


def _resolve_backup_tier(values):
    """
    Apply USA Swimming Rule 102.23.4.B's counting logic to however many
    valid readings exist within one backup tier (GEN7's buttons, or
    Dolphin's watches -- resolved independently of each other, never mixed
    into one pool):
      0 readings -> None (tier has nothing to offer)
      1 reading  -> that reading (B(4))
      2 readings -> their average, truncated -- not rounded -- to
                    hundredths (B(3))
      3 readings -> if two agree (compared to hundredths precision), that
                    shared value; otherwise the middle/median value (B(1)/B(2))
    Not officially defined for more than 3; falls back to the median in
    that case, which shouldn't occur with today's hardware (max 2 buttons,
    max 3 Dolphin watches).
    """
    n = len(values)
    if n == 0:
        return None
    if n == 1:
        return values[0]
    if n == 2:
        avg = sum(values) / 2
        return math.floor(avg * 100) / 100
    rounded = [round(v, 2) for v in values]
    for v in rounded:
        if rounded.count(v) >= 2:
            return v
    return sorted(values)[len(values) // 2]


def _adjudicate_lane(sources):
    """
    Rule-based official time for one lane, per USA Swimming Rule 102.23.4 and
    the automatic > semi-automatic > manual preference order: touchpad wins
    outright whenever present (102.23.4.A); otherwise the button tier
    (semi-automatic) is resolved via _resolve_backup_tier and used; otherwise
    the Dolphin tier (manual) is resolved the same way and used. Whichever
    tier(s) rank below the one actually used are still resolved and compared
    against it as a confidence cross-check -- flagged if they diverge by at
    least MALFUNCTION_THRESHOLD_SECONDS, mirroring 102.23.4.C(1)'s own
    malfunction indicator, not just applying it to the touchpad-vs-backup
    case the rule literally describes.

    This is an interim, unofficial interpretation -- not validated against
    real Meet Manager adjudications yet. See
    [[ctstracking-timing-reliability-analysis]] for the design history and
    the explicit plan to revisit if it disagrees with Meet Manager in
    practice.
    """
    touchpad = sources.get("touchpad")
    button_tier = _resolve_backup_tier([sources[k] for k in ("button_a", "button_b") if k in sources])
    dolphin_tier = _resolve_backup_tier(
        [sources[k] for k in ("dolphin_a", "dolphin_b", "dolphin_c") if k in sources]
    )

    if touchpad is not None:
        official_time, official_source = touchpad, "touchpad"
    elif button_tier is not None:
        official_time, official_source = button_tier, "buttons"
    elif dolphin_tier is not None:
        official_time, official_source = dolphin_tier, "dolphin"
    else:
        official_time, official_source = None, None

    flags = []
    if official_source == "touchpad":
        if button_tier is not None and abs(official_time - button_tier) >= MALFUNCTION_THRESHOLD_SECONDS:
            flags.append(f"touchpad vs buttons differ by {abs(official_time - button_tier):.2f}s")
        if dolphin_tier is not None and abs(official_time - dolphin_tier) >= MALFUNCTION_THRESHOLD_SECONDS:
            flags.append(f"touchpad vs Dolphin differ by {abs(official_time - dolphin_tier):.2f}s")
    elif official_source == "buttons":
        if dolphin_tier is not None and abs(official_time - dolphin_tier) >= MALFUNCTION_THRESHOLD_SECONDS:
            flags.append(f"buttons vs Dolphin differ by {abs(official_time - dolphin_tier):.2f}s")

    return {
        "official_time":   official_time,
        "official_source": official_source,
        "button_tier_time":  button_tier,
        "dolphin_tier_time": dolphin_tier,
        "flagged": bool(flags),
        "flags":   flags,
    }


def get_harvested_times(meet_id, session=None):
    """
    Per-lane raw times from every ingested source, for the timing-reliability
    view -- an interim confidence indicator (average of whatever's available
    per lane, plus each source's deviation from that average) standing in
    for real adjudication rules, which haven't been defined yet. Not a
    pass/fail: no tolerance/threshold is applied here, that's exactly the
    part still pending a rulebook check.

    Reuses get_race_dashboard's schedule-to-race_log join (prefer 'gen'
    source, then highest cts_race_num, per schedule row) so this reports
    on the same "official" race per heat the main dashboard shows.
    """
    query = """
        SELECT
            s.event_id, s.event_name, s.heat, s.heat_label, s.heat_order, s.session,
            r.id AS race_log_id, r.round, r.cts_race_num,
            r.off_times, r.button_a_times, r.button_b_times,
            r.dolphin_watch_a, r.dolphin_watch_b, r.dolphin_watch_c
        FROM schedule s
        LEFT JOIN race_log r
            ON r.meet_id = s.meet_id
            AND r.event_id = s.event_id
            AND r.heat = s.heat
            AND r.id = (
                SELECT id FROM race_log rl
                WHERE rl.meet_id = s.meet_id
                AND rl.event_id = s.event_id
                AND rl.heat = s.heat
                AND (rl.schedule_id = s.id OR rl.schedule_id IS NULL OR NOT EXISTS (SELECT 1 FROM schedule sx WHERE sx.id = rl.schedule_id))
                ORDER BY
                    CASE WHEN rl.source = 'gen' THEN 0 ELSE 1 END,
                    rl.cts_race_num DESC
                LIMIT 1
            )
        WHERE s.meet_id=?
    """
    params = [meet_id]
    if session:
        query += " AND s.session=?"
        params.append(session)
    query += " ORDER BY " + _SESSION_START_SQL + " ASC, CAST(s.session AS INTEGER) ASC, s.heat_order ASC"

    with get_conn() as conn:
        sched_rows = [dict(r) for r in conn.execute(query, params).fetchall()]

    result = []
    for row in sched_rows:
        if row["race_log_id"] is None:
            continue  # nothing ingested for this heat yet

        decoded = {}
        for label, col in _HARVEST_SOURCE_FIELDS:
            raw = row.get(col)
            try:
                decoded[label] = json.loads(raw) if raw else [None] * 8
            except (TypeError, ValueError):
                decoded[label] = [None] * 8

        for lane_idx in range(8):
            sources = {}
            for label, _col in _HARVEST_SOURCE_FIELDS:
                vals = decoded[label]
                val = vals[lane_idx] if lane_idx < len(vals) else None
                if val is None:
                    continue
                # Every parser (.gen, .do3, .xml) stores these as raw stripped
                # strings, never cast to float -- sum()'s int(0) accumulator
                # blows up on the first one otherwise.
                try:
                    sources[label] = float(val)
                except (TypeError, ValueError):
                    log.warning(f"Harvested times: non-numeric {label}={val!r}, skipping")
            if not sources:
                continue

            average = sum(sources.values()) / len(sources)
            deviations = {label: round(v - average, 3) for label, v in sources.items()}
            max_deviation = max(abs(d) for d in deviations.values())
            adjudication = _adjudicate_lane(sources)

            result.append({
                "race_log_id":   row["race_log_id"],
                "event_id":      row["event_id"],
                "event_name":    row["event_name"],
                "heat":          row["heat"],
                "heat_label":    row["heat_label"],
                "heat_order":    row["heat_order"],
                "round":         row["round"],
                "session":       row["session"],
                "lane":          lane_idx + 1,
                "sources":       sources,
                "source_count":  len(sources),
                "average":       round(average, 3),
                "deviations":    deviations,
                "max_deviation": round(max_deviation, 3),
                **adjudication,
            })

    return result


def get_full_log(meet_id, db_path=None):
    """
    Return every ingested file in chronological order.
    Joins ingestion_log with race_log for event/heat/race# context where available.
    One row per file regardless of match status.
    """
    sql = """SELECT
                   i.ingested_at,
                   i.file_type,
                   i.filename,
                   i.source_machine,
                   i.file_time,
                   i.status,
                   i.error_message,
                   r.event_id,
                   r.heat,
                   r.cts_race_num,
                   r.cts_start_time,
                   CASE WHEN i.file_type = 'dolphin5' THEN r.dolphin5_race_num
                        ELSE r.dolphin_race_num END AS dolphin_race_num,
                   r.matched
               FROM ingestion_log i
               LEFT JOIN race_log r
                   ON (
                       (i.file_type = 'cts'      AND r.cts_filename      = i.filename AND r.meet_id = ?)
                    OR (i.file_type = 'gen'      AND r.cts_filename      = i.filename AND r.meet_id = ?)
                    OR (i.file_type = 'dolphin'  AND r.dolphin_filename  = i.filename AND r.meet_id = ?)
                    OR (i.file_type = 'dolphin5' AND r.dolphin5_filename = i.filename AND r.meet_id = ?)
                   )
               ORDER BY i.ingested_at ASC"""
    if db_path:
        conn = sqlite3.connect(db_path, detect_types=sqlite3.PARSE_DECLTYPES)
        conn.row_factory = sqlite3.Row
        try:
            for migration in DOLPHIN5_COLUMN_MIGRATIONS:
                try:
                    conn.execute(migration)
                except Exception:
                    pass
            rows = conn.execute(sql, (meet_id, meet_id, meet_id, meet_id)).fetchall()
        finally:
            conn.close()
    else:
        with get_conn() as conn:
            rows = conn.execute(sql, (meet_id, meet_id, meet_id, meet_id)).fetchall()
    return [dict(r) for r in rows]


def resolve_heat_row(event_id, heat, rows):
    """
    Match a posted (event_id, heat) -- as reported by Companion/Streamline --
    to the single best schedule row for that event.

    heat is usually numeric and matches schedule.heat directly, but during
    Finals sessions Streamline reports timed-final sections as a single
    letter instead (A/B/C, ...) -- schedule.heat and Dolphin5's own
    setEventAndHeat command have no concept of a letter heat, only Meet
    Manager's heat_label does. Confirmed live 2026-08-02 (event 107: heat 1
    = label C, heat 2 = label B, heat 3 = label A) that the letter is
    ordinal from the *end* of the event's heat sequence -- A is always the
    last heat run, B second-to-last, C third-to-last -- rather than a
    literal heat_label lookup, so it resolves even for events whose
    heat_label wasn't parsed/populated.

    Returns the matched row, or None if the event has no schedule rows at
    all, or a letter heat falls outside the event's actual heat count.
    """
    ev = str(event_id)
    ch = str(heat)
    event_rows = sorted(
        [r for r in rows if str(r.get("event_id")) == ev],
        key=lambda r: r.get("heat_order") or 0
    )
    if not event_rows:
        return None
    same = [r for r in event_rows if str(r.get("heat")) == ch]
    if len(same) == 1:
        return same[0]
    if same:
        # The same heat number in two sessions (prelims + finals, or a timed
        # final split across sessions): take the one scheduled closest to now.
        # Rows with no time ("Swimming with Finals" placeholders) come last.
        now = datetime.now()
        now_min = now.hour * 60 + now.minute

        def distance(r):
            t = r.get("effective_start") or r.get("override_start") or \
                r.get("session_report_start") or r.get("projected_start")
            try:
                h, m = str(t).split(":")[:2]
                return abs(int(h) * 60 + int(m) - now_min)
            except (ValueError, AttributeError):
                return 10 ** 6
        return min(same, key=distance)   # min keeps the first on a tie
    if re.match(r'^[A-Za-z]$', ch):
        pos = ord(ch.upper()) - ord('A')   # A->0, B->1, C->2
        idx = len(event_rows) - 1 - pos
        if 0 <= idx < len(event_rows):
            return event_rows[idx]
    return None


def _next_row(current_row, rows):
    """The schedule line after current_row. Prefers a later heat of the same
    event: with two pools the schedule is one list sorted by start time, so
    the very next line is often a heat of another event running in the other
    pool at the same time. Only when the event has no heats left does it fall
    back to the next line overall."""
    later = sorted((r for r in rows if r["heat_order"] > current_row["heat_order"]),
                   key=lambda x: x["heat_order"])
    same_event = next((r for r in later
                       if str(r["event_id"]) == str(current_row["event_id"])), None)
    return same_event or (later[0] if later else None)


def _next_action(current_row, next_row):
    """What the pool's finish-race button should do, for Companion:
    "NEXT HEAT" when the next schedule line is the same event, otherwise
    "NEXT EVENT". An off-schedule current race (e.g. 999 Streamline) counts
    as NEXT EVENT; so does the end of the session (no next row), since the
    next race is the 999 Streamline or the next session's first event."""
    if current_row is None or next_row is None:
        return "NEXT EVENT"
    if str(next_row["event_id"]) == str(current_row["event_id"]):
        return "NEXT HEAT"
    return "NEXT EVENT"


def get_current_heat_state(meet_id):
    """
    Return current heat and next-heat state for each pool. Used by
    Bitfocus Companion endpoints and dolphin5_control's chase-GEN7 loop.

    Per pool: prefer Companion's own posted event/heat
    (companion_state.get_fresh) if it's been posted recently enough to
    trust. Resolved against the schedule via resolve_heat_row() -- not a
    pure raw pass-through -- specifically so a Finals letter heat (A/B/C)
    gets translated to the real numeric heat before it ever reaches
    Dolphin5's setEventAndHeat (which only understands numeric heats) or
    the Companion GET endpoints. Falls back to Companion's own raw value
    only if the event isn't found in the schedule at all (e.g. an
    off-schedule/unimported event), so chase still follows GEN7 rather
    than stalling.
    Falls back to the next scheduled heat after the last one GEN7 has
    actually finished and filed (is_current_p1/p2, schedule-order-based)
    when Companion hasn't posted anything fresh -- NOT the last-finished
    heat itself (is_last_p1/p2), which lags whatever's actually happening
    right now by one race.
    """
    rows = get_race_dashboard(meet_id)
    result = {}

    for pool_num in (1, 2):
        fresh = companion_state.get_fresh(pool_num)
        if fresh:
            event_id = fresh["event_id"]
            match = resolve_heat_row(event_id, fresh["heat"], rows)
            resolved_heat = match["heat"] if match else fresh["heat"]
            event_name = match["event_name"] if match else next(
                (r["event_name"] for r in rows if str(r.get("event_id")) == str(event_id)),
                None
            )
            next_row = None
            if match:
                next_row = _next_row(match, rows)
            result[f"pool{pool_num}"] = {
                "active": True,
                "current_event": event_id,
                "current_heat": resolved_heat,
                "current_event_name": event_name,
                "cts_race_num": None,
                "next_event": next_row["event_id"] if next_row else None,
                "next_heat": next_row["heat"] if next_row else None,
                "next_is_new_event": (
                    str(next_row["event_id"]) != str(event_id) if next_row else None
                ),
                "next_action": _next_action(match, next_row),
                "source": "companion",
            }
            continue

        is_current_key = "is_current_p1" if pool_num == 1 else "is_current_p2"
        current_row = next((r for r in rows if r.get(is_current_key)), None)
        if not current_row:
            result[f"pool{pool_num}"] = {
                "active": False,
                "current_event": None,
                "current_heat": None,
                "next_event": None,
                "next_heat": None,
                "next_is_new_event": None,
                "source": "none",
            }
            continue

        next_row = _next_row(current_row, rows)

        result[f"pool{pool_num}"] = {
            "active": True,
            "current_event": current_row["event_id"],
            "current_heat": current_row["heat"],
            "current_event_name": current_row["event_name"],
            "cts_race_num": current_row["cts_race_num"],
            "next_event": next_row["event_id"] if next_row else None,
            "next_heat": next_row["heat"] if next_row else None,
            "next_is_new_event": (
                next_row["event_id"] != current_row["event_id"]
                if next_row else None
            ),
            "next_action": _next_action(current_row, next_row),
            "source": "schedule",
        }

    return result


def add_manual_race_entry(meet_id, event_id, heat, cts_race_num=None,
                           cts_start_time=None, dolphin_race_num=None):
    with get_write_conn() as conn:
        cursor = conn.execute(
            """INSERT INTO race_log
               (meet_id, event_id, heat, cts_race_num, cts_start_time,
                dolphin_race_num, manually_edited)
               VALUES (?,?,?,?,?,?,1)""",
            (meet_id, event_id, heat, cts_race_num, cts_start_time, dolphin_race_num)
        )
    log.info(f"Manual race entry: meet={meet_id} event={event_id} heat={heat}")
    return cursor.lastrowid


def update_race_entry(race_log_id, **fields):
    allowed = {"cts_race_num", "cts_start_time", "dolphin_race_num", "matched"}
    updates = {k: v for k, v in fields.items() if k in allowed}
    if not updates:
        return False
    updates["manually_edited"] = 1
    set_clause = ", ".join(f"{k}=?" for k in updates)
    values = list(updates.values()) + [race_log_id]
    with get_write_conn() as conn:
        result = conn.execute(f"UPDATE race_log SET {set_clause} WHERE id=?", values)
    return result.rowcount > 0


def get_pending_summary():
    with get_conn() as conn:
        pd = conn.execute("SELECT COUNT(*) FROM pending_dolphin").fetchone()[0]
        pc = conn.execute("SELECT COUNT(*) FROM pending_cts").fetchone()[0]
        um = conn.execute("SELECT COUNT(*) FROM race_log WHERE matched=0").fetchone()[0]
    return {"pending_dolphin": pd, "pending_cts": pc, "unmatched_log": um}


def get_ingestion_log(limit=100):
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM ingestion_log ORDER BY ingested_at DESC LIMIT ?", (limit,)
        ).fetchall()
    return [dict(r) for r in rows]


def _log_ingestion(filename, file_type, machine_id, file_time, status, error_message=None):
    ft = file_time.isoformat() if isinstance(file_time, datetime) else file_time
    with get_write_conn() as conn:
        conn.execute(
            "INSERT INTO ingestion_log (filename,file_type,source_machine,file_time,status,error_message) VALUES (?,?,?,?,?,?)",
            (filename, file_type, machine_id, ft, status, error_message)
        )


def export_race_log_csv(meet_id):
    """Export current race_log to a timestamped CSV in BACKUP_DIR. Returns path."""
    timestamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    export_path = os.path.join(config.BACKUP_DIR, f"{timestamp}_race_log_export_{meet_id}.csv")
    rows = get_full_log(meet_id) if meet_id else []
    if rows:
        with open(export_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=rows[0].keys())
            writer.writeheader()
            writer.writerows(rows)
        log.info(f"Race log exported: {export_path}")
    return export_path


def wipe_database():
    """
    Wipe all operational data and re-initialize schema.
    Leaves the DB file intact but removes all meets, schedule, race data, and pending entries.
    Backup files on disk are never touched.
    """
    with get_write_conn() as conn:
        conn.execute("DELETE FROM race_log")
        conn.execute("DELETE FROM schedule")
        conn.execute("DELETE FROM session_report_entries")
        conn.execute("DELETE FROM meets")
        conn.execute("DELETE FROM pending_dolphin")
        conn.execute("DELETE FROM pending_cts")
        conn.execute("DELETE FROM ingestion_log")
    log.info("Database wiped — ready for new meet")


# ===========================================================================
# PRE-SESSION CHECKLIST
# ===========================================================================
# Config-driven by design: which items exist, their order, and whether they're
# manual or auto-checked all live as data in checklist_items, not code, so new
# items are a row insert rather than a deploy. Only a genuinely new *kind* of
# check (a new checker_type, see checklist.py) needs an actual code change.

CHECKLIST_IMPORT_LOCATION_NOTE = (
    "Looks for Meet Manager CSVs in:\n"
    "- Documents\\ (on whichever machine runs the server) or,\n"
    "- anywhere under \\\\CSAC-001\\swmeets8\\racenumbers"
)


_TIMING_CLIENTS_NOTE_REST = (
    "Dolphin5_OnePool.ahk -- Dolphin5 machine (one per pool):\n"
    "- Run from G:\\Shared drives\\#Meet Management\\Timing Maintenance\\Autohotkeys\\"
    "Dolphin (and maybe some Meet Manager)\\\n"
    "- CTS_TRACKER_URL at the top must point at this server (http://<server-ip>:5000/api/heartbeat)\n"
    "- Shows up here as <COMPUTERNAME>_DOLPHIN5_AHK; fails this item if offline or Dolphin5 is closed\n"
    "- Closes Dolphin5's reset dialog; F14/F15 (pressed by Companion after its TCP reset) run the Meet Manager steps"
)

# Earlier wording, replaced automatically on startup if still unedited.
_OLD_TIMING_CLIENTS_NOTE = (
    "client.py -- Dolphin4 and GEN7 machines:\n"
    "- Copy client.py from the CTSTracking repo to the machine and run it (needs Python + psutil)\n"
    "- Relays .do3 from C:\\CTSDolphin to \\\\CSAC-001\\swmeets8\\racenumbers, heartbeat every 30s\n"
    "- Shows up here under the machine's computer name\n"
    + _TIMING_CLIENTS_NOTE_REST
)

_OLD_TIMING_CLIENTS_NOTE_V2 = (
    "client.py -- required on the Dolphin4 machine (only when Dolphin4 is in use):\n"
    "- Copy client.py from the CTSTracking repo to the machine and run it (needs Python + psutil)\n"
    "- Only path for Dolphin4 .do3 to reach CTSTracking (relays C:\\CTSDolphin to \\\\CSAC-001\\swmeets8\\racenumbers)\n"
    "- Optional on the GEN7 machine: heartbeat/status only (Vicreo, AHK scripts, share access)\n"
    "- Not needed for Dolphin5; shows up here under the machine's computer name\n"
    + _TIMING_CLIENTS_NOTE_REST
)

_CLIENT_EXE_NOTE = (
    "CTS_Client.exe -- every timing PC (Dolphin5 and GEN7), installed in C:\\CTSClient:\n"
    "- Reports here under the computer name every 30s: running AHK scripts, Vicreo, share access, Dolphin5 open\n"
    "- Dolphin PCs: copies .xml from C:\\CTSDolphin to its share subfolder (.do3 as backup)\n"
    "- GEN7 PCs: report only -- GEN7 writes .gen to the share itself\n"
    "- Writes C:\\CTSClient\\server.txt so the Dolphin5 AHK can find this server\n"
    "\n"
)

_AHK_RUN_FROM_NOTE = (
    "- Run from G:\\Shared drives\\#Meet Management\\Timing Maintenance\\Autohotkeys\\"
    "Dolphin (and maybe some Meet Manager)\\\n"
)

_OLD_TIMING_CLIENTS_NOTE_V3 = (
    _CLIENT_EXE_NOTE +
    "Dolphin5_KeysOnly.ahk -- Dolphin5 PC (one per pool), key presses only:\n"
    + _AHK_RUN_FROM_NOTE +
    "- Closes Dolphin5's reset dialog; F14/F15 (pressed by Companion after its TCP reset) run the Meet Manager steps\n"
    "- Presses F3 (CTS times) first when \"AHK pulls CTS\" is ON in Peripherals\n"
    "- Fails this item if Dolphin5 is open but no Dolphin5*.ahk is running\n"
    "- Older Dolphin5_OnePool*.ahk still send their own heartbeat (<COMPUTERNAME>_DOLPHIN5_AHK)"
)

_OLD_TIMING_CLIENTS_NOTE_V4 = (
    _CLIENT_EXE_NOTE +
    "Dolphin5_ThreeMode.ahk (or Dolphin5_KeysOnly.ahk) -- Dolphin5 PC (one per pool), key presses only:\n"
    + _AHK_RUN_FROM_NOTE +
    "- Closes Dolphin5's reset dialog; F14/F15 (pressed by Companion after its TCP reset) run the Meet Manager steps\n"
    "- Each heat follows \"AHK MM import\" in Peripherals: Dolphin only, + CTS (F3), or + CTS + adjudicate (F3, Ctrl+K)\n"
    "- Fails this item if Dolphin5 is open but no Dolphin5*.ahk is running\n"
    "- Older Dolphin5_OnePool*.ahk still send their own heartbeat (<COMPUTERNAME>_DOLPHIN5_AHK)"
)

CHECKLIST_TIMING_CLIENTS_NOTE = (
    _CLIENT_EXE_NOTE +
    "Dolphin5_v<version>.ahk -- both Dolphin5 PCs (same script on each pool), key presses only:\n"
    + _AHK_RUN_FROM_NOTE +
    "- Closes Dolphin5's reset dialog in every mode; F14/F15 (pressed by Companion after its TCP reset) run the Meet Manager steps\n"
    "- Each heat follows its pool's \"AHK MM import\" in Peripherals: No MM, Dolphin only, + CTS (F3), or + CTS + adjudicate (F3, Ctrl+K)\n"
    "- Server trouble, or a PC matching neither pool's Dolphin5 host, means No MM\n"
    "- Fails this item if Dolphin5 is open but no Dolphin5*.ahk is running\n"
    "- Older scripts are retired to the \"old scripts\" folder on the shared drive"
)

# 2026-12-12: "Timing machine clients" split into one row per PC type. Each
# client 2.3.1+ reports its type; older clients show grey in both rows.
CHECKLIST_GEN7_CLIENTS_NOTE = (
    "CTS_Client.exe -- every GEN7 PC, installed in C:\\CTSClient:\n"
    "- Reports here under the computer name every 30s: type, AHK scripts, Vicreo, programs, share access\n"
    "- Report only -- GEN7 writes .gen to the share itself\n"
    "- Starts GEN7 and the GEN7 AHK (newest from \\\\CSAC-001\\swmeets8\\racenumbers\\ahk\\GEN7)\n"
    "- Fails if no GEN7 PC is online, or GEN7 is open but no GEN7*.ahk is running\n"
    "- Grey \"type unknown\" PCs: client older than 2.3.1, or its type prompt was closed"
)

CHECKLIST_DOLPHIN_CLIENTS_NOTE = (
    "CTS_Client.exe -- every Dolphin5 PC (one per pool), installed in C:\\CTSClient:\n"
    "- Reports here under the computer name every 30s: type, AHK scripts, Vicreo, programs, share access\n"
    "- Copies each race's files from C:\\CTSDolphin to its share folder: .xml to \\xml (CTSTracking reads these),\n"
    "  .do3 to \\do3 (for the recorder to re-import into Meet Manager; CTSTracking ignores them)\n"
    "- Writes C:\\CTSClient\\server.txt so the Dolphin5 AHK can find this server\n"
    "\n"
    "Dolphin5_v<version>.ahk -- same script on both pools, key presses only:\n"
    "- Started by the client (newest from \\\\CSAC-001\\swmeets8\\racenumbers\\ahk\\Dolphin5)\n"
    "- Closes Dolphin5's reset dialog; F14/F15 (pressed by Companion after its TCP reset) run the Meet Manager steps\n"
    "- Each heat follows its pool's \"AHK MM import\" in Peripherals: No MM, Dolphin only, + CTS (F3), or + CTS + adjudicate (F3, Ctrl+K)\n"
    "- Fails if no Dolphin5 PC is online, or Dolphin5 is open but no Dolphin5*.ahk is running\n"
    "- Grey \"type unknown\" PCs: client older than 2.3.1, or its type prompt was closed"
)


# Every earlier wording; replaced automatically on startup if still unedited.
_OLD_TIMING_CLIENTS_NOTES = (_OLD_TIMING_CLIENTS_NOTE, _OLD_TIMING_CLIENTS_NOTE_V2,
                             _OLD_TIMING_CLIENTS_NOTE_V3, _OLD_TIMING_CLIENTS_NOTE_V4)


def _checklist_seed():
    """Small starter set derived from the system's existing architecture
    (network share, schedule import, Companion, client heartbeats). Real
    pre-meet routine items are expected to be added/edited later once actually
    run through live -- this just proves the auto+manual mix end-to-end."""
    return [
        {"label": "Network share reachable", "category": "auto",
         "checker_type": "path_reachable",
         "checker_params": json.dumps({"path": config.WATCH_DIR}), "sort_order": 10},
        {"label": "Schedule imported for active meet", "category": "auto",
         "checker_type": "schedule_imported",
         "checker_params": "{}", "sort_order": 20,
         "notes": CHECKLIST_IMPORT_LOCATION_NOTE},
        {"label": "Session report imported (optional)", "category": "auto",
         "checker_type": "session_report_imported",
         "checker_params": "{}", "sort_order": 25,
         "notes": CHECKLIST_IMPORT_LOCATION_NOTE + "\nOptional -- not required for the schedule import above."},
        {"label": "Bitfocus Companion connected", "category": "auto",
         "checker_type": "companion_connected",
         "checker_params": "{}", "sort_order": 30},
        {"label": "GEN7 timing clients", "category": "auto",
         "checker_type": "timing_clients",
         "checker_params": json.dumps({"type": "GEN7"}), "sort_order": 40,
         "notes": CHECKLIST_GEN7_CLIENTS_NOTE},
        {"label": "Dolphin timing clients", "category": "auto",
         "checker_type": "timing_clients",
         "checker_params": json.dumps({"type": "Dolphin5"}), "sort_order": 41,
         "notes": CHECKLIST_DOLPHIN_CLIENTS_NOTE},
        {"label": "Dolphin5 TCP control", "category": "auto",
         "checker_type": "dolphin5_connected",
         "checker_params": "{}", "sort_order": 45},
        {"label": "Dolphin Meet Manager open", "category": "manual",
         "checker_type": None, "checker_params": None, "sort_order": 46},
        {"label": "Meet Mobile off", "category": "manual",
         "checker_type": None, "checker_params": None, "sort_order": 47},
        {"label": "Correct Dolphin dataset selected", "category": "manual",
         "checker_type": None, "checker_params": None, "sort_order": 48},
        {"label": "Vicreo running (Gen7)", "category": "manual",
         "checker_type": None, "checker_params": None, "sort_order": 49},
        {"label": "Vicreo running (Meet Manager)", "category": "manual",
         "checker_type": None, "checker_params": None, "sort_order": 50},
        {"label": "Gen7 AHK scripts deployed and running (automation work in progress)",
         "category": "manual", "checker_type": None, "checker_params": None,
         "sort_order": 51},
        {"label": "Meet Manager AHK scripts deployed and running (automation work in progress)",
         "category": "manual", "checker_type": None, "checker_params": None,
         "sort_order": 52},
        {"label": "Streamline: correct config selected", "category": "manual",
         "checker_type": None, "checker_params": None, "sort_order": 53},
        {"label": "GEN7 software settings configured", "category": "manual",
         "checker_type": None, "checker_params": None, "sort_order": 54},
        {"label": "Physical walkthrough complete (pads, watches, printer, etc.)",
         "category": "manual", "checker_type": None, "checker_params": None,
         "sort_order": 55},
    ]


def _seed_checklist_items():
    """Insert the starter items exactly once, on first run only. Safe to call
    every startup -- no-ops as soon as any item exists, so items you've since
    edited or removed directly in the DB won't be silently re-added."""
    with get_conn() as conn:
        count = conn.execute("SELECT COUNT(*) FROM checklist_items").fetchone()[0]
    if count > 0:
        return
    with get_write_conn() as conn:
        for item in _checklist_seed():
            conn.execute(
                """INSERT INTO checklist_items
                   (label, category, checker_type, checker_params, sort_order, notes)
                   VALUES (?,?,?,?,?,?)""",
                (item["label"], item["category"], item["checker_type"],
                 item["checker_params"], item["sort_order"], item.get("notes"))
            )
    log.info("Checklist starter items seeded.")


def _backfill_checklist_notes():
    """Fill in notes for the import-related and timing-client items on databases that were
    already seeded before the notes column existed. Only replaces a row's
    notes when they're still blank or match a known-old auto-generated
    version of this text (e.g. the single-line text this note used before
    bullets were added) -- a note edited by hand to something else is left
    alone, same "don't silently re-add what's been edited" rule as
    _seed_checklist_items."""
    schedule_note = CHECKLIST_IMPORT_LOCATION_NOTE
    session_note = CHECKLIST_IMPORT_LOCATION_NOTE + "\nOptional -- not required for the schedule import above."
    old_schedule_note = (
        "Looks for Meet Manager CSVs in Documents\\ (on whichever machine runs "
        "the server) or anywhere under \\\\CSAC-001\\swmeets8\\racenumbers."
    )
    old_session_note = old_schedule_note + " Optional -- not required for the schedule import above."
    with get_write_conn() as conn:
        conn.execute(
            "UPDATE checklist_items SET notes=? "
            "WHERE label='Schedule imported for active meet' "
            "AND (notes IS NULL OR notes='' OR notes=?)",
            (schedule_note, old_schedule_note)
        )
        conn.execute(
            "UPDATE checklist_items SET notes=? "
            "WHERE label='Session report imported (optional)' "
            "AND (notes IS NULL OR notes='' OR notes=?)",
            (session_note, old_session_note)
        )
        conn.execute(
            "UPDATE checklist_items SET notes=? "
            "WHERE label='Timing machine clients' "
            "AND (notes IS NULL OR notes='' OR notes IN (" + ",".join("?" * len(_OLD_TIMING_CLIENTS_NOTES)) + "))",
            (CHECKLIST_TIMING_CLIENTS_NOTE, *_OLD_TIMING_CLIENTS_NOTES)
        )


def _split_timing_clients_item():
    """2026-12-12: turn the single "Timing machine clients" row into "GEN7
    timing clients" and add "Dolphin timing clients" right after it. Runs once:
    after that no row has the old label. The old row keeps its id, position and
    checked-off history; its notes are only replaced if still an auto version."""
    with get_write_conn() as conn:
        row = conn.execute(
            "SELECT id, sort_order, notes FROM checklist_items "
            "WHERE label='Timing machine clients' AND checker_type='timing_clients'"
        ).fetchone()
        if not row:
            return
        auto_notes = (None, "", CHECKLIST_TIMING_CLIENTS_NOTE, *_OLD_TIMING_CLIENTS_NOTES,
                      # The FourMode wording, live until this split but never in the list above.
                      CHECKLIST_TIMING_CLIENTS_NOTE.replace("Dolphin5_v<version>.ahk", "Dolphin5_FourMode.ahk"))
        gen7_notes = CHECKLIST_GEN7_CLIENTS_NOTE if row["notes"] in auto_notes else row["notes"]
        conn.execute(
            "UPDATE checklist_items SET label='GEN7 timing clients', checker_params=?, notes=? WHERE id=?",
            (json.dumps({"type": "GEN7"}), gen7_notes, row["id"])
        )
        conn.execute(
            """INSERT INTO checklist_items
               (label, category, checker_type, checker_params, sort_order, notes)
               VALUES (?,?,?,?,?,?)""",
            ("Dolphin timing clients", "auto", "timing_clients",
             json.dumps({"type": "Dolphin5"}), row["sort_order"] + 1,
             CHECKLIST_DOLPHIN_CLIENTS_NOTE)
        )
    log.info("Checklist: split 'Timing machine clients' into GEN7 and Dolphin rows.")


def get_checklist_items(active_only=True):
    query = "SELECT * FROM checklist_items"
    if active_only:
        query += " WHERE active=1"
    query += " ORDER BY sort_order ASC, id ASC"
    with get_conn() as conn:
        rows = conn.execute(query).fetchall()
    return [dict(r) for r in rows]


def get_checklist_state(meet_id):
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT item_id, checked, checked_at FROM checklist_state WHERE meet_id=?",
            (meet_id,)
        ).fetchall()
    return {r["item_id"]: dict(r) for r in rows}


def set_checklist_state(item_id, meet_id, checked):
    checked_at = datetime.now().isoformat(timespec="seconds") if checked else None
    with get_write_conn() as conn:
        conn.execute(
            """INSERT INTO checklist_state (item_id, meet_id, checked, checked_at)
               VALUES (?,?,?,?)
               ON CONFLICT(item_id, meet_id)
               DO UPDATE SET checked=excluded.checked, checked_at=excluded.checked_at""",
            (item_id, meet_id, 1 if checked else 0, checked_at)
        )
    return True


def get_checklist_notes():
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT id, note_text, created_at FROM checklist_notes ORDER BY created_at DESC"
        ).fetchall()
    return [dict(r) for r in rows]


def add_checklist_note(text):
    with get_write_conn() as conn:
        cursor = conn.execute("INSERT INTO checklist_notes (note_text) VALUES (?)", (text,))
    return cursor.lastrowid


def delete_checklist_note(note_id):
    with get_write_conn() as conn:
        result = conn.execute("DELETE FROM checklist_notes WHERE id=?", (note_id,))
    return result.rowcount > 0


# ===========================================================================
# DOLPHIN5 CONNECTION CONFIG
# ===========================================================================
# Persists the host/port set from the dashboard for each pool's Dolphin5
# unit, so it survives a server restart instead of reverting to whatever's
# hardcoded (unlike obs_control's in-memory-only config) — Pool 2's unit in
# particular isn't reliably the same physical machine meet to meet, so
# there's no sensible hardcoded default to fall back to.

def get_dolphin5_configs():
    """Return {pool_num: {"host":.., "port":..}} for whatever's been saved."""
    with get_conn() as conn:
        rows = conn.execute("SELECT pool_num, host, port FROM dolphin5_config").fetchall()
    return {r["pool_num"]: {"host": r["host"], "port": r["port"]} for r in rows}


def save_dolphin5_config(pool_num, host=None, port=None):
    with get_write_conn() as conn:
        conn.execute(
            """INSERT INTO dolphin5_config (pool_num, host, port, updated_at)
               VALUES (?,?,?,datetime('now'))
               ON CONFLICT(pool_num)
               DO UPDATE SET host=excluded.host, port=excluded.port, updated_at=excluded.updated_at""",
            (pool_num, host, port)
        )


# ===========================================================================
# AHK MM IMPORT MODE
# ===========================================================================
# Each pool's Peripherals > AHK MM import mode, so a server restart keeps it.

def get_ahk_import_modes():
    """Return {pool_num: mode} for whatever's been saved."""
    with get_conn() as conn:
        rows = conn.execute("SELECT pool_num, mode FROM ahk_import_mode").fetchall()
    return {r["pool_num"]: r["mode"] for r in rows}


def save_ahk_import_mode(pool_num, mode):
    with get_write_conn() as conn:
        conn.execute(
            """INSERT INTO ahk_import_mode (pool_num, mode, updated_at)
               VALUES (?,?,datetime('now'))
               ON CONFLICT(pool_num)
               DO UPDATE SET mode=excluded.mode, updated_at=excluded.updated_at""",
            (pool_num, mode)
        )


# ===========================================================================
# APP SETTINGS (server-wide)
# ===========================================================================

TIME_SOURCES = ("meetprogram", "sessionreport")


def get_setting(key, default=None):
    with get_conn() as conn:
        row = conn.execute("SELECT value FROM app_settings WHERE key=?", (key,)).fetchone()
    return row["value"] if row and row["value"] is not None else default


def set_setting(key, value):
    with get_write_conn() as conn:
        conn.execute(
            """INSERT INTO app_settings (key, value, updated_at)
               VALUES (?,?,datetime('now'))
               ON CONFLICT(key)
               DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at""",
            (key, value)
        )


def get_time_source():
    """'meetprogram' (default) or 'sessionreport'."""
    try:
        v = get_setting("time_source", "meetprogram")
    except Exception:
        return "meetprogram"
    return v if v in TIME_SOURCES else "meetprogram"


def _hhmm_to_min(t):
    """'HH:MM' or 'HH:MM:SS' -> minutes after midnight (float), else None."""
    if not t:
        return None
    try:
        parts = [int(p) for p in str(t).strip().split(":")]
        return parts[0] * 60 + parts[1] + (parts[2] / 60.0 if len(parts) > 2 else 0)
    except (ValueError, IndexError):
        return None


def _apply_session_report_cascade(rows):
    """Session Report time source: each heat's time = Session Report heat-1
    time + (its Meet Program time - heat 1's Meet Program time). Breaks are
    already inside the Session Report's printed times. A manual override_start
    still wins. Events with no Session Report time keep Meet Program times.
    Rewrites effective_start and delta_minutes in place; Meet Program values
    stay in projected_start."""
    anchors = {}  # event_id -> (sr_min, mp_min) from the row carrying session_report_start
    for r in rows:
        sr = _hhmm_to_min(r.get("session_report_start"))
        mp = _hhmm_to_min(r.get("projected_start"))
        k = (r["event_id"], r.get("session"))   # per event+session: P/F and split finals
        if sr is not None and mp is not None and k not in anchors:
            anchors[k] = (sr, mp)
    for r in rows:
        r["time_from_session_report"] = False
        a = anchors.get((r["event_id"], r.get("session")))
        mp = _hhmm_to_min(r.get("projected_start"))
        if not a or mp is None or r.get("override_start"):
            continue
        offset = a[0] - a[1]  # minutes the Session Report moves this event
        new_min = mp + offset
        r["effective_start"] = "%02d:%02d" % ((int(round(new_min)) // 60) % 24, int(round(new_min)) % 60)
        r["time_from_session_report"] = True
        if r.get("delta_minutes") is not None:
            r["delta_minutes"] = round(r["delta_minutes"] - offset, 2)


def _has_session_report_entries(meet_id, db_path=None):
    try:
        if db_path:
            c = sqlite3.connect(db_path)
            try:
                return c.execute("SELECT 1 FROM session_report_entries WHERE meet_id=? LIMIT 1",
                                 (meet_id,)).fetchone() is not None
            finally:
                c.close()
        with get_conn() as conn:
            return conn.execute("SELECT 1 FROM session_report_entries WHERE meet_id=? LIMIT 1",
                                (meet_id,)).fetchone() is not None
    except Exception:
        return False


def _resort_by_effective_start(rows):
    """Session Report time source: put rows in Session-Report-corrected time
    order (session number first, as the SQL does), so a heat sheet export with
    bad per-heat times can't scramble the order. Ties keep import order.
    heat_order is renumbered in memory only (never written) so current/next
    logic follows the same order the dashboard shows."""
    def key(r):
        try:
            sess = int(str(r.get("session") or "").split()[0].rstrip("ABCDabcd") or 0)
        except ValueError:
            sess = 0
        t = _hhmm_to_min(r.get("effective_start")) if r.get("effective_start") else None
        if t is None:
            t = _hhmm_to_min(r.get("projected_start"))
        # Group start time first (see _SESSION_START_SQL): an appended finals
        # session without a number must not jump above the day's prelims.
        return (r.get("session_start") or "99:99", sess, t if t is not None else 99999,
                r.get("heat_order") or 0)
    rows.sort(key=key)
    for i, r in enumerate(rows, 1):
        r["heat_order"] = i


# ===========================================================================
# EVENT NAMES
# ===========================================================================

def get_event_names(meet_id):
    """{event_id: name} for every event known from either MM report. The
    Meet Program's name (schedule.event_name) wins; the Session Report's
    fills in events the Meet Program doesn't have."""
    with get_conn() as conn:
        names = {r["event_id"]: r["event_name"] for r in conn.execute(
            "SELECT event_id, event_name FROM session_report_events WHERE meet_id=?", (meet_id,))}
        for r in conn.execute(
                "SELECT DISTINCT event_id, event_name FROM schedule WHERE meet_id=? AND event_name IS NOT NULL AND event_name != ''",
                (meet_id,)):
            names[r["event_id"]] = r["event_name"]
    return names


# ===========================================================================
# COMPANION PEER CONFIG
# ===========================================================================
# Same idea as dolphin5_config: which computer runs each pool's Companion
# can change meet to meet, so it's set from the dashboard and persisted.

def get_companion_configs():
    """Return {pool_num: {"host":.., "port":..}} for whatever's been saved."""
    with get_conn() as conn:
        rows = conn.execute("SELECT pool_num, host, port FROM companion_config").fetchall()
    return {r["pool_num"]: {"host": r["host"], "port": r["port"]} for r in rows}


def save_companion_config(pool_num, host=None, port=None):
    with get_write_conn() as conn:
        conn.execute(
            """INSERT INTO companion_config (pool_num, host, port, updated_at)
               VALUES (?,?,?,datetime('now'))
               ON CONFLICT(pool_num)
               DO UPDATE SET host=excluded.host, port=excluded.port, updated_at=excluded.updated_at""",
            (pool_num, host, port)
        )


# ===========================================================================
# BACKUP & SNAPSHOT
# ===========================================================================

def snapshot_db(trigger="scheduled"):
    """Live SQLite backup using the backup API. Safe during active writes."""
    timestamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    snap_file = f"cts_tracker_{timestamp}.db"
    snap_path = os.path.join(config.SNAPSHOT_DIR, snap_file)
    try:
        src = sqlite3.connect(config.DB_PATH)
        dst = sqlite3.connect(snap_path)
        src.backup(dst)
        dst.close()
        src.close()
        with get_write_conn() as conn:
            conn.execute("INSERT INTO snapshots (snapshot_file,trigger) VALUES (?,?)", (snap_file, trigger))
        if config.SNAPSHOT_KEEP_COUNT > 0:
            _rotate_snapshots()
        log.info(f"Snapshot saved: {snap_path} (trigger={trigger})")
        return snap_path
    except Exception as e:
        log.error(f"Snapshot failed: {e}")
        return None


def _rotate_snapshots():
    with get_conn() as conn:
        all_snaps = conn.execute("SELECT id, snapshot_file FROM snapshots ORDER BY created_at ASC").fetchall()
    excess = len(all_snaps) - config.SNAPSHOT_KEEP_COUNT
    if excess <= 0:
        return
    for snap in all_snaps[:excess]:
        path = os.path.join(config.SNAPSHOT_DIR, snap["snapshot_file"])
        if os.path.exists(path):
            os.remove(path)
        with get_write_conn() as conn:
            conn.execute("DELETE FROM snapshots WHERE id=?", (snap["id"],))


def _snapshot_scheduler():
    """Background thread: take a scheduled snapshot every N minutes."""
    interval = config.SNAPSHOT_INTERVAL_MINUTES * 60
    while True:
        time.sleep(interval)
        snapshot_db("scheduled")


# ===========================================================================
# LANE POSTS (Companion LaneIOString)
# ===========================================================================

LANE_POST_WINDOW_SECONDS = 5  # live 2026-10-25: post lands 0.9-1.3s before its .gen


def _attach_lane_posts(rows, meet_id, db_path=None):
    """Pair each row's shown race (.gen) with the pool Companion's LaneIOString
    post: same pool, within LANE_POST_WINDOW_SECONDS of the .gen's file time.
    Several in the window -> the latest wins and lane_post_multi is set.
    lane_post_mismatch = the post's stamped event/heat isn't this row's (time
    match is trusted; the stamp is only a cross-check, flagged for review).
    Rows with no post keep the plain two-colour lanes. Old snapshots without
    a lane_posts table just get no posts."""
    for row in rows:
        row["lane_post_off"] = None
        row["lane_post_multi"] = False
        row["lane_post_mismatch"] = False
        row["lane_post_info"] = None
    try:
        if db_path:
            conn = sqlite3.connect(db_path)
            conn.row_factory = sqlite3.Row
        else:
            conn = sqlite3.connect(config.DB_PATH)
            conn.row_factory = sqlite3.Row
        try:
            posts = [dict(r) for r in conn.execute(
                "SELECT * FROM lane_posts WHERE meet_id=? AND pool_num IS NOT NULL", (meet_id,))]
        finally:
            conn.close()
    except sqlite3.Error:
        return
    if not posts:
        return
    for p in posts:
        try:
            p["_t"] = datetime.fromisoformat(p["received_at"])
        except (TypeError, ValueError):
            p["_t"] = None
    for row in rows:
        ft, pool = row.get("cts_file_time"), row.get("pool")
        if not ft or not pool:
            continue
        try:
            t = datetime.fromisoformat(str(ft))
        except ValueError:
            continue
        near = [p for p in posts if p["_t"] and p["pool_num"] == pool
                and abs((p["_t"] - t).total_seconds()) <= LANE_POST_WINDOW_SECONDS]
        if not near:
            continue
        near.sort(key=lambda p: p["_t"])
        best = near[-1]
        row["lane_post_off"] = best["lanes_off"] or ""
        row["lane_post_multi"] = len(near) > 1
        row["lane_post_mismatch"] = (
            str(best["stamped_event"]) != str(row["event_id"])
            or str(best["stamped_heat"]) != str(row["heat"]))
        row["lane_post_info"] = "; ".join(
            f"#{p['id']} {p['received_at'][11:19]} off[{p['lanes_off'] or '-'}] "
            f"stamped {p['stamped_event']}-{p['stamped_heat']}" for p in near)


def lanes_off_from_string(lane_io_string):
    """Each GEN7 lane key press appends its digit; an odd count = lane OFF."""
    digits = [c for c in (lane_io_string or "") if c in "12345678"]
    return [n for n in range(1, 9) if digits.count(str(n)) % 2 == 1]


def add_lane_post(meet_id, received_at, source_ip, pool_num, lane_io_string,
                  stamped_event, stamped_heat):
    lanes_off = ",".join(str(n) for n in lanes_off_from_string(lane_io_string))
    with get_write_conn() as conn:
        cur = conn.execute(
            """INSERT INTO lane_posts (meet_id, received_at, source_ip, pool_num,
               lane_io_string, lanes_off, stamped_event, stamped_heat)
               VALUES (?,?,?,?,?,?,?,?)""",
            (meet_id, received_at, source_ip, pool_num, lane_io_string, lanes_off,
             stamped_event, stamped_heat))
        return cur.lastrowid, lanes_off
