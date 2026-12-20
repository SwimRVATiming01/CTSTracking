"""
ingestion.py - Meet Manager CSV import, CTS/Dolphin ingestion pipeline,
               CTS<->Dolphin correlation, and schedule approval workflow.
"""

import csv
import json
import logging
import os
import re
import shutil
import threading
import time
from datetime import datetime, timedelta

import config
from database import (
    get_active_meet, get_conn, get_write_conn, _log_ingestion,
    get_companion_configs, get_dolphin5_configs, link_races,
    wipe_database, create_meet, export_race_log_csv, snapshot_db,
)
from parsers import (
    parse_cts_filename, parse_dolphin_filename, parse_cts_file, parse_dolphin_file,
    parse_gen_filename, parse_gen_file,
    parse_dolphin5_xml_filename, parse_dolphin5_xml_file,
)

log = logging.getLogger("cts_tracker")


# ===========================================================================
# MEET MANAGER CSV PARSER
# ===========================================================================

def _parse_time_to_24h(time_str):
    time_str = time_str.strip()
    for fmt in ("%I:%M %p", "%I:%M%p"):
        try:
            return datetime.strptime(time_str, fmt).strftime("%H:%M")
        except ValueError:
            continue
    return None


def _parse_event_col(event_col):
    """
    Parse the Event column.

    MM8 prints back-to-back Girls/Boys events sharing one heat sheet block
    as a single combined header, e.g. "#35 / 36 Girls / Boys 13&O 1500 Free" —
    two real events (35=Girls, 36=Boys) with no per-heat event number in this
    column; that split only shows up in the Heat column (see _parse_heat_col).

    Returns dict:
      combined   : bool
      event_id   : event number, non-combined only (else None)
      event_name : event name, non-combined only (else None)
      genders    : {"Girls": "35", "Boys": "36"}, combined only (else None)
      base_name  : name with the "Girls / Boys" token stripped, combined only
    """
    event_col = event_col.strip()

    m = re.match(
        r"^#(\d+)\s*/\s*(\d+)\s+(Girls|Boys)\s*/\s*(Girls|Boys)\s+(.*)",
        event_col, re.IGNORECASE
    )
    if m:
        ev_a, ev_b, gender_a, gender_b, rest = m.groups()
        return {
            "combined": True, "event_id": None, "event_name": None,
            "genders": {gender_a.title(): ev_a, gender_b.title(): ev_b},
            "base_name": rest.strip(),
        }

    m = re.match(r"^#(\w+)\s+(.*)", event_col)
    if m:
        return {
            "combined": False, "event_id": m.group(1), "event_name": m.group(2).strip(),
            "genders": None, "base_name": None,
        }
    return {
        "combined": False, "event_id": "", "event_name": event_col,
        "genders": None, "base_name": None,
    }


def _parse_heat_col(heat_col):
    result = {"heat_num": None, "heat_label": None, "heat_type": "Timed Finals",
              "start_time": None, "gender": None}
    heat_col = heat_col.strip()

    # Combined-gender events (see _parse_event_col) carry the true per-gender
    # heat number in this parenthetical, e.g.
    #   "Heat   1   (Heat 1 Girls 1500 Free)   Starts at 02:25 PM"
    # — the outer "Heat 1" just counts sequentially across both genders
    # (Girls heat 1, Boys heat 1, Girls heat 2, Boys heat 2, ...).
    m_inner = re.search(r"\(Heat\s+(\d+)\s+(Girls|Boys)\b", heat_col, re.IGNORECASE)
    if m_inner:
        result["heat_num"] = m_inner.group(1)
        result["gender"] = m_inner.group(2).title()
    else:
        m = re.match(r"Heat\s+(\d+)", heat_col, re.IGNORECASE)
        if m:
            result["heat_num"] = m.group(1)

    m_time = re.search(r"Starts at\s+(\d{1,2}:\d{2}\s*[AP]M)", heat_col, re.IGNORECASE)
    if m_time:
        result["start_time"] = _parse_time_to_24h(m_time.group(1))

    if re.search(r"\bFinals?\b", heat_col, re.IGNORECASE):
        result["heat_type"] = "Finals"
        m_label = re.search(
            r"Heat\s+\d+\s+(?:of\s+\d+\s+)?(.*?)\s+(?:Final|Starts at)",
            heat_col, re.IGNORECASE
        )
        if m_label:
            result["heat_label"] = m_label.group(1).strip(" -")
    elif re.search(r"\bPrelims?\b", heat_col, re.IGNORECASE):
        result["heat_type"] = "Prelims"
        result["heat_label"] = "Prelims"

    return result


def _round_class(text):
    """'P' for a prelims heat/round, 'F' for anything else (Finals, Timed
    Finals, Finals-S, Finals-2). Rows are matched across the two MM reports by
    event + this class + heat number."""
    return "P" if str(text or "").strip().lower().startswith("prelim") else "F"


def _parse_program_heats(filepath, session_override=None):
    """Meet Program CSV -> (heats, stats). heats: {(event_id, class, heat): dict}.
    Keyed by round class so a whole-meet program with prelims AND finals of one
    event keeps both heat 1s."""
    stats = {"inserted": 0, "updated": 0, "skipped": 0, "errors": [], "session": None, "meet_name": None}
    heats = {}
    with open(filepath, newline="", encoding="utf-8-sig", errors="replace") as f:
        for line_num, row in enumerate(csv.reader(f), start=1):
            while len(row) <= max(
                config.MM_COL_SESSION, config.MM_COL_EVENT_FULL,
                config.MM_COL_HEAT_INFO, config.MM_COL_LANE
            ):
                row.append("")

            session_raw = row[config.MM_COL_SESSION].strip()
            event_raw   = row[config.MM_COL_EVENT_FULL].strip()
            heat_raw    = row[config.MM_COL_HEAT_INFO].strip()
            meet_raw    = row[config.MM_COL_MEET_NAME].strip()

            if not event_raw.startswith("#") or not heat_raw.lower().startswith("heat"):
                continue
            # Page-break repeat of a heat header, e.g. "Heat 19  (#101 Women ...)":
            # no round, no time. Keyed by round now, it would become a bogus
            # timed-final heat.
            if re.match(r"Heat\s+\d+\s+\(#", heat_raw, re.IGNORECASE):
                continue

            session = session_override or session_raw
            if not stats["session"]:
                stats["session"] = session
            if not stats["meet_name"]:
                stats["meet_name"] = _clean_meet_name(meet_raw)

            event_info = _parse_event_col(event_raw)
            parsed = _parse_heat_col(heat_raw)
            if not parsed["heat_num"]:
                continue

            if event_info["combined"]:
                if not parsed["gender"]:
                    stats["errors"].append(
                        f"Line {line_num}: combined event but no per-heat gender in heat col: {repr(heat_raw)}"
                    )
                    continue
                event_id = event_info["genders"].get(parsed["gender"])
                if not event_id:
                    stats["errors"].append(
                        f"Line {line_num}: heat gender {parsed['gender']!r} not in combined event genders "
                        f"{event_info['genders']}: {repr(event_raw)}"
                    )
                    continue
                event_name = f"{parsed['gender']} {event_info['base_name']}"
            else:
                event_id = event_info["event_id"]
                event_name = event_info["event_name"]
                if not event_id:
                    stats["errors"].append(f"Line {line_num}: bad event col: {repr(event_raw)}")
                    continue

            key = (event_id, _round_class(parsed["heat_type"]), parsed["heat_num"])
            if key not in heats:
                heats[key] = {
                    "session":    session,
                    "event_id":   event_id,
                    "event_name": event_name,
                    "heat":       parsed["heat_num"],
                    "heat_label": parsed["heat_label"],
                    "heat_type":  parsed["heat_type"],
                    "start_time": parsed["start_time"],
                }
            elif heats[key]["start_time"] is None and parsed["start_time"] is not None:
                heats[key]["start_time"] = parsed["start_time"]
    return heats, stats


def _row_key(row):
    return (str(row["event_id"]), _round_class(row["heat_type"]), str(row["heat"]))


def import_schedule(filepath, meet_id, session_override=None, append=False):
    """
    Load a Meet Program CSV into the meet's schedule, merging in place:
    a heat already there (same event, round class, heat number) gets the
    program's times/labels; overrides, hidden flags and race links stay.
    New heats are added. With a Session Report loaded, the rows' sessions
    come from the Session Report (see reconcile_schedule); without one the
    program's own session column is used (program-only fallback).
    `append` is accepted for old callers and ignored: every import merges.
    Returns stats dict.
    """
    try:
        heats, stats = _parse_program_heats(filepath, session_override)
    except Exception as e:
        log.error(f"Schedule import error: {e}")
        return {"inserted": 0, "updated": 0, "skipped": 0, "errors": [f"File read error: {e}"],
                "session": None, "meet_name": None}

    if not heats:
        stats["errors"].append("No valid heat data found.")
        return stats

    batch = datetime.now().isoformat(timespec="microseconds")
    with get_write_conn() as conn:
        existing = {}
        for r in conn.execute("SELECT * FROM schedule WHERE meet_id=?", (meet_id,)):
            if r["row_source"] == "manual":
                continue
            existing.setdefault(_row_key(r), r)
        for key, h in heats.items():
            row = existing.get(key)
            if row is not None:
                conn.execute(
                    """UPDATE schedule SET event_name=?, heat_label=?, heat_type=?,
                       projected_start=?, program_batch=?, imported_at=datetime('now')
                       WHERE id=?""",
                    (h["event_name"], h["heat_label"], h["heat_type"], h["start_time"],
                     batch, row["id"]))
                if row["override_start"]:
                    stats["skipped"] += 1
                else:
                    stats["updated"] += 1
                continue
            # New heat. Session is provisional: reconcile_schedule moves it to
            # its Session Report session. A whole-meet program puts prelims and
            # finals of one event under one session label, so on a clash the
            # round goes into the label.
            sessions = [h["session"], f"{h['session']} ({h['heat_type']})"]
            for sess in sessions:
                try:
                    conn.execute(
                        """INSERT INTO schedule
                           (meet_id,session,event_id,event_name,heat,heat_label,heat_type,
                            projected_start,heat_order,program_batch,row_source)
                           VALUES (?,?,?,?,?,?,?,?,?,?,'program')""",
                        (meet_id, sess, h["event_id"], h["event_name"], h["heat"],
                         h["heat_label"], h["heat_type"], h["start_time"], 0, batch))
                    stats["inserted"] += 1
                    break
                except Exception as e:
                    if sess is sessions[-1]:
                        stats["errors"].append(f"Event {h['event_id']} heat {h['heat']}: {e}")

    flags = reconcile_schedule(meet_id, program_batch=batch)
    stats["flags"] = flags

    log.info(
        f"Schedule imported: meet={meet_id} session={stats['session']} — "
        f"{stats['inserted']} inserted, {stats['updated']} updated, "
        f"{stats['skipped']} overrides preserved, {len(flags)} flag(s), {len(stats['errors'])} errors"
    )
    _log_ingestion(os.path.basename(filepath), "schedule", None, None, "imported")
    # Imports can add rows: re-link every race in the meet.
    try:
        link_races(meet_id)
    except Exception as e:
        log.warning(f"Race linking after import failed: {e}")
    return stats


# ---------------------------------------------------------------------------
# SESSION-REPORT-FIRST RECONCILE (2026-12-15)
# ---------------------------------------------------------------------------
STRAY_SESSION = "Not in Session Report"
FLAG_EXTRA   = "Extra heat: Meet Program has more heats than the Session Report (hidden)"
FLAG_MISSING = "Missing from the latest Meet Program (hidden)"
FLAG_STRAY   = "Event/round not in the Session Report"
DEFAULT_HEAT_MINUTES = 2.5   # spacing for heats with no Meet Program time


def _entry_heats(e):
    first = e["first_heat"] or 1
    return [str(h) for h in range(first, first + (e["heats"] or 0))]


def reconcile_schedule(meet_id, program_batch=None):
    """
    Bring the schedule in line with the Session Report + Meet Program:
      - every heat of every Session Report entry exists (created if needed),
        in that entry's session; heat 1 of the entry carries its start time
      - program heats past the Session Report's count stay, in the round's
        last session, hidden (auto_hidden) and flagged FLAG_EXTRA (rule C,
        2026-12-17: rows = higher count, extras beyond the lower count hidden)
      - heats whose event/round the Session Report lacks go to STRAY_SESSION,
        flagged FLAG_STRAY
      - heats of an entry the newest program covers but doesn't list are
        hidden and flagged FLAG_MISSING (auto_hidden); listed again -> unhidden
      - heat_order is rebuilt: day, then time, then event, then heat
    Manual (Add Heat) rows are never touched. Without a Session Report only
    the ordering of new rows happens (program-only fallback).
    Returns a list of flag dicts for the import screen.
    """
    flags = []
    with get_write_conn() as conn:
        entries = [dict(r) for r in conn.execute(
            "SELECT rowid AS _pos, * FROM session_report_entries WHERE meet_id=? ORDER BY session_order, rowid",
            (meet_id,))]
        if not entries:
            _order_new_rows(conn, meet_id)
            return flags

        rows = [dict(r) for r in conn.execute("SELECT * FROM schedule WHERE meet_id=?", (meet_id,))]
        idx = {}
        for r in rows:
            if r.get("row_source") != "manual":
                idx.setdefault(_row_key(r), r)

        covered = set()
        last_entry = {}     # (event, class) -> its last entry in file order
        for e in entries:
            cls = _round_class(e["round"])
            last_entry[(e["event_id"], cls)] = e
            heat_type = "Prelims" if cls == "P" else "Finals"
            for i, h in enumerate(_entry_heats(e)):
                key = (e["event_id"], cls, h)
                covered.add(key)
                sr_start = e["starts_at"] if i == 0 else None
                row = idx.get(key)
                try:
                    if row is None:
                        conn.execute(
                            """INSERT INTO schedule
                               (meet_id,session,event_id,event_name,heat,heat_type,heat_order,
                                sr_round,session_report_start,session_report_imported_at,row_source)
                               VALUES (?,?,?,?,?,?,0,?,?,datetime('now'),'session_report')""",
                            (meet_id, e["session"], e["event_id"], e["event_name"] or "", h,
                             heat_type, e["round"], sr_start))
                    else:
                        conn.execute(
                            """UPDATE schedule SET session=?, sr_round=?, session_report_start=?,
                               session_report_imported_at=datetime('now'),
                               import_flag=CASE WHEN auto_hidden=1 THEN import_flag ELSE NULL END
                               WHERE id=?""",
                            (e["session"], e["round"], sr_start, row["id"]))
                except Exception as ex:
                    flags.append({"event_id": e["event_id"], "heat": h, "session": e["session"],
                                  "flag": f"Could not place heat: {ex}"})

        # Rows outside every Session Report range
        for key, row in idx.items():
            if key in covered:
                continue
            le = last_entry.get(key[:2])
            if le is not None:
                sess, flag = le["session"], FLAG_EXTRA
            else:
                sess, flag = STRAY_SESSION, FLAG_STRAY
            hide = 1 if flag == FLAG_EXTRA else 0
            try:
                conn.execute("UPDATE schedule SET session=?, sr_round=?, import_flag=?, "
                             "hidden=CASE WHEN ?=1 THEN 1 ELSE hidden END, "
                             "auto_hidden=CASE WHEN ?=1 THEN 1 ELSE auto_hidden END WHERE id=?",
                             (sess, le["round"] if le else None, flag, hide, hide, row["id"]))
            except Exception:
                conn.execute("UPDATE schedule SET import_flag=? WHERE id=?", (flag, row["id"]))
            flags.append({"event_id": key[0], "heat": key[2], "session": sess, "flag": flag})

        # Missing from the newest program that covers an entry -> hide + flag
        rows = {_row_key(r): dict(r) for r in conn.execute(
            "SELECT * FROM schedule WHERE meet_id=? AND COALESCE(row_source,'')!='manual'", (meet_id,))}
        for e in entries:
            cls = _round_class(e["round"])
            ers = [rows.get((e["event_id"], cls, h)) for h in _entry_heats(e)]
            ers = [r for r in ers if r]
            batches = [r["program_batch"] for r in ers if r["program_batch"]]
            if not batches:
                continue   # no program covers this entry yet (e.g. unseeded finals)
            latest = max(batches)
            for r in ers:
                if r["program_batch"] == latest:
                    if r["auto_hidden"]:
                        conn.execute("UPDATE schedule SET hidden=0, auto_hidden=0, import_flag=NULL WHERE id=?",
                                     (r["id"],))
                else:
                    conn.execute("UPDATE schedule SET hidden=1, auto_hidden=1, import_flag=? WHERE id=?",
                                 (FLAG_MISSING, r["id"]))
                    flags.append({"event_id": e["event_id"], "heat": r["heat"], "session": e["session"],
                                  "flag": FLAG_MISSING})

        # Extra heats (past the Session Report's count) that the newest
        # program for their round no longer lists: hide + flag the same way
        newest = {}
        for k, r in rows.items():
            if r["program_batch"]:
                newest[k[:2]] = max(newest.get(k[:2], ""), r["program_batch"])
        for k, r in rows.items():
            if k in covered or not r["program_batch"] or k[:2] not in last_entry:
                continue
            if r["program_batch"] < newest[k[:2]]:
                conn.execute("UPDATE schedule SET hidden=1, auto_hidden=1, import_flag=? WHERE id=?",
                             (FLAG_MISSING, r["id"]))
                flags = [f for f in flags if not (f["event_id"] == k[0] and str(f["heat"]) == k[2])]
                flags.append({"event_id": k[0], "heat": k[2], "session": r["session"], "flag": FLAG_MISSING})
            # (rule C: an extra heat the newest program still lists stays hidden)

        _order_all_rows(conn, meet_id, entries)
    for f in flags:
        log.info(f"Schedule flag: event {f['event_id']} heat {f['heat']} ({f['session']}): {f['flag']}")
    return flags


def _hhmm(t):
    try:
        hh, mm = str(t).split(":")[:2]
        return int(hh) * 60 + int(mm)
    except (ValueError, AttributeError):
        return None


def _num(v, default=9999):
    try:
        return int(v)
    except (TypeError, ValueError):
        return default


def _order_all_rows(conn, meet_id, entries):
    """heat_order = Session Report order (2026-12-19, user): session as
    printed, then each event's printed position in its session, then heat.
    Meet Program times never move rows (they can be wrong, e.g. every event
    starting at the session start). Rows with no entry of their own keep
    their place: extra heats follow their round's last entry, manual (Add
    Heat) rows follow the row they came after, strays go last. Time order
    stays available as the dashboard's per-screen Sort: Wall Time."""
    pos = {}            # (session, event_id) -> (session rank, position in file)
    sess_rank = {}
    for e in entries:
        sess_rank.setdefault(e["session"], len(sess_rank))
        pos.setdefault((e["session"], e["event_id"]), (sess_rank[e["session"]], e["_pos"]))
    rows = [dict(r) for r in conn.execute(
        "SELECT * FROM schedule WHERE meet_id=? ORDER BY heat_order, id", (meet_id,))]
    keyed, prev = [], (10**6, 0, 0)
    for n, r in enumerate(rows):
        p = pos.get((r["session"], r["event_id"])) if r.get("row_source") != "manual" else None
        if p is not None:
            k = (p[0], p[1], _num(r["heat"]), 0, n)
            prev = k[:3]
        elif r["session"] == STRAY_SESSION:
            k = (10**6, _num(r["event_id"]), _num(r["heat"]), 0, n)
        else:
            k = (prev[0], prev[1], prev[2], 1, n)    # glued after the row it followed
        keyed.append((k, r["id"]))
    for i, (_, rid) in enumerate(sorted(keyed), start=1):
        conn.execute("UPDATE schedule SET heat_order=? WHERE id=?", (i, rid))


def _order_new_rows(conn, meet_id):
    """Program-only fallback: rows already ordered keep their place, new ones
    (heat_order 0) go after them sorted by time, event, heat -- the old
    Append behaviour, so a finals program lands after the prelims."""
    top = conn.execute("SELECT COALESCE(MAX(heat_order),0) FROM schedule WHERE meet_id=?",
                       (meet_id,)).fetchone()[0]
    new = [dict(r) for r in conn.execute(
        "SELECT id, projected_start, event_id, heat FROM schedule WHERE meet_id=? AND COALESCE(heat_order,0)=0",
        (meet_id,))]
    new.sort(key=lambda r: (r["projected_start"] or "99:99", _num(r["event_id"]), _num(r["heat"])))
    for i, r in enumerate(new, start=top + 1):
        conn.execute("UPDATE schedule SET heat_order=? WHERE id=?", (i, r["id"]))


def _clean_meet_name(raw):
    """Strip trailing date range e.g. ' - 2026-03-05 to 2026-03-08'."""
    return re.sub(r'\s*-\s*\d{1,2}/\d{1,2}/\d{4}\s+to\s+\d{1,2}/\d{1,2}/\d{4}\s*$', '', raw).strip()


def _extract_meet_info_from_csv(filepath, retries=5, delay=0.5):
    """
    Parse meet name, date and session from MM CSV without fully importing it.
    Retries on PermissionError — Meet Manager or AV can still hold the file
    locked in the moment right after the watchdog sees it created.
    Returns dict with meet_name, meet_date, session.
    """
    info = {"meet_name": None, "meet_date": None, "session": None}
    for attempt in range(1, retries + 1):
        try:
            with open(filepath, newline="", encoding="utf-8-sig", errors="replace") as f:
                for row in csv.reader(f):
                    while len(row) <= max(config.MM_COL_MEET_NAME, config.MM_COL_EXPORT_INFO, config.MM_COL_SESSION):
                        row.append("")
                    meet_raw    = row[config.MM_COL_MEET_NAME].strip()
                    export_raw  = row[config.MM_COL_EXPORT_INFO].strip()
                    session_raw = row[config.MM_COL_SESSION].strip()
                    if meet_raw:
                        info["meet_name"] = _clean_meet_name(meet_raw)
                    if session_raw:
                        info["session"] = session_raw
                    m = re.search(r"(\d{1,2}/\d{1,2}/\d{4})", export_raw)
                    if m:
                        try:
                            info["meet_date"] = datetime.strptime(m.group(1), "%m/%d/%Y").strftime("%Y-%m-%d")
                        except ValueError:
                            pass
                    if all(info.values()):
                        break
            return info
        except PermissionError as e:
            if attempt < retries:
                log.warning(f"File locked, retrying in {delay}s ({attempt}/{retries}): {os.path.basename(filepath)}")
                time.sleep(delay)
            else:
                log.warning(f"Could not extract meet info from CSV: {e}")
        except Exception as e:
            log.warning(f"Could not extract meet info from CSV: {e}")
            return info
    return info


def detect_mm_report_type(filepath, retries=15, delay=1.0):
    """
    Sniff which of the two MM 8.0 CSV export types a file is, by content
    (MM_COL_SESSION) rather than filename — operators can name exports anything.
    Returns config.MM_REPORT_TYPE_PROGRAM, config.MM_REPORT_TYPE_SESSION, or None.

    Retry budget is generous (~14s) on purpose: this gates schedule CSVs, which
    can be several MB (a full multi-day heat sheet) and take noticeably longer
    for Meet Manager (or AV scanning a freshly-written file) to release than
    the small race files the rest of this module's retry loops were tuned for.
    Giving up here means the whole schedule import silently never happens —
    worse than a small race file being briefly delayed — so it's worth the wait.
    """
    for attempt in range(1, retries + 1):
        try:
            with open(filepath, newline="", encoding="utf-8-sig", errors="replace") as f:
                row = next(csv.reader(f), [])
            # startswith, not == : MM appends a filter suffix on some exports,
            # e.g. "Meet Program - 11 and Over" when the heat sheet is filtered
            # by age group, vs. the bare "Meet Program" seen on an unfiltered export.
            marker = row[config.MM_COL_SESSION].strip() if len(row) > config.MM_COL_SESSION else ""
            if marker.startswith(config.MM_REPORT_TYPE_PROGRAM):
                return config.MM_REPORT_TYPE_PROGRAM
            if marker.startswith(config.MM_REPORT_TYPE_SESSION):
                return config.MM_REPORT_TYPE_SESSION
            return None
        except PermissionError as e:
            if attempt < retries:
                log.warning(f"File locked, retrying in {delay}s ({attempt}/{retries}): {os.path.basename(filepath)}")
                time.sleep(delay)
            else:
                log.warning(f"Could not detect MM report type: {e}")
                return None
        except Exception as e:
            log.warning(f"Could not detect MM report type: {e}")
            return None
    return None


# ===========================================================================
# RAW FILE BACKUP
# ===========================================================================

def _backup_raw_file(src_path, file_type, retries=5, delay=0.5):
    """
    Copy incoming file to backups dir with timestamp prefix.
    Retries if the file is still locked by another process.
    """
    timestamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    dest = os.path.join(config.BACKUP_DIR, f"{timestamp}_{file_type}_{os.path.basename(src_path)}")
    for attempt in range(1, retries + 1):
        try:
            shutil.copy2(src_path, dest)
            log.debug(f"Backed up: {dest}")
            return dest
        except PermissionError:
            if attempt < retries:
                log.warning(f"File locked, retrying in {delay}s ({attempt}/{retries}): {os.path.basename(src_path)}")
                time.sleep(delay)
            else:
                log.error(f"Could not back up {os.path.basename(src_path)} after {retries} attempts — file still locked")
                raise


# ===========================================================================
# INGESTION PIPELINE
# ===========================================================================

def ingest_cts_file(filepath):
    """Full CTS ingestion pipeline."""
    filename = os.path.basename(filepath)
    _backup_raw_file(filepath, "cts")
    fn = parse_cts_filename(filename)
    cts_data = parse_cts_file(filepath)

    if cts_data is None:
        msg = "Failed to parse CTS file — check log for details"
        _log_ingestion(filename, "cts", fn.get("machine_id"), fn.get("file_time"), "error", msg)
        return {"status": "error", "message": msg}

    active = get_active_meet()
    if not active:
        _add_pending_cts(cts_data, fn, filename)
        _log_ingestion(filename, "cts", fn.get("machine_id"), fn.get("file_time"), "pending", "No active meet")
        return {"status": "pending", "message": "No active meet"}

    race_id = _write_race_log_from_cts(cts_data, fn, active["meet_id"], filename)
    _link_quietly(active["meet_id"])
    matched = _attempt_dolphin_correlation(race_id, fn.get("file_time"))
    _attempt_dolphin5_correlation(race_id, fn.get("file_time"))
    status = "matched" if matched else "pending"
    _log_ingestion(filename, "cts", fn.get("machine_id"), fn.get("file_time"), status)
    return {"status": status, "race_log_id": race_id, "dolphin_matched": matched}


def ingest_dolphin_file(filepath):
    """Full Dolphin ingestion pipeline."""
    filename = os.path.basename(filepath)
    fn = parse_dolphin_filename(filename)

    # Only Dolphin4 .do3 arrives via client.py (which adds __MACHINE__timestamp).
    # Dolphin5 writes its .do3 straight to the share for Meet Manager only;
    # CTSTracking tracks Dolphin5 through its .xml instead.
    if not fn["machine_id"]:
        msg = "Skipped: .do3 not relayed by client.py (Dolphin5, Meet Manager only)"
        _log_ingestion(filename, "dolphin", None, None, "skipped", msg)
        return {"status": "skipped", "message": msg}

    _backup_raw_file(filepath, "dolphin")

    if fn["dolphin_race_num"] is None:
        msg = "Could not extract race number"
        _log_ingestion(filename, "dolphin", fn.get("machine_id"), fn.get("file_time"), "error", msg)
        return {"status": "error", "message": msg}

    dolphin_data = parse_dolphin_file(filepath)

    matched_id = None
    if fn["file_time"]:
        matched_id = _match_dolphin_to_cts(
            fn["dolphin_race_num"], fn.get("dolphin_dataset"), fn["machine_id"],
            fn["file_time"], filename, dolphin_data
        )

    if matched_id:
        _log_ingestion(filename, "dolphin", fn.get("machine_id"), fn.get("file_time"), "matched")
        return {"status": "matched", "race_log_id": matched_id}
    else:
        _add_pending_dolphin(fn, filename, dolphin_data)
        _log_ingestion(filename, "dolphin", fn.get("machine_id"), fn.get("file_time"), "pending", "No CTS match found")
        return {"status": "pending", "message": "Saved to pending"}


# ---------------------------------------------------------------------------
# Pools (2026-12-12). Every GEN7 and Dolphin5 file arrives in its PC's share
# folder ip<octet>_<PC> (Dolphin5 via CTS_Client, .gen written by GEN7 itself).
# The octet gives the PC's address; Peripherals says which pool that address
# is: Companion host per pool = that pool's GEN7 PC, Dolphin5 host per pool =
# its Dolphin5 PC. Looked up fresh on every match, so a pool swap counts at
# once. A Dolphin5 file is never matched to the other pool's race; when either
# pool is unknown (address not in Peripherals, or an old file with no folder)
# matching falls back to the old pool-blind behavior.
# ---------------------------------------------------------------------------

def _folder_ip(folder):
    m = re.match(r"ip(\d{1,3})(?:_|$)", folder or "", re.I)
    return f"{config.TIMING_NETWORK_PREFIX}{m.group(1)}" if m else None


def _pool_of(folder, kind):
    """Pool 1/2 for a share folder, kind 'gen' (Companion hosts) or
    'dolphin5' (Dolphin5 hosts); None if unknown."""
    ip = _folder_ip(folder)
    if not ip:
        return None
    try:
        if kind == "gen":
            hosts = {n: c.get("host") for n, c in get_companion_configs().items()}
        else:
            saved = get_dolphin5_configs()
            hosts = {n: (saved.get(n) or {}).get("host") or (config.DOLPHIN5_CONFIGS.get(n) or {}).get("host")
                     for n in (1, 2)}
    except Exception as e:
        log.warning(f"Pool lookup failed for {folder}: {e}")
        return None
    for n, host in hosts.items():
        if host == ip:
            return n
    return None


def _same_pool_ok(d5_pool, gen_pool):
    """True unless both pools are known and differ."""
    return d5_pool is None or gen_pool is None or d5_pool == gen_pool


# Latest sign that Companion and Dolphin5 pools are swapped relative to each
# other: a Dolphin5 file whose event+heat matched a race in the OTHER pool
# within the event window, so it was held in pending. Shown on the dashboard
# by /api/pool_mismatch. Junk files (wrong event) never set this.
pool_mismatch = {"last": None, "detail": None, "count": 0}


def _note_pool_mismatch(detail):
    pool_mismatch["last"] = datetime.now().isoformat(timespec="seconds")
    pool_mismatch["detail"] = detail
    pool_mismatch["count"] += 1
    log.warning(f"Pool mismatch: {detail}")


def _check_cross_pool(rows, event_number, heat_number, d5_pool, gen_pool_of, filename):
    """After a same-pool match failed: if one of the rows has this file's
    event+heat but is in the other pool, record a likely pool swap and
    return True (the file must then go to pending, NOT on to the time-only
    match, which would pick a race from what is really the other pool)."""
    if d5_pool is None or not event_number or not heat_number:
        return False
    for r in rows:
        gp = gen_pool_of(r)
        if gp is not None and gp != d5_pool and str(r["event_id"]) == str(event_number) \
                and str(r["heat"]) == str(heat_number):
            if str(event_number) == "999":
                return True  # warmup/test event reused by every pool: hold quietly, no banner
            _note_pool_mismatch(
                f"{filename} (Dolphin5 Pool {d5_pool}) has event {event_number} heat {heat_number}, "
                f"but that race came from GEN7 Pool {gp}. Companion and Dolphin5 pool settings "
                f"look swapped relative to each other -- file held in pending.")
            return True
    return False


def _gen_pool_cache():
    cache = {}
    def gen_pool_of(row):
        folder = row["cts_source_machine"]
        if folder not in cache:
            cache[folder] = _pool_of(folder, "gen")
        return cache[folder]
    return gen_pool_of


# Returned by _match_dolphin5_by_event_heat when the file belongs in pending
# (likely pool swap) and must not fall through to the time-only match.
_HOLD = "hold"


def _match_dolphin5_by_event_heat(meet_id, event_number, heat_number, file_time, fn, filename, xml_data):
    """
    Exact (event, heat) match from the XML file's own content -- never from
    dolphin5_control's "last commanded" state (explicit user decision: match
    info comes from the file; no import between the two modules).

    2026-12-12: limited to races within DOLPHIN5_EVENT_MATCH_WINDOW_SECONDS
    (so a finals file can't land on the prelims race with the same event and
    heat hours earlier) and to the Dolphin5 PC's own pool.
    """
    if not event_number or not heat_number:
        return None
    # Rows are fetched with this file's event+heat in the event window, so
    # "held" (a likely pool swap) is reported via _HOLD, see the caller.
    window = timedelta(seconds=config.DOLPHIN5_EVENT_MATCH_WINDOW_SECONDS)
    with get_conn() as conn:
        rows = conn.execute(
            """SELECT id, cts_file_time, cts_source_machine, event_id, heat FROM race_log
               WHERE dolphin5_race_num IS NULL AND meet_id=? AND event_id=? AND heat=?
                 AND cts_file_time BETWEEN ? AND ?
               ORDER BY ABS(julianday(cts_file_time) - julianday(?))""",
            (meet_id, event_number, heat_number, (file_time - window).isoformat(),
             (file_time + window).isoformat(), file_time.isoformat())
        ).fetchall()
    d5_pool = _pool_of(fn.get("machine_id"), "dolphin5")
    gen_pool_of = _gen_pool_cache()
    row = next((r for r in rows if _same_pool_ok(d5_pool, gen_pool_of(r))), None)
    if not row:
        if _check_cross_pool(rows, event_number, heat_number, d5_pool, gen_pool_of, filename):
            return _HOLD
        return None

    delta = abs((file_time - datetime.fromisoformat(row["cts_file_time"])).total_seconds())
    _write_dolphin5_match(row["id"], fn.get("dolphin_race_num"), file_time.isoformat(),
                          fn.get("machine_id"), filename, delta, xml_data)
    log.info(
        f"Dolphin5 XML exact event/heat match: event={event_number} heat={heat_number} "
        f"pool={d5_pool or '?'} -> race_log id={row['id']} (delta {delta:.1f}s)"
    )
    return row["id"]


# Dolphin5 device files known to land in the same watched folder as real
# race-result XMLs -- not race data, skipped rather than logged as an
# ingestion error. Compared case-insensitively.
_DOLPHIN5_NON_RACE_FILENAMES = {"currentsettings.xml"}


def ingest_dolphin5_file(filepath, machine_id_hint=None):
    """
    Full Dolphin5 XML ingestion pipeline.

    Structured as ingest_dolphin_file's parallel, with one extra tier tried
    first: an exact (event, heat) match sourced only from the XML file's own
    content (_match_dolphin5_by_event_heat) before falling back to the
    existing time-window correlation shared with .do3/.gen.

    machine_id_hint: Dolphin5 writes directly to the network share with no
    client.py relay step, so its filenames never carry an embedded machine
    ID the way .do3's client.py-relayed names do. watchdog_monitor.py
    derives this instead from the file's parent subfolder (each physical
    Dolphin5 unit gets its own machine-named subfolder under WATCH_DIR —
    see _folder_machine_id) and passes it through here purely for the
    dolphin_source_machine diagnostic column. Only used when the filename
    itself didn't already parse one.
    """
    filename = os.path.basename(filepath)

    if filename.lower() in _DOLPHIN5_NON_RACE_FILENAMES:
        # Dolphin5 also drops its own device files into the same folder as
        # real race XMLs -- confirmed live 2026-08-02 (CurrentSettings.xml).
        # Skipped, not an ingestion error. Point of interest for later:
        # CurrentSettings.xml is a real, already-observed source for
        # Dolphin5's LogXMLFiles/LogD03Files toggles (see the Dolphin5
        # integration plan) -- could eventually feed a checklist auto-check
        # instead of today's manual "GEN7 software settings configured"
        # item, if parsing its schema turns out worthwhile.
        msg = "Skipped: not a race-result file (Dolphin5 device file)"
        _log_ingestion(filename, "dolphin5", machine_id_hint, None, "skipped", msg)
        return {"status": "skipped", "message": msg}

    _backup_raw_file(filepath, "dolphin5")
    fn = parse_dolphin5_xml_filename(filename)
    if not fn.get("machine_id") and machine_id_hint:
        fn["machine_id"] = machine_id_hint

    if fn["dolphin_race_num"] is None:
        msg = "Could not extract race number"
        _log_ingestion(filename, "dolphin5", fn.get("machine_id"), fn.get("file_time"), "error", msg)
        return {"status": "error", "message": msg}

    xml_data = parse_dolphin5_xml_file(filepath)
    if xml_data is None:
        msg = "Failed to parse Dolphin5 XML file — check log for details"
        _log_ingestion(filename, "dolphin5", fn.get("machine_id"), fn.get("file_time"), "error", msg)
        return {"status": "error", "message": msg}

    if fn.get("heat_number") and xml_data.get("heat_number") and fn["heat_number"] != xml_data["heat_number"]:
        log.warning(
            f"Dolphin5 XML filename/content heat mismatch in {filename}: "
            f"filename={fn['heat_number']} content={xml_data['heat_number']}"
        )

    heat_number = xml_data.get("heat_number") or fn.get("heat_number")
    # Content time is more precise than the filename's minute-granularity;
    # fall back to the client.py relay timestamp only if content time is missing.
    file_time = xml_data.get("precise_time") or fn.get("file_time")

    if not file_time:
        msg = "Could not determine a race time from filename or content"
        _log_ingestion(filename, "dolphin5", fn.get("machine_id"), None, "error", msg)
        return {"status": "error", "message": msg}

    matched_id = None
    active = get_active_meet()
    if active:
        matched_id = _match_dolphin5_by_event_heat(
            active["meet_id"], xml_data.get("event_number"), heat_number,
            file_time, fn, filename, xml_data
        )

    if matched_id == _HOLD:
        matched_id = None
    elif not matched_id:
        matched_id = _match_dolphin5_to_cts(
            fn["dolphin_race_num"], fn.get("machine_id"), file_time, filename, xml_data
        )

    if matched_id:
        _log_ingestion(filename, "dolphin5", fn.get("machine_id"), file_time, "matched")
        return {"status": "matched", "race_log_id": matched_id}
    else:
        fn_for_pending = dict(fn)
        fn_for_pending["file_time"] = file_time
        fn_for_pending["dolphin_dataset"] = int(fn["meet_num"]) if fn.get("meet_num") else None
        # Only the watch-times subset is JSON-safe for pending_dolphin's raw_data
        # blob (_add_pending_dolphin serializes the whole dict) -- xml_data also
        # carries a datetime (precise_time), which json.dumps can't handle.
        watch_only = {"watch_a": xml_data["watch_a"], "watch_b": xml_data["watch_b"], "watch_c": xml_data["watch_c"]}
        _add_pending_dolphin(fn_for_pending, filename, watch_only, source_format="dolphin5_xml")
        _log_ingestion(filename, "dolphin5", fn.get("machine_id"), file_time, "pending", "No CTS match found")
        return {"status": "pending", "message": "Saved to pending"}


def _link_quietly(meet_id):
    """Link a newly written race to its schedule row; never breaks ingestion."""
    try:
        link_races(meet_id)
    except Exception as e:
        log.warning(f"Race linking failed: {e}")


def ingest_gen_file(filepath, machine_id_hint=None):
    """
    Full Gen7 native .gen ingestion pipeline.

    Unlike .oxps/.do3, .gen files are written directly into the watch folder
    by Gen7 itself (documented "Meet Management File Export" feature) — there
    is no client.py relay step, so no embedded machine id and no filename
    timestamp. file_time is taken from the file's own OS write time instead.

    A 'gen' sourced race takes priority over any 'cts' (.oxps) race for the
    same event/heat in the dashboard join (see get_race_dashboard) — both
    watchers stay live in parallel during the .oxps -> .gen transition.
    """
    filename = os.path.basename(filepath)
    _backup_raw_file(filepath, "gen")
    fn = parse_gen_filename(filename)
    gen_data = parse_gen_file(filepath)

    if gen_data is None:
        msg = "Failed to parse .gen file — check log for details"
        _log_ingestion(filename, "gen", None, None, "error", msg)
        return {"status": "error", "message": msg}

    if fn.get("event_id") and fn.get("event_id") != gen_data.get("event_id"):
        log.warning(
            f".gen filename/header event mismatch in {filename}: "
            f"filename={fn.get('event_id')} header={gen_data.get('event_id')}"
        )
    if fn.get("heat") and fn.get("heat") != gen_data.get("heat"):
        log.warning(
            f".gen filename/header heat mismatch in {filename}: "
            f"filename={fn.get('heat')} header={gen_data.get('heat')}"
        )

    try:
        file_time = datetime.fromtimestamp(os.path.getmtime(filepath))
    except OSError:
        file_time = datetime.now()

    race_num = fn.get("race_num")

    active = get_active_meet()
    if not active:
        _add_pending_gen(gen_data, race_num, file_time, filename)
        _log_ingestion(filename, "gen", None, file_time, "pending", "No active meet")
        return {"status": "pending", "message": "No active meet"}

    race_id = _write_race_log_from_gen(gen_data, race_num, file_time, active["meet_id"], filename,
                                       source_machine=machine_id_hint)
    import heat_selfcheck   # log-only check of the Streamline letter rule
    heat_selfcheck.check_gen(gen_data.get("event_id"), gen_data.get("heat"), gen_data.get("round"))
    try:
        import heat_resolve_log   # step 5, log only: remember this pool's round
        heat_resolve_log.note_gen(_pool_of(machine_id_hint, "gen"), gen_data.get("round"))
    except Exception:
        pass
    _link_quietly(active["meet_id"])
    matched = _attempt_dolphin_correlation(race_id, file_time)
    _attempt_dolphin5_correlation(race_id, file_time, machine_id_hint,
                                  gen_data.get("event_id"), gen_data.get("heat"))
    status = "matched" if matched else "pending"
    _log_ingestion(filename, "gen", None, file_time, status)
    return {"status": status, "race_log_id": race_id, "dolphin_matched": matched}


# ===========================================================================
# SCHEDULE APPROVAL WORKFLOW
# ===========================================================================

# Holds a pending schedule file waiting for operator approval
_pending_schedule = {}
_pending_schedule_lock = threading.Lock()


def queue_schedule_for_approval(filepath):
    """
    Called by the watchdog when a CSV lands in SCHEDULE_DIR.
    Stores the pending file info and waits for operator approval via the dashboard.
    """
    info = _extract_meet_info_from_csv(filepath)
    try:
        file_mtime = os.path.getmtime(filepath)
    except OSError:
        file_mtime = None
    with _pending_schedule_lock:
        _pending_schedule.clear()
        _pending_schedule.update({
            "filepath":    filepath,
            "filename":    os.path.basename(filepath),
            "meet_name":   info["meet_name"],
            "meet_date":   info["meet_date"],
            "session":     info["session"],
            "file_mtime":  file_mtime,
            "detected_at": datetime.now().isoformat(),
        })
    log.info(f"Schedule queued for approval: {os.path.basename(filepath)} ({info['meet_name']})")


def get_pending_schedule():
    """Return the pending schedule info dict, or None."""
    with _pending_schedule_lock:
        return dict(_pending_schedule) if _pending_schedule else None


def dismiss_pending_schedule():
    """Clear the pending schedule without importing."""
    with _pending_schedule_lock:
        _pending_schedule.clear()


# Holds an event->session map from a Session Report that arrived before any
# active meet existed to apply it against (e.g. dropped before the matching
# Meet Program was approved). Applied automatically the next time a schedule
# is approved. Session Reports arriving after an active meet already exists
# are applied immediately instead — see ingest_session_report().
_pending_session_map = {}
_pending_session_map_lock = threading.Lock()

# The last Session Report applied to an active meet. "New meet" wipes the
# schedule (and its Session Report entries), so it re-applies this one when
# the meet name still matches -- MM only re-exports the report when asked.
_last_session_report = {}

# Holds the outcome of the most recent Session Report ingestion, for display
# in a notification modal (auto-applied already — this is FYI, not a gate).
# Cleared when the operator dismisses it via the dashboard.
_session_report_notice = {}
_session_report_notice_lock = threading.Lock()


def _set_session_report_notice(filename, file_mtime, status, meet_name=None, result=None, message=None):
    with _session_report_notice_lock:
        _session_report_notice.clear()
        _session_report_notice.update({
            "filename":         filename,
            "file_mtime":       file_mtime,
            "status":           status,
            "meet_name":        meet_name,
            "rows_updated":     (result or {}).get("rows_updated"),
            "unmatched_events": (result or {}).get("unmatched_events"),
            "rows_created":     (result or {}).get("rows_created"),
            "entries":          (result or {}).get("entries"),
            "flags":            (result or {}).get("flags") or [],
            "message":          message,
            "detected_at":      datetime.now().isoformat(),
        })


def get_session_report_notice():
    """Return the most recent Session Report ingestion outcome, or None."""
    with _session_report_notice_lock:
        return dict(_session_report_notice) if _session_report_notice else None


def dismiss_session_report_notice():
    with _session_report_notice_lock:
        _session_report_notice.clear()


def _parse_session_report(filepath):
    """
    Parse a Session Report CSV into a list of entries, one per event + round,
    in file order: {session, session_order, day, round, event_id, event_name,
    heats, first_heat, starts_at}.
    A P/F meet lists an event twice (prelims session + finals session), a
    split final twice too (Finals-S in the prelims session, Finals-2 in the
    finals session); first_heat numbers a round's heats across its parts the
    way the Meet Program does (Finals-S heats 1-3, Finals-2 heats 4-5).
    "starts_at" is the entry's first heat (no per-heat times in this report).
    """
    entries = []
    current_session = None
    session_order = {}
    next_heat = {}   # (event, class) -> next heat number
    with open(filepath, newline="", encoding="utf-8-sig", errors="replace") as f:
        for row in csv.reader(f):
            while len(row) <= max(config.MM_COL_SR_SESSION_LABEL, config.MM_COL_SR_EVENT_NUM,
                                   config.MM_COL_SR_EVENT_NAME, config.MM_COL_SR_STARTS_AT,
                                   config.MM_COL_SR_ROUND, config.MM_COL_SR_HEATS,
                                   config.MM_COL_SR_DAY_INFO):
                row.append("")

            m = re.match(r"Session:\s*(.*)", row[config.MM_COL_SR_SESSION_LABEL].strip(), re.IGNORECASE)
            if m:
                current_session = m.group(1).strip()
                session_order.setdefault(current_session, len(session_order) + 1)

            event_num  = row[config.MM_COL_SR_EVENT_NUM].strip()
            event_name = row[config.MM_COL_SR_EVENT_NAME].strip()
            if not (event_num.isdigit() and event_name and current_session):
                continue
            rnd = row[config.MM_COL_SR_ROUND].strip() or "Finals"
            try:
                heats = int(row[config.MM_COL_SR_HEATS].strip())
            except ValueError:
                heats = 0
            dm = re.search(r"Day of Meet:\s*(\d+)", row[config.MM_COL_SR_DAY_INFO], re.IGNORECASE)
            k = (event_num, _round_class(rnd))
            first = next_heat.get(k, 1)
            next_heat[k] = first + heats
            starts_at_raw = row[config.MM_COL_SR_STARTS_AT].strip()
            entries.append({
                "session": current_session,
                "session_order": session_order[current_session],
                "day": int(dm.group(1)) if dm else None,
                "round": rnd,
                "event_id": event_num,
                "event_name": event_name,
                "heats": heats,
                "first_heat": first,
                "starts_at": _parse_time_to_24h(starts_at_raw) if starts_at_raw else None,
            })
    return entries


def _parse_session_report_breaks(filepath):
    """Break rows from a Session Report: blank event number, name like
    "  Break: 10 Minutes:". Each becomes a break after the event listed just
    before it. Returns [{"after_event_id", "minutes", "label", "session"}]."""
    breaks = []
    current_session = None
    prev_event = None
    with open(filepath, newline="", encoding="utf-8-sig", errors="replace") as f:
        for row in csv.reader(f):
            while len(row) <= max(config.MM_COL_SR_SESSION_LABEL, config.MM_COL_SR_EVENT_NUM,
                                   config.MM_COL_SR_EVENT_NAME):
                row.append("")
            m = re.match(r"Session:\s*(.*)", row[config.MM_COL_SR_SESSION_LABEL].strip(), re.IGNORECASE)
            if m:
                current_session = m.group(1).strip()
            event_num = row[config.MM_COL_SR_EVENT_NUM].strip()
            name = row[config.MM_COL_SR_EVENT_NAME].strip()
            if event_num.isdigit():
                prev_event = event_num
                continue
            bm = re.match(r"Break:\s*(\d+)\s*Min", name, re.IGNORECASE)
            if bm and prev_event:
                breaks.append({"after_event_id": prev_event, "minutes": int(bm.group(1)),
                               "label": None, "session": current_session})
    return breaks


def _apply_session_map(entries, meet_id, filename, breaks=None):
    """Store the Session Report's entries for the meet (replacing the last
    report's) and rebuild the schedule from them: rows are created for every
    heat it lists, moved to its sessions, and flagged where the Meet Program
    disagrees (see reconcile_schedule). Overrides, hidden heats and race
    links stay on their rows."""
    with get_write_conn() as conn:
        before = conn.execute("SELECT COUNT(*) FROM schedule WHERE meet_id=?", (meet_id,)).fetchone()[0]
        conn.execute("DELETE FROM session_report_entries WHERE meet_id=?", (meet_id,))
        seen = set()
        for e in entries:
            pk = (e["session"], e["event_id"], e["round"])
            if pk in seen:
                continue
            seen.add(pk)
            conn.execute(
                """INSERT INTO session_report_entries
                   (meet_id, session, session_order, day, round, event_id, event_name,
                    heats, first_heat, starts_at) VALUES (?,?,?,?,?,?,?,?,?,?)""",
                (meet_id, e["session"], e["session_order"], e["day"], e["round"], e["event_id"],
                 e["event_name"], e["heats"], e["first_heat"], e["starts_at"]))
            # Backup copy of the event name (the meet program's stays primary).
            conn.execute(
                """INSERT INTO session_report_events (meet_id, event_id, event_name, session, imported_at)
                   VALUES (?,?,?,?,datetime('now'))
                   ON CONFLICT(meet_id, event_id) DO UPDATE SET
                     event_name=excluded.event_name, session=excluded.session,
                     imported_at=excluded.imported_at""",
                (meet_id, e["event_id"], e["event_name"], e["session"]))

    flags = reconcile_schedule(meet_id)

    if breaks is not None:
        from database import replace_session_report_breaks
        replace_session_report_breaks(meet_id, breaks)

    with get_conn() as conn:
        after = conn.execute("SELECT COUNT(*) FROM schedule WHERE meet_id=?", (meet_id,)).fetchone()[0]
    log.info(f"Session report {filename}: {len(entries)} event/round entries, "
             f"{after - before} row(s) created, {len(flags)} flag(s), meet={meet_id}")
    try:
        link_races(meet_id)   # session report start times feed the time rule
    except Exception as e:
        log.warning(f"Race linking after session report failed: {e}")
    return {"entries": len(entries), "rows_created": after - before, "rows_updated": after,
            "unmatched_events": [], "flags": flags,
            "breaks": len(breaks) if breaks is not None else None}


def _meet_names_conflict(name_a, name_b):
    """True only if both names are known and clearly different — never
    blocks on a missing/unknown name, only on an actual disagreement."""
    return bool(name_a) and bool(name_b) and name_a.strip().lower() != name_b.strip().lower()


def apply_pending_session_map(meet_id, meet_name):
    """Called right after a schedule is approved/imported, to catch up on a
    Session Report that arrived before there was an active meet to apply it to.
    Refuses to apply if the pending report's own meet name doesn't match the
    meet that was just approved — see the mismatched-files discussion."""
    global _pending_session_map
    with _pending_session_map_lock:
        if not _pending_session_map:
            return None
        pending = dict(_pending_session_map)
        _pending_session_map = {}

    if _meet_names_conflict(pending.get("meet_name"), meet_name):
        msg = f"Meet name mismatch: {pending.get('meet_name')!r} vs {meet_name!r}"
        log.warning(f"Session report {pending['filename']} discarded: {msg}")
        _log_ingestion(pending["filename"], "session_report", None, None, "error", msg)
        _set_session_report_notice(pending["filename"], pending.get("file_mtime"), "meet_mismatch",
                                    meet_name=pending.get("meet_name"), message=msg)
        return {"status": "meet_mismatch"}

    result = _apply_session_map(pending["event_sessions"], meet_id, pending["filename"],
                                breaks=pending.get("breaks"))
    _set_session_report_notice(pending["filename"], pending.get("file_mtime"), "applied",
                                meet_name=meet_name, result=result)
    return result


def ingest_session_report(filepath):
    """
    Full Session Report ingestion. Runs alongside the Meet Program's own
    schedule import (see queue_schedule_for_approval / approve_schedule) —
    never touches the Meet Program's own projected_start/override_start,
    only backfills schedule.session (every heat) and schedule.session_report_start
    (heat 1 only, since the Session Report has no per-heat breakdown) per event.
    """
    global _pending_session_map
    filename = os.path.basename(filepath)
    try:
        file_mtime = os.path.getmtime(filepath)
    except OSError:
        file_mtime = None
    _backup_raw_file(filepath, "session_report")

    try:
        event_sessions = _parse_session_report(filepath)
        sr_breaks = _parse_session_report_breaks(filepath)
    except Exception as e:
        msg = f"File read error: {e}"
        _log_ingestion(filename, "session_report", None, None, "error", msg)
        _set_session_report_notice(filename, file_mtime, "error", message=msg)
        return {"status": "error", "message": msg}

    if not event_sessions:
        msg = "No valid event/session data found."
        _log_ingestion(filename, "session_report", None, None, "error", msg)
        _set_session_report_notice(filename, file_mtime, "error", message=msg)
        return {"status": "error", "message": msg}

    report_meet_name = _extract_meet_info_from_csv(filepath).get("meet_name")

    active = get_active_meet()
    if not active:
        with _pending_session_map_lock:
            _pending_session_map.clear()
            _pending_session_map.update({
                "filename": filename, "event_sessions": event_sessions, "breaks": sr_breaks,
                "meet_name": report_meet_name, "file_mtime": file_mtime,
            })
        _log_ingestion(filename, "session_report", None, None, "pending", "No active meet")
        _set_session_report_notice(filename, file_mtime, "pending", meet_name=report_meet_name)
        log.info(f"Session report queued (no active meet yet): {filename}")
        return {"status": "pending", "message": "No active meet"}

    if _meet_names_conflict(report_meet_name, active["meet_name"]):
        msg = f"Meet name mismatch: report={report_meet_name!r} active meet={active['meet_name']!r}"
        log.warning(f"Session report {filename} rejected: {msg}")
        _log_ingestion(filename, "session_report", None, None, "error", msg)
        _set_session_report_notice(filename, file_mtime, "meet_mismatch",
                                    meet_name=report_meet_name, message=msg)
        return {"status": "meet_mismatch", "message": msg}

    result = _apply_session_map(event_sessions, active["meet_id"], filename, breaks=sr_breaks)
    _last_session_report.clear()
    _last_session_report.update({
        "filename": filename, "event_sessions": event_sessions, "breaks": sr_breaks,
        "meet_name": report_meet_name, "file_mtime": file_mtime,
    })
    _log_ingestion(filename, "session_report", None, None, "applied",
                    f"{result['entries']} entries, {result['rows_created']} created, "
                    f"{len(result['flags'])} flag(s)")
    _set_session_report_notice(filename, file_mtime, "applied",
                                meet_name=active["meet_name"], result=result)
    return {"status": "applied", "meet_id": active["meet_id"], **result}


def approve_schedule(mode="update", scrub_races=None, append=None):
    """
    Called when the operator approves a pending Meet Program via the dashboard.

    mode="new"    -> New meet: wipe races + schedule, create the meet, import.
    mode="update" -> Update: merge into the active meet in place (times and
                     labels refreshed, new heats added, races, overrides and
                     hidden heats kept). With no active meet, acts like New meet.
    Old callers: scrub_races=True -> new; scrub_races=False / append -> update.
    """
    if scrub_races is True:
        mode = "new"
    elif scrub_races is False or append:
        mode = "update"

    with _pending_schedule_lock:
        if not _pending_schedule:
            return {"status": "error", "message": "No pending schedule"}
        pending = dict(_pending_schedule)

    filepath  = pending["filepath"]
    meet_name = pending["meet_name"] or "Unknown Meet"
    meet_date = pending["meet_date"]
    active = get_active_meet()
    # Step 5 (log-only) per-pool memory belongs to the old schedule: forget it.
    # Meets on the same day share a meet_id, so it can't tell them apart itself.
    try:
        import heat_resolve_log
        heat_resolve_log.reset()
    except Exception:
        pass

    # Pre-action exports — always, before any changes
    if active:
        log.info("Pre-import: exporting race log CSV...")
        export_race_log_csv(active["meet_id"])
        log.info("Pre-import: taking DB snapshot...")
        snapshot_db("pre_import")
    _backup_raw_file(filepath, "schedule")

    if mode == "update" and active:
        meet_id = active["meet_id"]
        with get_conn() as conn:
            before = conn.execute("SELECT COALESCE(MAX(id), 0) FROM schedule").fetchone()[0]
        result = import_schedule(filepath, meet_id)
        with get_conn() as conn:
            result["new_schedule_ids"] = [r[0] for r in conn.execute(
                "SELECT id FROM schedule WHERE meet_id=? AND id>? ORDER BY heat_order",
                (meet_id, before))]
        with _pending_schedule_lock:
            _pending_schedule.clear()
        apply_pending_session_map(meet_id, active["meet_name"])
        log.info(f"Schedule updated: meet={meet_id}")
        return {"status": "updated", "meet_id": meet_id, **result}

    meet_id = meet_date or datetime.now().strftime("%Y-%m-%d")
    wipe_database()
    create_meet(meet_id, meet_name, meet_date, set_active=True)
    result = import_schedule(filepath, meet_id)

    with _pending_schedule_lock:
        _pending_schedule.clear()
    sr = apply_pending_session_map(meet_id, pending["meet_name"])
    if sr is None and _last_session_report.get("meet_name") and pending["meet_name"] and not _meet_names_conflict(
            _last_session_report.get("meet_name"), pending["meet_name"]):
        last = dict(_last_session_report)
        sr = _apply_session_map(last["event_sessions"], meet_id, last["filename"], breaks=last.get("breaks"))
        log.info(f"New meet: re-applied last Session Report {last['filename']}")
    if sr and sr.get("flags") is not None:
        result["flags"] = sr["flags"]

    log.info(f"Schedule imported as new meet: meet={meet_id} meet_name={meet_name}")
    return {"status": "imported", "meet_id": meet_id, "scrubbed": True, **result}


def ingest_schedule_file(filepath, meet_id=None, session_override=None):
    """
    Called by watchdog for CSV files in SCHEDULE_DIR.
    Queues the file for operator approval via the dashboard modal.
    Direct import (bypassing modal) still available via meet_id parameter.
    """
    filename = os.path.basename(filepath)
    if meet_id:
        _backup_raw_file(filepath, "schedule")
        try:
            result = import_schedule(filepath, meet_id, session_override)
            return {"status": "imported", "meet_id": meet_id, **result}
        except Exception as e:
            _log_ingestion(filename, "schedule", None, None, "error", str(e))
            raise

    try:
        queue_schedule_for_approval(filepath)
        _log_ingestion(filename, "schedule", None, None, "queued")
        return {"status": "pending_approval", "filename": filename}
    except Exception as e:
        _log_ingestion(filename, "schedule", None, None, "error", str(e))
        raise


# ===========================================================================
# CORRELATION HELPERS
# ===========================================================================

def _write_race_log_from_cts(cts_data, fn, meet_id, filename):
    ft = fn["file_time"].isoformat() if fn["file_time"] else None
    active_lanes_str = ",".join(str(l) for l in cts_data.get("active_lanes") or [])
    off_times_str = json.dumps(cts_data.get("off_times") or [])
    with get_write_conn() as conn:
        cur = conn.execute(
            """INSERT INTO race_log
               (meet_id,event_id,heat,cts_race_num,cts_start_time,
                cts_file_time,cts_source_machine,cts_filename,
                active_lanes,missing_lanes,off_times,button_a_times,button_b_times)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (meet_id, cts_data.get("event_id"), cts_data.get("heat"),
             cts_data.get("cts_race_num"), cts_data.get("cts_start_time"),
             ft, fn.get("machine_id"), filename,
             active_lanes_str,
             cts_data.get("missing_lanes_str", ""),
             off_times_str,
             json.dumps(cts_data.get("button_a_times") or []),
             json.dumps(cts_data.get("button_b_times") or []))
        )
        return cur.lastrowid


def _add_pending_cts(cts_data, fn, filename):
    ft = fn["file_time"].isoformat() if fn["file_time"] else None
    with get_write_conn() as conn:
        conn.execute(
            """INSERT INTO pending_cts
               (cts_race_num,event_id,heat,cts_start_time,file_time,source_machine,filename,raw_data)
               VALUES (?,?,?,?,?,?,?,?)""",
            (cts_data.get("cts_race_num"), cts_data.get("event_id"), cts_data.get("heat"),
             cts_data.get("cts_start_time"), ft, fn.get("machine_id"), filename, json.dumps(cts_data))
        )


def _estimate_gen_start_time(gen_data, file_time):
    """
    .gen files carry no embedded wall-clock start time (unlike .oxps's printed
    "Start Time:"). Approximate one: Gen7 writes the file the moment the race
    is saved and the timer reset (per the vendor manual), so working backwards
    from that file time by the slowest recorded final time gives an estimate
    of when the race actually started. Returns "HH:MM" or None if no lane has
    a recorded final time to work back from.
    """
    if not file_time:
        return None
    final_times = []
    for t in gen_data.get("off_times") or []:
        if not t:
            continue
        try:
            final_times.append(float(t))
        except ValueError:
            continue
    if not final_times:
        return None
    start_dt = file_time - timedelta(seconds=max(final_times))
    return start_dt.strftime("%H:%M")


def _write_race_log_from_gen(gen_data, race_num, file_time, meet_id, filename, source_machine=None):
    ft = file_time.isoformat() if file_time else None
    active_lanes_str = ",".join(str(l) for l in gen_data.get("active_lanes") or [])
    cts_start_time = _estimate_gen_start_time(gen_data, file_time)
    with get_write_conn() as conn:
        cur = conn.execute(
            """INSERT INTO race_log
               (meet_id,event_id,heat,source,round,cts_race_num,cts_start_time,
                cts_file_time,cts_filename,cts_source_machine,
                active_lanes,missing_lanes,off_times,button_a_times,button_b_times)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (meet_id, gen_data.get("event_id"), gen_data.get("heat"), "gen", gen_data.get("round"),
             race_num, cts_start_time,
             ft, filename, source_machine,
             active_lanes_str,
             gen_data.get("missing_lanes_str", ""),
             json.dumps(gen_data.get("off_times") or []),
             json.dumps(gen_data.get("button_a_times") or []),
             json.dumps(gen_data.get("button_b_times") or []))
        )
        return cur.lastrowid


def _add_pending_gen(gen_data, race_num, file_time, filename):
    ft = file_time.isoformat() if file_time else None
    cts_start_time = _estimate_gen_start_time(gen_data, file_time)
    with get_write_conn() as conn:
        conn.execute(
            """INSERT INTO pending_cts
               (source,cts_race_num,event_id,heat,cts_start_time,file_time,source_machine,filename,raw_data)
               VALUES (?,?,?,?,?,?,?,?,?)""",
            ("gen", race_num, gen_data.get("event_id"), gen_data.get("heat"),
             cts_start_time, ft, None, filename, json.dumps(gen_data))
        )


def _add_pending_dolphin(fn, filename, dolphin_data=None, source_format="do3"):
    ft = fn["file_time"].isoformat() if fn["file_time"] else None
    raw = json.dumps(dolphin_data) if dolphin_data else None
    with get_write_conn() as conn:
        conn.execute(
            "INSERT INTO pending_dolphin (dolphin_race_num,dolphin_dataset,file_time,source_machine,filename,raw_data,dolphin_source_format) VALUES (?,?,?,?,?,?,?)",
            (fn["dolphin_race_num"], fn.get("dolphin_dataset"), ft, fn.get("machine_id"), filename, raw, source_format)
        )


def _match_dolphin_to_cts(dolphin_race_num, dolphin_dataset, machine_id, file_time, filename, dolphin_data=None, source_format="do3"):
    """Find closest unmatched CTS race_log entry within the time window."""
    window = timedelta(seconds=config.DOLPHIN_MATCH_WINDOW_SECONDS)
    low  = (file_time - window).isoformat()
    high = (file_time + window).isoformat()

    with get_conn() as conn:
        row = conn.execute(
            """SELECT id, cts_file_time FROM race_log
               WHERE matched=0 AND cts_file_time BETWEEN ? AND ?
               ORDER BY ABS(julianday(cts_file_time)-julianday(?)) LIMIT 1""",
            (low, high, file_time.isoformat())
        ).fetchone()

    if not row:
        return None

    delta = abs((file_time - datetime.fromisoformat(row["cts_file_time"])).total_seconds())
    ft = file_time.isoformat()
    wa = json.dumps(dolphin_data["watch_a"]) if dolphin_data else None
    wb = json.dumps(dolphin_data["watch_b"]) if dolphin_data else None
    wc = json.dumps(dolphin_data["watch_c"]) if dolphin_data else None

    with get_write_conn() as conn:
        conn.execute(
            """UPDATE race_log SET dolphin_race_num=?,dolphin_dataset=?,dolphin_file_time=?,
               dolphin_source_machine=?,dolphin_filename=?,match_delta_sec=?,matched=1,
               dolphin_watch_a=?,dolphin_watch_b=?,dolphin_watch_c=?,dolphin_source_format=?
               WHERE id=?""",
            (dolphin_race_num, dolphin_dataset, ft, machine_id, filename, delta,
             wa, wb, wc, source_format, row["id"])
        )
    log.info(f"Dolphin #{dolphin_race_num} (dataset={dolphin_dataset}) matched to race_log id={row['id']} (delta {delta:.1f}s)")
    return row["id"]


def _attempt_dolphin_correlation(race_log_id, cts_file_time):
    """After CTS arrives, check pending_dolphin for a waiting match."""
    if not cts_file_time:
        return False

    window = timedelta(seconds=config.DOLPHIN_MATCH_WINDOW_SECONDS)
    low  = (cts_file_time - window).isoformat()
    high = (cts_file_time + window).isoformat()

    with get_conn() as conn:
        pending = conn.execute(
            """SELECT * FROM pending_dolphin
               WHERE file_time BETWEEN ? AND ? AND dolphin_source_format != 'dolphin5_xml'
               ORDER BY ABS(julianday(file_time)-julianday(?)) LIMIT 1""",
            (low, high, cts_file_time.isoformat())
        ).fetchone()

    if not pending:
        return False

    delta = abs((cts_file_time - datetime.fromisoformat(pending["file_time"])).total_seconds())

    raw = pending["raw_data"] if "raw_data" in pending.keys() else None
    dolphin_data = json.loads(raw) if raw else None
    wa = json.dumps(dolphin_data["watch_a"]) if dolphin_data else None
    wb = json.dumps(dolphin_data["watch_b"]) if dolphin_data else None
    wc = json.dumps(dolphin_data["watch_c"]) if dolphin_data else None
    source_format = pending["dolphin_source_format"] if "dolphin_source_format" in pending.keys() else "do3"

    with get_write_conn() as conn:
        conn.execute(
            """UPDATE race_log SET dolphin_race_num=?,dolphin_dataset=?,dolphin_file_time=?,
               dolphin_source_machine=?,dolphin_filename=?,match_delta_sec=?,matched=1,
               dolphin_watch_a=?,dolphin_watch_b=?,dolphin_watch_c=?,dolphin_source_format=?
               WHERE id=?""",
            (pending["dolphin_race_num"], pending["dolphin_dataset"], pending["file_time"],
             pending["source_machine"], pending["filename"], delta,
             wa, wb, wc, source_format, race_log_id)
        )
        conn.execute("DELETE FROM pending_dolphin WHERE id=?", (pending["id"],))

    log.info(f"Retroactive match: pending Dolphin #{pending['dolphin_race_num']} -> race_log id={race_log_id} (delta {delta:.1f}s)")
    return True


def _write_dolphin5_match(race_log_id, race_num, file_time_iso, machine_id, filename, delta, watch_data):
    wa = json.dumps(watch_data["watch_a"]) if watch_data else None
    wb = json.dumps(watch_data["watch_b"]) if watch_data else None
    wc = json.dumps(watch_data["watch_c"]) if watch_data else None
    with get_write_conn() as conn:
        conn.execute(
            """UPDATE race_log SET dolphin5_race_num=?,dolphin5_file_time=?,
               dolphin5_source_machine=?,dolphin5_filename=?,dolphin5_match_delta_sec=?,
               dolphin5_watch_a=?,dolphin5_watch_b=?,dolphin5_watch_c=?
               WHERE id=?""",
            (race_num, file_time_iso, machine_id, filename, delta, wa, wb, wc, race_log_id)
        )


def _match_dolphin5_to_cts(race_num, machine_id, file_time, filename, xml_data):
    """Time-window match for Dolphin5 .xml into its own slot, independent of
    Dolphin4: the closest unmatched race in time from the same pool (any race
    if either pool is unknown)."""
    window = timedelta(seconds=config.DOLPHIN_MATCH_WINDOW_SECONDS)
    with get_conn() as conn:
        rows = conn.execute(
            """SELECT id, cts_file_time, cts_source_machine, event_id, heat FROM race_log
               WHERE dolphin5_race_num IS NULL AND cts_file_time BETWEEN ? AND ?
               ORDER BY ABS(julianday(cts_file_time)-julianday(?))""",
            ((file_time - window).isoformat(), (file_time + window).isoformat(), file_time.isoformat())
        ).fetchall()
    d5_pool = _pool_of(machine_id, "dolphin5")
    gen_pool_of = _gen_pool_cache()
    row = next((r for r in rows if _same_pool_ok(d5_pool, gen_pool_of(r))), None)
    if not row:
        if rows:
            log.info(f"Dolphin5 #{race_num} ({filename}): {len(rows)} race(s) in time window, "
                     f"all in the other pool -- held in pending")
        return None
    if d5_pool is None or gen_pool_of(row) is None:
        log.info(f"Dolphin5 #{race_num}: pool unknown ({machine_id} / {row['cts_source_machine']}), "
                 f"matched by time only")
    delta = abs((file_time - datetime.fromisoformat(row["cts_file_time"])).total_seconds())
    _write_dolphin5_match(row["id"], race_num, file_time.isoformat(), machine_id, filename, delta, xml_data)
    log.info(f"Dolphin5 #{race_num} matched to race_log id={row['id']} (delta {delta:.1f}s)")
    return row["id"]


def _attempt_dolphin5_correlation(race_log_id, cts_file_time, gen_folder=None, event_id=None, heat=None):
    """After a GEN7 race arrives, look in pending_dolphin for its Dolphin5
    .xml: same pool only (any pool if either is unknown). Prefers a file with
    this race's event+heat within the event window, else the closest in time
    within the normal window."""
    if not cts_file_time:
        return False
    ev_window = timedelta(seconds=config.DOLPHIN5_EVENT_MATCH_WINDOW_SECONDS)
    window = timedelta(seconds=config.DOLPHIN_MATCH_WINDOW_SECONDS)
    with get_conn() as conn:
        rows = conn.execute(
            """SELECT * FROM pending_dolphin
               WHERE file_time BETWEEN ? AND ? AND dolphin_source_format = 'dolphin5_xml'
               ORDER BY ABS(julianday(file_time)-julianday(?))""",
            ((cts_file_time - ev_window).isoformat(), (cts_file_time + ev_window).isoformat(),
             cts_file_time.isoformat())
        ).fetchall()
    if not rows:
        return False
    gen_pool = _pool_of(gen_folder, "gen")

    def labelled(p):
        f = parse_dolphin5_xml_filename(p["filename"])
        return (event_id and heat and str(f.get("event_number")) == str(event_id)
                and str(f.get("heat_number")) == str(heat))

    def near(p):
        return abs((cts_file_time - datetime.fromisoformat(p["file_time"])).total_seconds()) \
            <= window.total_seconds()

    same_pool = [p for p in rows if _same_pool_ok(_pool_of(p["source_machine"], "dolphin5"), gen_pool)]
    pending = (next((p for p in same_pool if labelled(p)), None)
               or next((p for p in same_pool if near(p)), None))
    if not pending:
        if gen_pool is not None:
            for p in rows:
                pp = _pool_of(p["source_machine"], "dolphin5")
                if pp is not None and pp != gen_pool and labelled(p):
                    if str(event_id) == "999":
                        break  # warmup/test event reused by every pool: no banner
                    _note_pool_mismatch(
                        f"GEN7 Pool {gen_pool} race event {event_id} heat {heat} has its Dolphin5 file "
                        f"{p['filename']} on Dolphin5 Pool {pp}. Companion and Dolphin5 pool settings "
                        f"look swapped relative to each other -- file left in pending.")
                    break
        return False
    delta = abs((cts_file_time - datetime.fromisoformat(pending["file_time"])).total_seconds())
    watch_data = json.loads(pending["raw_data"]) if pending["raw_data"] else None
    _write_dolphin5_match(race_log_id, pending["dolphin_race_num"], pending["file_time"],
                          pending["source_machine"], pending["filename"], delta, watch_data)
    with get_write_conn() as conn:
        conn.execute("DELETE FROM pending_dolphin WHERE id=?", (pending["id"],))
    log.info(f"Retroactive match: pending Dolphin5 #{pending['dolphin_race_num']} -> race_log id={race_log_id} "
             f"(delta {delta:.1f}s{', by event/heat' if labelled(pending) else ''})")
    return True
