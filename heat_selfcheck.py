"""
heat_selfcheck.py - quiet check of the Streamline letter rule.

During finals Streamline reports a heat as a letter, which counts back from
the event's last heat (A = last, B = second to last, ...; checked against
151 WinterFest heats, 2026-12-15). The dashboard turns the letter into a
heat with database.resolve_heat_row. This module checks that, race by race:

  - race clock 7 s (.119 Companion -> announce_refresh): note Streamline's
    letter for pool 1 and the heat the dashboard works out from it;
  - when that event's GEN7 .gen arrives: compare with the heat GEN7 swam.

One log line per lettered race: INFO when they agree, WARNING when they
don't (Logs page > "Warnings/errors only" shows the misses). Never raises,
never changes anything: log only.
"""

import logging
import re
import threading
import time

log = logging.getLogger("cts_tracker")

PENDING_MAX_SECONDS = 20 * 60   # a note older than this is dropped unchecked

_lock = threading.Lock()
_pending = {}   # event_id -> {"letter", "expected_heat", "count", "at"}


def note_race_clock(meet_id, pool, raw_heat, event_id):
    """Race clock: remember the letter and the heat the dashboard picks."""
    try:
        letter = str(raw_heat or "").strip().upper()
        if pool != 1 or not event_id or not re.fullmatch(r"[A-Z]", letter):
            return
        import database
        rows = database.get_race_dashboard(meet_id, include_hidden=True)
        row = database.resolve_heat_row(event_id, letter, rows)
        ev_rows = [r for r in rows if str(r.get("event_id")) == str(event_id)]
        count = len(ev_rows)
        finals = sum(1 for r in ev_rows if str(r.get("heat_type") or "").lower() != "prelims")
        with _lock:
            _pending[str(event_id)] = {"letter": letter, "count": count, "finals": finals, "at": time.time(),
                                       "expected_heat": str(row["heat"]) if row else None}
    except Exception as e:
        log.debug(f"Heat self-check note failed: {e}")


def check_gen(event_id, heat, round_code):
    """A .gen arrived: compare with the noted letter for that event."""
    try:
        if str(round_code or "").upper() != "F":
            return
        with _lock:
            p = _pending.pop(str(event_id), None)
        if not p or time.time() - p["at"] > PENDING_MAX_SECONDS:
            return
        heat = str(heat)
        if p["expected_heat"] == heat:
            log.info(f"Heat self-check OK: E{event_id} letter {p['letter']} -> heat {heat} "
                     f"({p['count']} heat(s) on the schedule), GEN7 swam heat {heat}")
        else:
            hint = (" -- no finals heats for this event on the schedule (finals program not loaded?)"
                    if not p.get("finals") else "")
            log.warning(f"Heat self-check MISMATCH: E{event_id} letter {p['letter']} -> dashboard heat "
                        f"{p['expected_heat']} ({p['count']} heat(s) on the schedule), "
                        f"but GEN7 swam heat {heat}{hint}")
    except Exception as e:
        log.debug(f"Heat self-check failed: {e}")
