"""
heat_resolve_log.py - step 5 of the session-report-first rebuild, LOG ONLY.

Companion/Streamline posts (event, heat) with no round. When an event has
the same heat number in more than one round/session (prelims + finals, split
timed finals), database.resolve_heat_row picks the row closest in time. This
module works out what the step-5 rules would pick instead, per pool:

  1. letter heat (A/B/C) -> the event's FINALS rows, counting back (A = last)
  2. the round of that pool's latest GEN7 .gen (if within GEN_ROUND_MAX_AGE)
  3. the pool's current session (the session of its last resolved heat)
  4. today's Day of Meet (dates from the meet title, e.g. "... - 12/10/2026 to
     12/13/2026"; day N = first date + N-1)
  5. closest Session Report time (Meet Program time only as a fallback)

and logs one line per new (pool, event, heat): INFO "AGREE", WARNING
"DISAGREE". It never changes the dashboard, Companion, Dolphin5 or the
announcer, and never raises. Decided 2026-12-19 (user): log for a meet or
two, then decide whether the rules take over.
"""

import logging
import re
import threading
import time
from datetime import date, datetime

log = logging.getLogger("cts_tracker")

GEN_ROUND_MAX_AGE = 60 * 60     # seconds a pool's last .gen round stays usable
SESSION_MAX_AGE = 60 * 60       # seconds a pool's remembered session stays usable

_lock = threading.Lock()
_gen_round = {}      # pool -> ("P"|"F", time)
_pool_session = {}   # pool -> (session, time) of the pool's last DECIDED heat (new rules)
_last_key = {}       # pool -> (meet_id, event, heat) last logged


def reset():
    """A schedule was imported (New meet / Update): forget per-pool memory."""
    with _lock:
        _gen_round.clear()
        _pool_session.clear()
        _last_key.clear()


def note_gen(pool, round_code):
    """A GEN7 .gen arrived for this pool: remember its round (P/F)."""
    try:
        rc = str(round_code or "").strip().upper()[:1]
        if pool in (1, 2) and rc in ("P", "F"):
            with _lock:
                _gen_round[pool] = (rc, time.time())
    except Exception:
        pass


def meet_dates(meet_name):
    """(first_date, last_date) from a Meet Manager meet title, else None."""
    m = re.search(r"(\d{1,2}/\d{1,2}/\d{4})(?:\s+to\s+(\d{1,2}/\d{1,2}/\d{4}))?\s*$", meet_name or "")
    if not m:
        return None
    try:
        first = datetime.strptime(m.group(1), "%m/%d/%Y").date()
        last = datetime.strptime(m.group(2), "%m/%d/%Y").date() if m.group(2) else first
        return first, last
    except ValueError:
        return None


def _cls(row):
    return "P" if str(row.get("heat_type") or "").strip().lower().startswith("prelim") else "F"


def _minutes(t):
    try:
        h, m = str(t).split(":")[:2]
        return int(h) * 60 + int(m)
    except (ValueError, AttributeError):
        return None


def _label(row):
    if not row:
        return "none"
    t = row.get("session_report_start") or row.get("effective_start") or row.get("projected_start") or "--:--"
    return f"{_cls(row)} H{row.get('heat')} [{(row.get('session') or '').split('  ')[0].strip()}] {t}"


def pick(event_id, heat, rows, pool, session_day, today_day, now_min):
    """The step-5 choice: (row or None, list of rules that narrowed it)."""
    ev = [r for r in rows if str(r.get("event_id")) == str(event_id)]
    ev.sort(key=lambda r: r.get("heat_order") or 0)
    used = []
    h = str(heat).strip()
    if re.fullmatch(r"[A-Za-z]", h):
        finals = [r for r in ev if _cls(r) == "F"]
        idx = len(finals) - 1 - (ord(h.upper()) - ord("A"))
        used.append("letter")
        return (finals[idx] if 0 <= idx < len(finals) else None), used
    cands = [r for r in ev if str(r.get("heat")) == h]
    if len(cands) <= 1:
        return (cands[0] if cands else None), used

    def narrow(name, keep):
        nonlocal cands
        sub = [r for r in cands if keep(r)]
        if sub and len(sub) < len(cands):
            cands = sub
            used.append(name)

    with _lock:
        g = _gen_round.get(pool)
        s = _pool_session.get(pool)
    sess = s[0] if s and time.time() - s[1] <= SESSION_MAX_AGE else None
    if g and time.time() - g[1] <= GEN_ROUND_MAX_AGE:
        narrow("gen7-round", lambda r: _cls(r) == g[0])
    if sess and len(cands) > 1:
        narrow("session", lambda r: r.get("session") == sess)
    if today_day and len(cands) > 1:
        narrow("day", lambda r: session_day.get(r.get("session")) == today_day)
    if len(cands) > 1:
        def dist(r):
            t = _minutes(r.get("session_report_start")) or _minutes(r.get("effective_start")) \
                or _minutes(r.get("projected_start"))
            return abs(t - now_min) if t is not None else 10 ** 6
        cands = sorted(cands, key=dist)
        used.append("time")
    return cands[0], used


def check_companion(meet, pool, event_id, heat):
    """Companion posted (event, heat) for a pool: log current vs step-5 pick."""
    try:
        if not meet or str(event_id) in ("", "0", "999"):
            return
        key = (meet["meet_id"], str(event_id), str(heat))
        with _lock:
            if _last_key.get(pool) == key:
                return
            _last_key[pool] = key
        import database
        rows = database.get_race_dashboard(meet["meet_id"], include_hidden=True)
        current = database.resolve_heat_row(event_id, heat, rows)
        with database.get_conn() as conn:
            session_day = {r["session"]: r["day"] for r in conn.execute(
                "SELECT session, MIN(day) AS day FROM session_report_entries WHERE meet_id=? GROUP BY session",
                (meet["meet_id"],))}
        dates = meet_dates(meet.get("meet_name"))
        today_day = (date.today() - dates[0]).days + 1 if dates and dates[0] <= date.today() <= dates[1] else None
        now = datetime.now()
        new, used = pick(event_id, heat, rows, pool, session_day, today_day, now.hour * 60 + now.minute)
        # Learn the pool's session only from a real choice between rows. A heat
        # with one possible row teaches nothing: stepping past the last finals
        # heat (1/3 with a 2-heat final) lands on a PRELIMS row and used to
        # drag the next numeric heats back to prelims (2026-12-19, 16:03).
        if new and used:
            with _lock:
                _pool_session[pool] = (new.get("session"), time.time())
        if not current and not new:
            return   # heat not on the schedule (e.g. 22/6 past a 5-heat event): both agree, nothing to log
        same = bool(current and new and current.get("schedule_id") == new.get("schedule_id"))
        if not used and same:
            return   # one candidate only: nothing to compare
        msg = (f"Step5 P{pool} {event_id}/{heat}: current -> {_label(current)} | "
               f"new -> {_label(new)} ({'+'.join(used) or 'only row'}; day {today_day or '?'}) | "
               f"{'AGREE' if same else 'DISAGREE'}")
        (log.info if same else log.warning)(msg)
    except Exception as e:
        log.debug(f"Step5 check failed: {e}")
