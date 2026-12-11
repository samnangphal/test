"""Economic calendar: free public weekly feed (Forex Factory data via Fair Economy), cached on disk."""
import json
import os
import time
import urllib.request
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
CACHE = os.path.join(HERE, "calendar_cache.json")
URLS = ["https://nfs.faireconomy.media/ff_calendar_thisweek.json",
        "https://nfs.faireconomy.media/ff_calendar_nextweek.json"]
MAX_AGE = 15 * 60  # the feed is rate limited, so never ask more than every 15 minutes

_state = {"ts": 0, "events": [], "error": ""}


def _load_disk():
    try:
        with open(CACHE, "r", encoding="utf-8") as f:
            d = json.load(f)
        _state.update(ts=d.get("ts", 0), events=d.get("events", []))
    except Exception:
        pass


def _parse(rows):
    out = []
    for r in rows:
        try:
            t = int(datetime.fromisoformat(r["date"]).timestamp())
        except Exception:
            continue
        impact = str(r.get("impact", "")).title()
        if impact not in ("High", "Medium", "Low"):
            impact = "Holiday" if impact == "Holiday" else "Low"
        out.append({"time": t, "cur": str(r.get("country", "")).upper(), "title": r.get("title", ""),
                    "impact": impact, "forecast": r.get("forecast") or "", "previous": r.get("previous") or "",
                    "actual": r.get("actual") or ""})
    return out


def _fetch(url):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 MyDesk"})
    with urllib.request.urlopen(req, timeout=15) as r:
        return json.loads(r.read().decode("utf-8"))


def get_events(force=False):
    """Returns (events, error_text). Falls back to the last saved copy if the feed is unreachable."""
    if not _state["events"]:
        _load_disk()
    if force or time.time() - _state["ts"] > MAX_AGE:
        events, err = [], ""
        for i, u in enumerate(URLS):
            try:
                events += _parse(_fetch(u))
            except Exception as e:
                if i == 0:  # next week is often not published yet, so only this week must work
                    err = str(e)
        _state["ts"] = time.time()  # also on failure, so a broken feed is not hammered
        _state["error"] = err
        if events:
            events.sort(key=lambda e: e["time"])
            _state["events"] = events
            try:
                with open(CACHE, "w", encoding="utf-8") as f:
                    json.dump({"ts": _state["ts"], "events": events}, f)
            except Exception:
                pass
    return _state["events"], _state["error"]
