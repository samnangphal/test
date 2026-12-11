import json
import os
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
CFG = os.path.join(HERE, "config.json")
LOG = []  # recent alerts sent (kept in memory)


def load_cfg():
    try:
        with open(CFG, "r", encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return {}
    except Exception:
        # The file exists but cannot be read. Keep a copy so a later save cannot wipe it for good.
        try:
            import shutil
            shutil.copyfile(CFG, CFG + ".bad")
        except Exception:
            pass
        return {}


def save_cfg(cfg):
    """Write to a temp file first, then swap it in, so a crash cannot leave half a file."""
    tmp = CFG + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(cfg, f, indent=2)
    os.replace(tmp, CFG)


def tg_conf():
    t = load_cfg().get("telegram") or {}
    return t.get("token"), t.get("chat_id")


def send_telegram(text):
    """Signals and alerts go to the chat connected for signals (a channel, a group or a group topic)."""
    t = load_cfg().get("telegram") or {}
    token, chat = t.get("token"), t.get("chat_id")
    if not token or not chat:
        return False, "Telegram is not set up. Run telegram_setup.py first."
    data = {"chat_id": chat, "text": text}
    if t.get("thread"):
        data["message_thread_id"] = t["thread"]
    try:
        req = urllib.request.Request(
            "https://api.telegram.org/bot%s/sendMessage" % token,
            data=json.dumps(data).encode(),
            headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=20) as r:
            return bool(json.load(r).get("ok")), ""
    except Exception as e:
        return False, "Could not send: %s" % type(e).__name__


def tg_api(method, data=None, timeout=20):
    """Call the Telegram bot API with JSON. Returns (result, error text)."""
    token, _ = tg_conf()
    if not token:
        return None, "Telegram is not set up. Run telegram_setup.py first."
    try:
        req = urllib.request.Request("https://api.telegram.org/bot%s/%s" % (token, method),
                                     data=json.dumps(data or {}).encode(), headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            d = json.load(r)
        return (d.get("result"), "") if d.get("ok") else (None, str(d.get("description") or "Telegram said no."))
    except urllib.error.HTTPError as e:
        try:
            return None, str(json.load(e).get("description") or e)
        except Exception:
            return None, "Telegram error %s" % e.code
    except Exception as e:
        return None, "Could not reach Telegram: %s" % type(e).__name__


def tg_photo(chat, raw, filename, caption, timeout=60, thread=None):
    """Send a picture with a caption to one chat. Returns (ok, error text)."""
    token, _ = tg_conf()
    if not token:
        return False, "Telegram is not set up."
    import uuid
    b = uuid.uuid4().hex
    mime = "image/png" if filename.endswith(".png") else "image/webp" if filename.endswith(".webp") else "image/jpeg"
    parts = []
    fields = [("chat_id", str(chat)), ("caption", caption[:1024])] + ([("message_thread_id", str(thread))] if thread else [])
    for k, v in fields:
        parts.append(("--%s\r\nContent-Disposition: form-data; name=\"%s\"\r\n\r\n%s\r\n" % (b, k, v)).encode())
    parts.append(("--%s\r\nContent-Disposition: form-data; name=\"photo\"; filename=\"%s\"\r\nContent-Type: %s\r\n\r\n"
                  % (b, filename, mime)).encode() + raw + b"\r\n")
    parts.append(("--%s--\r\n" % b).encode())
    try:
        req = urllib.request.Request("https://api.telegram.org/bot%s/sendPhoto" % token, data=b"".join(parts),
                                     headers={"Content-Type": "multipart/form-data; boundary=" + b})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            d = json.load(r)
        return bool(d.get("ok")), "" if d.get("ok") else str(d.get("description") or "")
    except urllib.error.HTTPError as e:
        try:
            return False, str(json.load(e).get("description") or e)
        except Exception:
            return False, "Telegram error %s" % e.code
    except Exception as e:
        return False, "Could not reach Telegram: %s" % type(e).__name__


def log_alert(sym, tf, text):
    LOG.insert(0, {"time": int(time.time()), "sym": sym, "tf": tf, "text": text})
    del LOG[50:]


# ---------- indicators ----------
DEF_IP = {"ema1": 20, "ema2": 50, "rsiLen": 14, "rsiHi": 70, "rsiLo": 30, "srLen": 4}
DEF_INDS = {"ema20": True, "ema50": True, "sr": True, "rsi": True}


def clean_ip(ip):
    """Keep indicator settings inside safe limits."""
    out = dict(DEF_IP)
    limits = {"ema1": (2, 200), "ema2": (2, 200), "rsiLen": (2, 100), "rsiHi": (55, 95), "rsiLo": (5, 45), "srLen": (2, 10)}
    for k, (lo, hi) in limits.items():
        try:
            out[k] = max(lo, min(hi, int(round(float((ip or {}).get(k, out[k]))))))
        except Exception:
            pass
    return out


def ema(vals, n):
    k = 2 / (n + 1)
    e = vals[0]
    out = []
    for v in vals:
        e = v * k + e * (1 - k)
        out.append(e)
    return out


def rsi(vals, n=14):
    out = [None] * len(vals)
    ag = al = 0.0
    for i in range(1, len(vals)):
        d = vals[i] - vals[i - 1]
        g, l = max(d, 0), max(-d, 0)
        if i <= n:
            ag += g / n
            al += l / n
        else:
            ag = (ag * (n - 1) + g) / n
            al = (al * (n - 1) + l) / n
        if i >= n:
            out[i] = 100.0 if al == 0 else 100 - 100 / (1 + ag / al)
    return out


def levels(c, k=4):
    """Nearest swing resistance above and support below the last close."""
    last = c[-1]["close"]
    res = sup = None
    for i in range(k, len(c) - k):
        ph = all(c[i]["high"] > c[i - j]["high"] and c[i]["high"] > c[i + j]["high"] for j in range(1, k + 1))
        pl = all(c[i]["low"] < c[i - j]["low"] and c[i]["low"] < c[i + j]["low"] for j in range(1, k + 1))
        if ph and c[i]["high"] > last and (res is None or c[i]["high"] < res):
            res = c[i]["high"]
        if pl and c[i]["low"] < last and (sup is None or c[i]["low"] > sup):
            sup = c[i]["low"]
    if res is None:
        res = max(x["high"] for x in c)
    if sup is None:
        sup = min(x["low"] for x in c)
    return res, sup


def dt_signals(c, atr_n=14, sl_mult=1.5):
    """DT signal (same rule as the DT Signals indicator on the chart): EMA 9 crosses EMA 21.
    Returns {candle index: text} with Entry / SL / Safe / TP1 / TP2 from ATR."""
    closes = [x["close"] for x in c]
    e9, e21 = ema(closes, 9), ema(closes, 21)
    trs = [c[0]["high"] - c[0]["low"]]
    for i in range(1, len(c)):
        trs.append(max(c[i]["high"] - c[i]["low"], abs(c[i]["high"] - closes[i - 1]), abs(c[i]["low"] - closes[i - 1])))
    atr = [None] * len(c)
    if len(c) > atr_n:
        a = sum(trs[:atr_n]) / atr_n
        atr[atr_n - 1] = a
        for i in range(atr_n, len(c)):
            a = (a * (atr_n - 1) + trs[i]) / atr_n
            atr[i] = a
    out, st = {}, 0
    for i in range(1, len(c)):
        if atr[i] is None:
            continue
        up = e9[i] > e21[i] and e9[i - 1] <= e21[i - 1]
        dn = e9[i] < e21[i] and e9[i - 1] >= e21[i - 1]
        if (up and st <= 0) or (dn and st >= 0):
            st = 1 if up else -1
            rk = atr[i] * sl_mult
            e = closes[i]
            f = lambda v: ("%.2f" % v) if abs(v) >= 100 else ("%.5g" % v)
            out[i] = "DT %s signal: EMA 9 crossed %s EMA 21\nEntry %s | SL %s | Safe %s | TP1 %s | TP2 %s" % (
                "BUY" if st > 0 else "SELL", "above" if st > 0 else "below", f(e), f(e - st * rk), f(e + st * rk * .5), f(e + st * rk), f(e + st * rk * 2))
    return out


def find_signals(c, since, inds=None, ip=None):
    """c = CLOSED candles (dicts with time/open/high/low/close). Returns signals on candles newer than `since`.
    Only indicators switched on in `inds` produce signals."""
    inds = inds if isinstance(inds, dict) else DEF_INDS
    ip = clean_ip(ip)
    out = []
    start = max(ip["ema2"], ip["rsiLen"], 64) + 6
    if len(c) < start + 10:
        return out
    closes = [x["close"] for x in c]
    rs = rsi(closes, ip["rsiLen"])
    dt = dt_signals(c) if (inds.get("ema20") or inds.get("ema50")) else {}
    for i in range(len(c) - 1, start - 1, -1):
        if c[i]["time"] <= since:
            break
        t, px = c[i]["time"], closes[i]
        if i in dt:
            out.append((t, dt[i], px))
        if inds.get("rsi"):
            r0, r1 = rs[i - 1], rs[i]
            if r0 is not None and r1 is not None:
                if r0 < ip["rsiHi"] <= r1:
                    out.append((t, "RSI moved above %d (stretched up)" % ip["rsiHi"], px))
                if r0 > ip["rsiLo"] >= r1:
                    out.append((t, "RSI moved below %d (stretched down)" % ip["rsiLo"], px))
        if inds.get("sr"):
            res, sup = levels(c[max(0, i - 64):i], ip["srLen"])
            prev = closes[i - 1]
            if prev <= res < px:
                out.append((t, "Price closed above resistance %.5g" % res, px))
            if prev >= sup > px:
                out.append((t, "Price closed below support %.5g" % sup, px))
    return sorted(out)


# ---------- price levels (Buy / Sell / TP / SL / Alert lines drawn on the chart) ----------
KINDS = ("alert", "buy", "sell", "tp", "sl", "closeall")
KIND_NAME = {"alert": "ALERT", "buy": "BUY level", "sell": "SELL level", "tp": "TAKE PROFIT", "sl": "STOP LOSS", "closeall": "CLOSE ALL"}
EVENTS = []  # in-page notifications: {"id", "user" ("*" = everyone), "text", "time"}
_eid = [0]


def push_event(user, text):
    _eid[0] += 1
    EVENTS.append({"id": _eid[0], "user": user, "text": text, "time": int(time.time())})
    del EVENTS[:-200]


def clean_levels(raw, old, user, admin):
    """Validate lines sent by the page. Normal users can only touch their own lines."""
    import math
    import re
    prev = {l.get("id"): l for l in (old or []) if isinstance(l, dict)}
    out = []
    for l in (raw or [])[:100]:
        if not isinstance(l, dict):
            continue
        lid = str(l.get("id", ""))
        sym = str(l.get("sym", ""))
        try:
            price = float(l.get("price"))
        except Exception:
            continue
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,40}", lid) or not re.fullmatch(r"[A-Za-z0-9._#-]{1,30}", sym):
            continue
        if l.get("kind") not in KINDS or not math.isfinite(price) or price <= 0:
            continue
        p = prev.get(lid)
        if p and not admin and p.get("owner") != user:
            continue
        if p:
            owner, tg = p.get("owner", user), bool(p.get("tg"))
        else:
            owner, tg = user, bool(admin)
        if l["kind"] == "closeall" and not admin:
            continue
        same = bool(p) and abs(p.get("price", 0) - price) < 1e-12
        out.append({"id": lid, "sym": sym, "kind": l["kind"], "price": price, "note": str(l.get("note", ""))[:60],
                    "on": bool(l.get("on", True)), "repeat": bool(l.get("repeat", False)) and l["kind"] != "closeall",
                    "owner": owner, "tg": tg and l["kind"] != "closeall",
                    "last": p.get("last", 0) if same else 0, "count": p.get("count", 0) if p else 0})
    return out


def merge_levels(old, incoming, seen, user, admin):
    """Keep lines the page did not know about, drop lines it deleted, and add/update the rest."""
    ids = {l["id"] for l in incoming}
    seen = set(seen or [])
    keep = [l for l in (old or []) if l.get("id") not in ids and
            not (l.get("id") in seen and (admin or l.get("owner") == user))]
    mine = [l for l in keep if l.get("owner") == user]
    room = 100 - len(keep)
    return keep + incoming[:max(0, room)]


def apply_fired(once_ids, repeat_ids):
    """One-time lines are removed after they fire. Repeating lines stay and remember when they last fired."""
    cfg = load_cfg()
    out = []
    for l in cfg.get("levels", []):
        if l.get("id") in once_ids:
            continue
        if l.get("id") in repeat_ids:
            l["last"] = repeat_ids[l["id"]]
            l["count"] = l.get("count", 0) + 1
        out.append(l)
    cfg["levels"] = out
    save_cfg(cfg)


def clean_note(text):
    return str(text or "").replace("\r", "")[:2000].strip()
