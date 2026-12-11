import asyncio
import json
import os
import re
import threading
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta
from email.utils import parsedate_to_datetime
from contextlib import asynccontextmanager

import MetaTrader5 as mt5
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse, Response

import alerts
import auth
import econcal

TF = {
    "M1": mt5.TIMEFRAME_M1, "M2": mt5.TIMEFRAME_M2, "M3": mt5.TIMEFRAME_M3, "M5": mt5.TIMEFRAME_M5,
    "M10": mt5.TIMEFRAME_M10, "M15": mt5.TIMEFRAME_M15, "M30": mt5.TIMEFRAME_M30,
    "H1": mt5.TIMEFRAME_H1, "H2": mt5.TIMEFRAME_H2, "H4": mt5.TIMEFRAME_H4, "H6": mt5.TIMEFRAME_H6,
    "H8": mt5.TIMEFRAME_H8, "H12": mt5.TIMEFRAME_H12,
    "D1": mt5.TIMEFRAME_D1, "W1": mt5.TIMEFRAME_W1, "MN1": mt5.TIMEFRAME_MN1,
}

TFLABEL = {"M1": "1m", "M2": "2m", "M3": "3m", "M5": "5m", "M10": "10m", "M15": "15m", "M30": "30m",
           "H1": "1H", "H2": "2H", "H4": "4H", "H6": "6H", "H8": "8H", "H12": "12H",
           "D1": "1D", "W1": "1W", "MN1": "1M"}


def currencies_of(sym):
    """Which news currencies move this symbol. Metals and crypto follow USD."""
    sym = sym.upper()
    if len(sym) == 6 and sym[:3] not in ("XAU", "XAG", "BTC", "ETH") and sym.isalpha():
        return {sym[:3], sym[3:]}
    return {"USD"}


def level_range(sym):
    """Low and high of the last 3 one-minute candles (runs in a worker thread so the site stays fast)."""
    rs = resolve_symbol(sym)
    rr = mt5.copy_rates_from_pos(rs, mt5.TIMEFRAME_M1, 0, 3) if mt5.symbol_info(rs) is not None else None
    return (min(float(x["low"]) for x in rr), max(float(x["high"]) for x in rr)) if rr is not None and len(rr) else None


def fetch_rates(sym, tfk):
    """Candles for one symbol and timeframe (runs in a worker thread)."""
    rs = resolve_symbol(sym)
    if mt5.symbol_info(rs) is None:
        return rs, None
    return rs, mt5.copy_rates_from_pos(rs, TF[tfk], 0, 400)


def close_all_for(sym):
    """Close every open trade on ONE pair (the pair of the line). Other pairs are never touched."""
    rs = resolve_symbol(sym)
    ps = mt5.positions_get(symbol=rs) or []
    if not ps:
        return "Close-all line hit, but no open trade on this pair."
    done, bad = 0, []
    for p in ps:
        if p.symbol != rs:
            continue
        r, code = close_position(int(p.ticket))
        if code == 200:
            done += 1
        else:
            bad.append(r.get("error", "failed"))
    msg = "Close-all line hit: closed %d trade%s" % (done, "" if done == 1 else "s")
    return msg + ((" · %d failed: %s" % (len(bad), bad[0])) if bad else "")


async def check_levels():
    """Price lines drawn on the chart. A line fires when price touches it during the last few minutes."""
    cfg = alerts.load_cfg()
    lvls = [l for l in cfg.get("levels", []) if l.get("on", True) and not l.get("hit")]
    if not lvls:
        return
    token, chat = alerts.tg_conf()
    tg_ok = bool(cfg.get("alerts", {}).get("enabled") and token and chat)
    now = time.time()
    ranges, once, rep = {}, set(), {}
    for lv in lvls:
        if lv.get("repeat") and now - lv.get("last", 0) < 300:
            continue
        sym = lv["sym"]
        if sym not in ranges:
            ranges[sym] = await asyncio.to_thread(level_range, sym)
        rg = ranges[sym]
        if rg and rg[0] <= lv["price"] <= rg[1]:
            text = "%s: price touched %s at %.5g%s" % (sym, alerts.KIND_NAME[lv["kind"]], lv["price"],
                                                      (" (" + lv["note"] + ")") if lv.get("note") else "")
            alerts.push_event("#sub" if lv.get("tg") else lv.get("owner", "admin"), text)  # #sub = admin + FTT bot signal customers
            if lv.get("tg") and tg_ok:
                await asyncio.to_thread(alerts.send_telegram, text + "\nAlert only, not a trade signal.")
            alerts.log_alert(sym, "Level", alerts.KIND_NAME[lv["kind"]] + " %.5g" % lv["price"])
            if lv["kind"] == "closeall":
                res_ = await asyncio.to_thread(close_all_for, sym)
                alerts.push_event(lv.get("owner", "admin"), "%s: %s" % (sym, res_))
            if lv.get("repeat"):
                rep[lv["id"]] = now
            else:
                once.add(lv["id"])
    if once or rep:
        alerts.apply_fired(once, rep)


_deal_seen = {"init": False, "ids": set()}


def read_closed_deals():
    """New trades closed by Take profit or Stop loss since the last look (first call only records what exists)."""
    if not hasattr(mt5, "history_deals_get"):
        return []
    now = datetime.now() + timedelta(hours=14)
    deals = mt5.history_deals_get(now - timedelta(days=3), now)
    out = []
    for d in deals or []:
        if d.entry not in (mt5.DEAL_ENTRY_OUT, mt5.DEAL_ENTRY_OUT_BY, mt5.DEAL_ENTRY_INOUT):
            continue
        if d.ticket in _deal_seen["ids"]:
            continue
        _deal_seen["ids"].add(d.ticket)
        if _deal_seen["init"] and d.reason in (mt5.DEAL_REASON_TP, mt5.DEAL_REASON_SL):
            out.append(d)
    _deal_seen["init"] = True
    return out


async def check_closed_deals():
    deals = await asyncio.to_thread(read_closed_deals)
    if not deals:
        return
    cfg = alerts.load_cfg()
    token, chat = alerts.tg_conf()
    tg_ok = bool(cfg.get("alerts", {}).get("enabled") and token and chat)
    for d in deals:
        tp = d.reason == mt5.DEAL_REASON_TP
        side = "SELL" if d.type == 0 else "BUY"  # a buy deal closes a sell trade
        info = mt5.symbol_info(d.symbol)
        dg = info.digits if info is not None else 5
        gain = d.profit + d.commission + d.swap
        text = "%s %s %g: %s hit at %s, result %s%.2f" % (d.symbol, side, d.volume, "Take profit" if tp else "Stop loss",
                                                      format(d.price, ".%df" % dg), "+" if gain >= 0 else "", gain)
        alerts.push_event("@admin", text)
        alerts.log_alert(d.symbol, "Trade", "TP hit" if tp else "SL hit")
        if tg_ok:
            await asyncio.to_thread(alerts.send_telegram, text)


async def watcher():
    """Every 20 seconds: look for new signals on closed candles and send them to Telegram."""
    baseline = {}
    news_sent = set()
    touch_sent = {}
    while True:
        try:
            cfg = alerts.load_cfg().get("alerts", {})
            token, chat = alerts.tg_conf()
            if cfg.get("enabled") and token and chat:
                for sym in cfg.get("symbols", []):
                    for tfk in cfg.get("timeframes", []):
                        if tfk not in TF:
                            continue
                        rs, rates = await asyncio.to_thread(fetch_rates, sym, tfk)
                        if rates is None or len(rates) < 72:
                            continue
                        closed = [{"time": int(r["time"]), "open": float(r["open"]), "high": float(r["high"]),
                                   "low": float(r["low"]), "close": float(r["close"])} for r in rates[:-1]]
                        key = sym + "|" + tfk
                        if alerts.load_cfg().get("touch") and (cfg.get("inds") or alerts.DEF_INDS).get("sr", True) and len(closed) > 70:
                            ipc = alerts.clean_ip(cfg.get("ip"))
                            res, sup = alerts.levels(closed[-64:], ipc["srLen"])
                            trs = [max(x["high"] - x["low"], abs(x["high"] - p["close"]), abs(x["low"] - p["close"]))
                                   for p, x in zip(closed[-15:-1], closed[-14:])]
                            tol = 0.1 * (sum(trs) / len(trs))
                            cur = rates[-1]
                            for nm, lvl in (("resistance", res), ("support", sup)):
                                tk = "%s|%s|%.5g" % (key, nm, lvl)
                                if float(cur["low"]) - tol <= lvl <= float(cur["high"]) + tol:
                                    first = key not in baseline
                                    if time.time() - touch_sent.get(tk, 0) > 3600:
                                        touch_sent[tk] = time.time()
                                        if not first:
                                            msg = "%s %s: price touched %s %.5g\nPrice: %.5g\nAlert only, not a trade signal." % (
                                                sym, TFLABEL[tfk], nm, lvl, float(cur["close"]))
                                            ok, _ = await asyncio.to_thread(alerts.send_telegram, msg)
                                            if ok:
                                                alerts.log_alert(sym, TFLABEL[tfk], "touched " + nm + " %.5g" % lvl)
                        if key not in baseline:
                            baseline[key] = closed[-1]["time"]
                            continue
                        inds_eff = dict(cfg.get("inds") or alerts.DEF_INDS)
                        if not alerts.load_cfg().get("brk"):
                            inds_eff["sr"] = False  # break-of-support/resistance alerts are off unless switched on
                        for t, text, px in alerts.find_signals(closed, baseline[key], inds_eff, cfg.get("ip")):
                            msg = "%s %s: %s\nPrice: %s\nAlert only, not a trade signal." % (sym, TFLABEL[tfk], text, px)
                            ok, _ = await asyncio.to_thread(alerts.send_telegram, msg)
                            if ok:
                                alerts.log_alert(sym, TFLABEL[tfk], text + " @ " + str(px))
                        baseline[key] = closed[-1]["time"]
                events, _ = await asyncio.to_thread(econcal.get_events)
                curs = set()
                for sym in cfg.get("symbols", []):
                    curs |= currencies_of(sym)
                now = time.time()
                for ev in events:
                    k = "%s|%s|%s" % (ev["time"], ev["cur"], ev["title"])
                    if ev["impact"] == "High" and ev["cur"] in curs and k not in news_sent and 0 < ev["time"] - now <= 900:
                        news_sent.add(k)
                        mins = int((ev["time"] - now) / 60) + 1
                        msg = "News in about %d min: %s %s (high impact)\nForecast: %s, previous: %s\nExpect fast moves. Alert only, not a trade signal." % (
                            mins, ev["cur"], ev["title"], ev["forecast"] or "-", ev["previous"] or "-")
                        ok, _ = await asyncio.to_thread(alerts.send_telegram, msg)
                        if ok:
                            alerts.log_alert(ev["cur"], "News", ev["title"] + " in ~%d min" % mins)
            else:
                baseline.clear()
        except Exception as e:
            print("alert watcher:", e)
        try:
            await check_levels()
        except Exception as e:
            print("level check:", e)
        try:
            await check_closed_deals()
        except Exception as e:
            print("deal check:", e)
        try:
            await asyncio.to_thread(acc_autosave)
        except Exception as e:
            print("account save:", e)
        await asyncio.sleep(20)


@asynccontextmanager
async def lifespan(app):
    task = asyncio.create_task(watcher())
    tgt = asyncio.create_task(tg_loop())
    # customers' own MT5 copies are NOT opened at server start any more: they open when the customer presses Start
    yield
    task.cancel()
    tgt.cancel()
    workers_stop_all()


app = FastAPI(lifespan=lifespan)
HERE = os.path.dirname(os.path.abspath(__file__))


SESSION_COOKIE = "md1_session"  # own cookie name, so several My Desk copies on one PC do not log each other out
PUBLIC = ("/login", "/api/login", "/api/login-status", "/api/signup", "/api/forgot")
FAILS = {}
HITS = {}
NAME_RE = re.compile(r"[a-z0-9._@-]{2,40}")


def client_ip(request):
    """The visitor's address. Behind a tunnel (Cloudflare and similar) every visit arrives from this PC,
    so the address the tunnel passes on is used instead. It is trusted only from this PC itself."""
    peer = request.client.host if request.client else "?"
    if peer in ("127.0.0.1", "::1", "localhost"):
        fwd = request.headers.get("cf-connecting-ip") or (request.headers.get("x-forwarded-for") or "").split(",")[0]
        fwd = fwd.strip()
        if fwd and re.fullmatch(r"[0-9A-Fa-f:.]{3,45}", fwd):
            return fwd
    return peer


def too_many(bucket, ip, limit, window):
    now = time.time()
    arr = [t for t in HITS.get(bucket + ip, []) if now - t < window]
    HITS[bucket + ip] = arr
    if len(arr) >= limit:
        return True
    arr.append(now)
    return False


def is_admin(request):
    u = getattr(request.state, "user", None)
    return bool(u) and u["role"] in ("admin", "owner")


@app.middleware("http")
async def guard(request: Request, call_next):
    path = request.url.path
    if path in PUBLIC:
        return await call_next(request)
    user = auth.read_token(request.cookies.get(SESSION_COOKIE, ""))
    if not user:
        if path.startswith("/api/"):
            return JSONResponse({"error": "login required"}, status_code=401)
        return RedirectResponse("/login")
    request.state.user = user
    return await call_next(request)


@app.get("/login")
async def login_page():
    return FileResponse(os.path.join(HERE, "login.html"))


@app.get("/api/login-status")
async def login_status():
    return {"hasUsers": bool(auth.load_users())}


@app.post("/api/login")
async def login(request: Request):
    ip = client_ip(request)
    now = time.time()
    tries = [t for t in FAILS.get(ip, []) if now - t < 60]
    if len(tries) >= 5:
        return JSONResponse({"error": "Too many tries. Wait one minute."}, status_code=429)
    try:
        body = await request.json()
    except Exception:
        body = {}
    name = str(body.get("username", "")).strip().lower()
    user = auth.load_users().get(name)
    ok = bool(user) and auth.check_pw(str(body.get("password", "")), user["hash"])
    if ok and user.get("status", "active") != "active":
        return JSONResponse({"error": "Your account is waiting for the admin to approve it."}, status_code=403)
    if not ok:
        tries.append(now)
        FAILS[ip] = tries
        return JSONResponse({"error": "Wrong username or password."}, status_code=401)
    FAILS.pop(ip, None)
    resp = JSONResponse({"ok": True})
    https = request.url.scheme == "https" or request.headers.get("x-forwarded-proto", "").lower() == "https"
    resp.set_cookie(SESSION_COOKIE, auth.make_token(name, user["role"]), max_age=7 * 86400,
                    httponly=True, samesite="strict", secure=https)
    return resp


@app.post("/api/signup")
async def signup(request: Request):
    ip = client_ip(request)
    if too_many("signup", ip, 5, 600):
        return JSONResponse({"error": "Too many tries. Wait a few minutes."}, status_code=429)
    try:
        body = await request.json()
    except Exception:
        body = {}
    name = str(body.get("username", "")).strip().lower()
    pw = str(body.get("password", ""))
    if not NAME_RE.fullmatch(name):
        return JSONResponse({"error": "Username: 2-40 characters, letters, numbers . _ - @"}, status_code=400)
    if len(pw) < 8:
        return JSONResponse({"error": "Password must be at least 8 characters."}, status_code=400)
    users = auth.load_users()
    if name in users:
        return JSONResponse({"error": "That username is taken."}, status_code=400)
    users[name] = {"role": "viewer", "hash": auth.hash_pw(pw), "status": "pending"}
    auth.save_users(users)
    return {"ok": True, "message": "Account created. The admin must approve it before you can log in."}


@app.post("/api/forgot")
async def forgot(request: Request):
    ip = client_ip(request)
    if too_many("forgot", ip, 5, 600):
        return JSONResponse({"error": "Too many tries. Wait a few minutes."}, status_code=429)
    try:
        body = await request.json()
    except Exception:
        body = {}
    name = str(body.get("username", "")).strip().lower()
    users = auth.load_users()
    if name in users:
        users[name]["reset_requested"] = True
        auth.save_users(users)
    return {"ok": True, "message": "If that account exists, the admin has been told. They will give you a new password."}


@app.get("/admin")
async def admin_page(request: Request):
    if not is_admin(request):
        return RedirectResponse("/")
    return FileResponse(os.path.join(HERE, "admin.html"))


@app.get("/api/admin/users")
async def admin_users(request: Request):
    if not is_admin(request):
        return JSONResponse({"error": "admin only"}, status_code=403)
    return [{"name": n, "role": u.get("role", "viewer"), "status": u.get("status", "active"),
             "reset": bool(u.get("reset_requested")), "defaultPw": bool(u.get("default_pw"))}
            for n, u in auth.load_users().items()]


@app.post("/api/admin/{action}")
async def admin_action(action: str, request: Request):
    if not is_admin(request):
        return JSONResponse({"error": "admin only"}, status_code=403)
    try:
        body = await request.json()
    except Exception:
        body = {}
    name = str(body.get("username", "")).strip().lower()
    users = auth.load_users()
    if name not in users:
        return JSONResponse({"error": "No such user."}, status_code=404)
    if action == "approve":
        users[name]["status"] = "active"
    elif action == "delete":
        if name == "admin" or name == request.state.user["user"]:
            return JSONResponse({"error": "You cannot delete this account."}, status_code=400)
        del users[name]
        auth.save_users(users)
        await asyncio.to_thread(acc_remove_user, name)  # their private MT5 copies go too
        return {"ok": True}
    elif action == "set-password":
        pw = str(body.get("password", ""))
        if len(pw) < 8:
            return JSONResponse({"error": "Password must be at least 8 characters."}, status_code=400)
        users[name]["hash"] = auth.hash_pw(pw)
        auth.end_sessions(users[name])  # old sign-ins stop working
        users[name].pop("reset_requested", None)
        users[name].pop("default_pw", None)
    else:
        return JSONResponse({"error": "Unknown action."}, status_code=400)
    auth.save_users(users)
    return {"ok": True}


@app.get("/api/tg/status")
async def tg_status():
    token, chat = alerts.tg_conf()
    a = alerts.load_cfg().get("alerts", {})
    return {"connected": bool(token and chat), "enabled": bool(a.get("enabled")),
            "symbols": a.get("symbols", []), "timeframes": a.get("timeframes", []), "inds": a.get("inds"), "ip": a.get("ip"), "touch": bool(alerts.load_cfg().get("touch")), "brk": bool(alerts.load_cfg().get("brk")), "log": alerts.LOG[:15]}


@app.get("/api/levels")
async def levels_get(request: Request):
    u = request.state.user
    cfg = alerts.load_cfg()
    lv = [l for l in cfg.get("levels", []) if not l.get("hit")]
    if u["role"] not in ("admin", "owner"):
        lv = [l for l in lv if l.get("owner") == u["user"] or l.get("tg")]
    return {"levels": lv}


@app.post("/api/levels")
async def levels_set(request: Request):
    u = request.state.user
    adm = u["role"] in ("admin", "owner")
    try:
        body = await request.json()
    except Exception:
        body = {}
    cfg = alerts.load_cfg()
    old = cfg.get("levels", [])
    inc = alerts.clean_levels(body.get("levels"), old, u["user"], adm)
    old_ids = {l.get("id") for l in old}
    seen_ids = set(body.get("seen") or [])
    inc = [l for l in inc if not (l["id"] in seen_ids and l["id"] not in old_ids)]  # fired and removed meanwhile
    if not adm:
        inc = [l for l in inc if l["owner"] == u["user"]][:50]
    cfg["levels"] = alerts.merge_levels(old, inc, body.get("seen"), u["user"], adm)
    alerts.save_cfg(cfg)
    if adm:
        new = [l for l in inc if l["id"] not in old_ids]
        if new:
            token, chat = alerts.tg_conf()
            if cfg.get("alerts", {}).get("enabled") and token and chat:
                lines = ["%s %s at %.5g%s" % (l["sym"], alerts.KIND_NAME.get(l["kind"], l["kind"]), l["price"],
                                              (" (" + l["note"] + ")") if l.get("note") else "") for l in new[:10]]
                txt = "New lines added to the chart alerts:\n" + "\n".join(lines) + "\nI will alert you here when price touches them."
                asyncio.create_task(asyncio.to_thread(alerts.send_telegram, txt))
    mine = cfg["levels"] if adm else [l for l in cfg["levels"] if l.get("owner") == u["user"] or l.get("tg")]
    return {"ok": True, "levels": mine}


@app.get("/api/notify")
async def notify(request: Request, since: int = -1):
    u = request.state.user["user"]
    last = alerts.EVENTS[-1]["id"] if alerts.EVENTS else 0
    if since < 0 or since > last:
        return {"events": [], "last": last}
    adm = is_admin(request)
    subs = await asyncio.to_thread(sub_users) if any(e["id"] > since and e["user"] == "#sub" for e in alerts.EVENTS) else set()
    return {"events": [e for e in alerts.EVENTS if e["id"] > since and (
        e["user"] in (u, "*") or (adm and e["user"] in ("@admin", "#sub")) or (e["user"] == "#sub" and u in subs))], "last": last}


@app.get("/api/notes")
async def notes_get():
    return {"notes": alerts.load_cfg().get("notes", {})}


@app.post("/api/notes")
async def notes_set(request: Request):
    if not is_admin(request):
        return JSONResponse({"error": "admin only"}, status_code=403)
    try:
        body = await request.json()
    except Exception:
        body = {}
    sym = str(body.get("sym", ""))
    if not re.fullmatch(r"[A-Za-z0-9._#-]{1,30}", sym):
        return JSONResponse({"error": "bad symbol"}, status_code=400)
    text = alerts.clean_note(body.get("text"))
    cfg = alerts.load_cfg()
    notes = cfg.get("notes", {})
    if text:
        notes[sym] = {"text": text, "time": int(time.time())}
    else:
        notes.pop(sym, None)
    cfg["notes"] = notes
    alerts.save_cfg(cfg)
    return {"ok": True, "notes": notes}



@app.post("/api/tg/config")
async def tg_config(request: Request):
    if not is_admin(request):
        return JSONResponse({"error": "admin only"}, status_code=403)
    try:
        body = await request.json()
    except Exception:
        body = {}
    syms = [s for s in body.get("symbols", []) if isinstance(s, str) and re.fullmatch(r"[A-Za-z0-9._#-]{1,30}", s)][:30]
    tfs = [t for t in body.get("timeframes", []) if t in TF][:6]
    cfg = alerts.load_cfg()
    inds_in = body.get("inds") if isinstance(body.get("inds"), dict) else {}
    inds = {k: bool(inds_in.get(k, True)) for k in ("ema20", "ema50", "sr", "rsi")}
    if "touch" in body:
        cfg["touch"] = bool(body.get("touch"))
    if "brk" in body:
        cfg["brk"] = bool(body.get("brk"))
    cfg["alerts"] = {"enabled": bool(body.get("enabled")), "symbols": syms, "timeframes": tfs,
                     "inds": inds, "ip": alerts.clean_ip(body.get("ip"))}
    alerts.save_cfg(cfg)
    return {"ok": True}


@app.post("/api/tg/clear")
async def tg_clear(request: Request):
    if not is_admin(request):
        return JSONResponse({"error": "admin only"}, status_code=403)
    alerts.LOG.clear()
    return {"ok": True}


@app.post("/api/tg/test")
async def tg_test(request: Request):
    if not is_admin(request):
        return JSONResponse({"error": "admin only"}, status_code=403)
    ok, err = await asyncio.to_thread(alerts.send_telegram, "Test message from My Desk. Telegram is working.")
    return {"ok": True} if ok else JSONResponse({"error": err}, status_code=400)


@app.post("/api/tg/send")
async def tg_send(request: Request):
    if not is_admin(request):
        return JSONResponse({"error": "admin only"}, status_code=403)
    try:
        body = await request.json()
    except Exception:
        body = {}
    text = str(body.get("text", ""))[:3500]
    if not text.strip():
        return JSONResponse({"error": "Nothing to send."}, status_code=400)
    ok, err = await asyncio.to_thread(alerts.send_telegram, text)
    return {"ok": True} if ok else JSONResponse({"error": err}, status_code=400)


@app.post("/api/logout")
async def logout():
    resp = JSONResponse({"ok": True})
    resp.delete_cookie(SESSION_COOKIE)
    return resp


POSTS_FILE = os.path.join(HERE, "posts.json")
POST_TAGS = ("Gold", "Forex", "Crypto", "Indices", "General")
HERE_ = HERE


def load_posts():
    try:
        with open(POSTS_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return []


def save_posts(posts):
    tmp = POSTS_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(posts, f)
    os.replace(tmp, POSTS_FILE)


@app.get("/api/posts")
async def posts_get(request: Request):
    me_ = request.state.user.get("user")
    out = []
    for p in sorted(load_posts(), key=lambda p: -p["time"])[:60]:
        out.append({"id": p["id"], "text": p["text"], "tag": p.get("tag", "General"), "img": p.get("img", ""),
                    "time": p["time"], "edited": p.get("edited", 0), "views": len(p.get("views", [])), "likes": len(p.get("likes", [])), "mine": me_ in p.get("likes", [])})
    return {"posts": out}


@app.post("/api/posts")
async def posts_add(request: Request):
    if not is_admin(request):
        return JSONResponse({"error": "admin only"}, status_code=403)
    try:
        body = await request.json()
    except Exception:
        body = {}
    text = str(body.get("text", "")).strip()[:2000]
    tag = str(body.get("tag", "General"))
    img = str(body.get("img", ""))
    if tag not in POST_TAGS:
        tag = "General"
    if not text:
        return JSONResponse({"error": "Write something first."}, status_code=400)
    if img and (not img.startswith("data:image/jpeg;base64,") or len(img) > 700_000):
        return JSONResponse({"error": "Image must be a JPEG under 500 KB."}, status_code=400)
    posts = load_posts()
    posts.append({"id": "%d%s" % (int(time.time()), secrets.token_hex(2)), "text": text, "tag": tag, "img": img,
                  "time": int(time.time()), "likes": []})
    save_posts(posts)
    return {"ok": True}


@app.post("/api/posts/edit")
async def posts_edit(request: Request):
    if not is_admin(request):
        return JSONResponse({"error": "admin only"}, status_code=403)
    try:
        body = await request.json()
    except Exception:
        body = {}
    pid = str(body.get("id", ""))
    text = str(body.get("text", "")).strip()[:2000]
    if not text:
        return JSONResponse({"error": "Write something first."}, status_code=400)
    posts = load_posts()
    for p in posts:
        if p["id"] == pid:
            p["text"] = text
            if str(body.get("tag", "")) in POST_TAGS:
                p["tag"] = str(body["tag"])
            if "img" in body:
                img = str(body.get("img", ""))
                if img and (not img.startswith("data:image/jpeg;base64,") or len(img) > 700_000):
                    return JSONResponse({"error": "Image must be a JPEG under 500 KB."}, status_code=400)
                p["img"] = img
            p["edited"] = int(time.time())
            save_posts(posts)
            return {"ok": True}
    return JSONResponse({"error": "Post not found."}, status_code=404)


@app.post("/api/posts/delete")
async def posts_del(request: Request):
    if not is_admin(request):
        return JSONResponse({"error": "admin only"}, status_code=403)
    try:
        body = await request.json()
    except Exception:
        body = {}
    pid = str(body.get("id", ""))
    save_posts([p for p in load_posts() if p["id"] != pid])
    return {"ok": True}


@app.post("/api/posts/view")
async def posts_view(request: Request):
    """Count each member once per post when they open the Community page."""
    try:
        body = await request.json()
    except Exception:
        body = {}
    ids, me_ = set(str(i) for i in (body.get("ids") or [])[:60]), request.state.user.get("user")
    posts, changed = load_posts(), False
    for p in posts:
        if p["id"] in ids:
            vw = p.setdefault("views", [])
            if me_ not in vw:
                vw.append(me_)
                changed = True
    if changed:
        save_posts(posts)
    return {"ok": True}


@app.post("/api/posts/like")
async def posts_like(request: Request):
    try:
        body = await request.json()
    except Exception:
        body = {}
    pid, me_ = str(body.get("id", "")), request.state.user.get("user")
    posts = load_posts()
    for p in posts:
        if p["id"] == pid:
            lk = p.setdefault("likes", [])
            if me_ in lk:
                lk.remove(me_)
            else:
                lk.append(me_)
            save_posts(posts)
            return {"ok": True, "likes": len(lk), "mine": me_ in lk}
    return JSONResponse({"error": "Post not found."}, status_code=404)


_acct = {"t": 0, "v": {}}


def account_brief():
    """Which broker the connected MT5 account belongs to (GTC, CXM or the broker name)."""
    if time.time() - _acct["t"] < 60:
        return _acct["v"]
    v = {}
    try:
        a = mt5.account_info()
        if a:
            text = ("%s %s" % (a.server, a.company)).lower()
            broker = "GTC" if "gtc" in text else "CXM" if "cxm" in text else str(a.company or a.server or "")[:24]
            v = {"broker": broker, "login": int(a.login), "server": str(a.server)}
    except Exception:
        v = {}
    _acct["t"], _acct["v"] = time.time(), v
    return v


@app.get("/api/me")
async def me(request: Request):
    u = dict(request.state.user)
    rec = auth.load_users().get(u.get("user"), {})
    u["display"] = rec.get("display", "")
    u["bio"] = rec.get("bio", "")
    u["avatar"] = rec.get("avatar", 0)
    info = await asyncio.to_thread(account_brief)
    u["broker"] = info.get("broker", "")
    if is_admin(request):
        u["login"] = info.get("login", "")
        u["server"] = info.get("server", "")
        u["defaultPw"] = bool(rec.get("default_pw"))
    return u


@app.post("/api/profile")
async def profile(request: Request):
    me_ = request.state.user
    if too_many("profile", client_ip(request), 8, 600):
        return JSONResponse({"error": "Too many tries. Wait a few minutes."}, status_code=429)
    try:
        body = await request.json()
    except Exception:
        body = {}
    users = auth.load_users()
    rec = users.get(me_.get("user"))
    if not rec:
        return JSONResponse({"error": "Account not found."}, status_code=404)
    if "display" in body:
        rec["display"] = str(body.get("display", "")).strip()[:40]
    if "bio" in body:
        rec["bio"] = str(body.get("bio", "")).strip()[:160]
    new = str(body.get("new", ""))
    if new:
        if not auth.check_pw(str(body.get("current", "")), rec["hash"]):
            return JSONResponse({"error": "Current password is wrong."}, status_code=400)
        if len(new) < 8:
            return JSONResponse({"error": "New password must be at least 8 characters."}, status_code=400)
        rec["hash"] = auth.hash_pw(new)
        rec.pop("default_pw", None)
        auth.end_sessions(rec)  # other devices must sign in again
    auth.save_users(users)
    resp = JSONResponse({"ok": True})
    if new:  # keep this device signed in with a fresh session
        https = request.url.scheme == "https" or request.headers.get("x-forwarded-proto", "").lower() == "https"
        resp.set_cookie(SESSION_COOKIE, auth.make_token(me_["user"], rec.get("role", "viewer")), max_age=7 * 86400,
                        httponly=True, samesite="strict", secure=https)
    return resp


AVATAR_DIR = os.path.join(HERE, "avatars")


def _avatar_path(user):
    import hashlib
    return os.path.join(AVATAR_DIR, hashlib.sha1(str(user).encode()).hexdigest()[:20] + ".jpg")


@app.post("/api/profile/avatar")
async def profile_avatar(request: Request):
    import base64
    me_ = request.state.user
    if too_many("avatar", client_ip(request), 12, 600):
        return JSONResponse({"error": "Too many tries. Wait a few minutes."}, status_code=429)
    try:
        body = await request.json()
    except Exception:
        body = {}
    users = auth.load_users()
    rec = users.get(me_.get("user"))
    if not rec:
        return JSONResponse({"error": "Account not found."}, status_code=404)
    path = _avatar_path(me_.get("user"))
    if body.get("remove"):
        try:
            os.remove(path)
        except OSError:
            pass
        rec.pop("avatar", None)
        auth.save_users(users)
        return {"ok": True, "avatar": 0}
    data = str(body.get("data", ""))
    head = "data:image/jpeg;base64,"
    if not data.startswith(head) or len(data) > 600_000:
        return JSONResponse({"error": "Send a JPEG photo under about 400 KB."}, status_code=400)
    try:
        raw = base64.b64decode(data[len(head):], validate=True)
    except Exception:
        return JSONResponse({"error": "That photo could not be read."}, status_code=400)
    if len(raw) > 400_000 or raw[:3] != b"\xff\xd8\xff":
        return JSONResponse({"error": "That is not a JPEG photo."}, status_code=400)
    os.makedirs(AVATAR_DIR, exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "wb") as f:
        f.write(raw)
    os.replace(tmp, path)
    rec["avatar"] = int(time.time())
    auth.save_users(users)
    return {"ok": True, "avatar": rec["avatar"]}


@app.get("/api/avatar/{user}")
async def avatar_get(user: str):
    path = _avatar_path(user)
    if not os.path.isfile(path):
        return Response(status_code=404)
    return FileResponse(path, media_type="image/jpeg", headers={"Cache-Control": "private, max-age=86400"})


@app.get("/")
async def home():
    return FileResponse(os.path.join(HERE, "index.html"))


@app.get("/api/symbols")
async def symbols():
    syms = mt5.symbols_get()
    if not syms:
        return []
    return [{"name": s.name, "desc": s.description, "visible": bool(s.visible)} for s in syms]


@app.get("/api/calendar")
async def calendar_api():
    events, err = await asyncio.to_thread(econcal.get_events)
    return {"events": events, "error": err if not events else ""}


@app.get("/api/candles")
async def candles(symbol: str = "XAUUSD", tf: str = "M15", n: int = 500):
    asked, n = symbol[:40], max(1, min(int(n), 5000))  # a huge n would freeze MT5 and the server

    def work():
        sym = resolve_symbol(asked)
        if mt5.symbol_info(sym) is None:
            return {"error": "Symbol " + asked + " not found in this MT5 account", "kind": "symbol"}
        mt5.symbol_select(sym, True)
        rates = mt5.copy_rates_from_pos(sym, TF.get(tf, mt5.TIMEFRAME_M15), 0, n)
        if rates is None:
            return {"error": str(mt5.last_error())}
        return [{"time": int(r["time"]), "open": float(r["open"]), "high": float(r["high"]),
                 "low": float(r["low"]), "close": float(r["close"])} for r in rates]

    return await asyncio.to_thread(work)


# ---------------- account journal, news headlines, Claude fundamental analysis ----------------
NEWS_FEEDS = [("Financial Juice", "https://www.financialjuice.com/feed.ashx?xy=rss"), ("ForexLive", "https://www.forexlive.com/feed/news"), ("FXStreet", "https://www.fxstreet.com/rss/news")]
_news = {"t": 0.0, "items": [], "err": ""}
_fa = {}
_fa_last = {}


def fetch_news():
    items, errs = [], []
    feeds = list(NEWS_FEEDS)
    try:
        extra = alerts.load_cfg().get("news_feeds")
        if isinstance(extra, list) and extra:
            feeds = [(str(f[0]), str(f[1])) for f in extra if isinstance(f, (list, tuple)) and len(f) == 2]
    except Exception:
        pass
    for name, url in feeds:
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 MyDesk"})
            with urllib.request.urlopen(req, timeout=8) as r:
                root = ET.fromstring(r.read(2000000))
            for it in root.iter("item"):
                title = (it.findtext("title") or "").strip()
                link = (it.findtext("link") or "").strip()
                try:
                    ts = int(parsedate_to_datetime(it.findtext("pubDate") or "").timestamp())
                except Exception:
                    ts = 0
                if title and link.startswith("http"):
                    items.append({"src": name, "title": title[:200], "link": link, "time": ts})
        except Exception as e:
            errs.append("%s: %s" % (name, str(e)[:80]))
    items.sort(key=lambda x: -x["time"])
    return items[:40], ("; ".join(errs) if not items else "")

@app.get("/api/quotes")
async def quotes_api(symbols: str = "XAUUSD"):
    def work():
        out = []
        for asked in [x.strip() for x in symbols.split(",") if x.strip()][:30]:
            try:
                name = resolve_symbol(asked)
                info = mt5.symbol_info(name)
                if info is None:
                    continue
                mt5.symbol_select(name, True)
                tick = mt5.symbol_info_tick(name)
                rates = mt5.copy_rates_from_pos(name, mt5.TIMEFRAME_D1, 0, 2)
                chg = None
                if rates is not None and len(rates) >= 2 and tick:
                    prev = float(rates[0]["close"])
                    if prev:
                        chg = (float(tick.bid) - prev) / prev * 100.0
                out.append({"symbol": asked, "real": name, "bid": float(tick.bid) if tick else None, "ask": float(tick.ask) if tick else None, "digits": int(info.digits), "chg": chg})
            except Exception:
                continue
        return out

    return {"quotes": await asyncio.to_thread(work)}


# ---------- pending orders (MT5 demo account only) ----------
ORDER_MAGIC = 260118
ORDER_KINDS = {
    "buy limit": mt5.ORDER_TYPE_BUY_LIMIT, "sell limit": mt5.ORDER_TYPE_SELL_LIMIT,
    "buy stop": mt5.ORDER_TYPE_BUY_STOP, "sell stop": mt5.ORDER_TYPE_SELL_STOP,
}
ORDER_NAMES = {v: k.upper() for k, v in ORDER_KINDS.items()}


GUARD_ID = ""  # set by mt5worker.py to the account id it trades for


def order_guard():
    """Returns (None, account) when orders are allowed, else (error text, None). Demo accounts only."""
    ocfg = alerts.load_cfg().get("orders", {})
    if ocfg.get("enabled") is False:
        return "Orders are switched off in config.json.", None
    ai = mt5.account_info()
    if ai is None:
        return "MT5 is not connected.", None
    srv = str(getattr(ai, "server", "") or "")
    allowed = [str(x).strip().lower() for x in ocfg.get("demo_servers", []) if str(x).strip()]
    if ai.trade_mode != mt5.ACCOUNT_TRADE_MODE_DEMO and srv.strip().lower() not in allowed:
        if GUARD_ID:  # inside a customer's worker: only that account's own switch counts
            rec = next((a for a in acc_load() if a.get("id") == GUARD_ID and str(a.get("login")) == str(ai.login)), None)
        else:  # the main MT5: only the admin's own saved accounts count
            rec = next((a for a in acc_load() if not a.get("owner") and str(a.get("login")) == str(ai.login)
                        and str(a.get("server", "")).lower() == srv.lower()), None)
        if rec and rec.get("live_ok"):
            return None, ai  # the account owner switched on live trading for this account
        if rec is not None:
            return ("This is a LIVE account (real money). Live trading is off for it. "
                    "Turn on the Live trading switch for this account in Accounts first."), None
        kinds = {0: "demo", 1: "contest", 2: "real"}
        return ("Orders are only allowed on a demo account. MT5 says this account is '%s' (server '%s', login %s). "
                "If it really is a demo account, add the server name to \"orders\": {\"demo_servers\": [\"%s\"]} in config.json and restart."
                % (kinds.get(ai.trade_mode, ai.trade_mode), srv, ai.login, srv)), None
    return None, ai


def algo_hint(res):
    """Turn MT5's 'AutoTrading disabled' answers into steps you can follow."""
    if res is not None and res.retcode in (10026, 10027):
        return ("MT5 blocked the order because Algo Trading is off. In that MT5: click the Algo Trading button so it turns green, "
                "and in Tools > Options > Expert Advisors tick 'Allow algorithmic trading' and untick "
                "'Disable algorithmic trading when the account has been changed' and '... via external Python API'.")
    return "MT5 refused the order: %s (%s)" % (getattr(res, "comment", ""), getattr(res, "retcode", ""))


def order_log(text):
    try:
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "orders.log"), "a", encoding="utf-8") as f:
            f.write(datetime.now().strftime("%Y-%m-%d %H:%M:%S") + "  " + text + "\n")
    except Exception:
        pass


_RS = {}  # (login, server, name) -> (time, real name)
SUFFIXES = ("m", "c", "z", ".pro", ".r", ".a", "#", ".", "-ecn", "+")


def sym_base(sym):
    """XAUUSDm, XAUUSDc, XAUUSD.pro, XAUUSD# -> XAUUSD."""
    b = re.sub(r"(\.[A-Za-z0-9]+|[#+]|-[A-Za-z]+|[a-z]+)$", "", str(sym or "").strip())
    return b or str(sym or "").strip()


def resolve_symbol(sym):
    """The name this MT5 account uses for a symbol: XAUUSD may be XAUUSDm, XAUUSDc or XAUUSD.pro on another broker.
    Works the other way too: XAUUSDm becomes XAUUSD on a broker without the suffix."""
    sym = str(sym or "").strip()
    if not sym:
        return sym
    try:
        ai = mt5.account_info()
        acc = (int(ai.login), str(ai.server)) if ai else (0, "")
    except Exception:
        acc = (0, "")
    key = acc + (sym,)
    hit = _RS.get(key)
    if hit and time.time() - hit[0] < (600 if hit[1] != sym else 60):
        return hit[1]
    out = None
    if mt5.symbol_info(sym) is not None:
        out = sym
    else:
        base = sym_base(sym)
        for c in [base] + [base + suf for suf in SUFFIXES] + [sym + suf for suf in SUFFIXES]:
            if c != sym and mt5.symbol_info(c) is not None:
                out = c
                break
        if out is None:
            try:
                for x in mt5.symbols_get() or []:
                    n = x.name
                    if n.upper().startswith(base.upper()) and len(n) <= len(base) + 4:
                        out = n
                        break
            except Exception:
                pass
    if len(_RS) > 500:
        _RS.clear()
    _RS[key] = (time.time(), out or sym)
    return out or sym


def place_pending(b):
    err, ai = order_guard()
    if err:
        return {"error": err}, 403
    sym = resolve_symbol(b.get("symbol", ""))
    info = mt5.symbol_info(sym) if sym else None
    if info is None:
        return {"error": "Unknown symbol."}, 400
    if not info.visible:
        mt5.symbol_select(sym, True)
    kind = str(b.get("type", "")).strip().lower()
    if kind not in ORDER_KINDS:
        return {"error": "Order type must be buy limit, sell limit, buy stop or sell stop."}, 400
    try:
        lots = float(b.get("lots"))
        price = float(b.get("price"))
        sl = float(b["sl"]) if b.get("sl") not in (None, "", 0) else 0.0
        tp = float(b["tp"]) if b.get("tp") not in (None, "", 0) else 0.0
    except (TypeError, ValueError):
        return {"error": "Lots and price must be numbers."}, 400
    max_lots = float(alerts.load_cfg().get("orders", {}).get("max_lots", 1.0))
    if not (lots > 0) or lots > max_lots:
        return {"error": "Lots must be more than 0 and at most %g (max_lots in config.json)." % max_lots}, 400
    step = info.volume_step or 0.01
    lots = round(round(lots / step) * step, 8)
    if lots < info.volume_min or lots > info.volume_max:
        return {"error": "Lots must be between %g and %g for this symbol." % (info.volume_min, info.volume_max)}, 400
    tick = mt5.symbol_info_tick(sym)
    if tick is None:
        return {"error": "No price for this symbol right now."}, 503
    buy = kind.startswith("buy")
    limit = kind.endswith("limit")
    ref = tick.ask if buy else tick.bid
    ok_side = (price < ref) if (buy == limit) else (price > ref)
    if not ok_side:
        return {"error": "The price is on the wrong side of the market for a %s." % kind}, 400
    mind = (info.trade_stops_level or 0) * info.point
    if abs(price - ref) < mind:
        return {"error": "The price is too close to the market (minimum distance %g)." % mind}, 400
    if sl and ((buy and sl >= price) or (not buy and sl <= price)):
        return {"error": "Stop loss is on the wrong side of the price."}, 400
    if tp and ((buy and tp <= price) or (not buy and tp >= price)):
        return {"error": "Take profit is on the wrong side of the price."}, 400
    d = info.digits
    req = {
        "action": mt5.TRADE_ACTION_PENDING, "symbol": sym, "volume": lots, "type": ORDER_KINDS[kind],
        "price": round(price, d), "sl": round(sl, d) if sl else 0.0, "tp": round(tp, d) if tp else 0.0,
        "deviation": 20, "magic": ORDER_MAGIC, "comment": (str(b.get("comment") or "MyDesk"))[:30],
        "type_time": mt5.ORDER_TIME_DAY if str(b.get("exp", "")).lower() == "today" else mt5.ORDER_TIME_GTC,
        "type_filling": mt5.ORDER_FILLING_RETURN,
    }
    res = mt5.order_send(req)
    if res is None:
        return {"error": "MT5 did not answer: %s" % (mt5.last_error(),)}, 502
    if res.retcode != mt5.TRADE_RETCODE_DONE:
        order_log("REJECTED %s %s %s lots @ %s retcode=%s %s" % (kind, sym, lots, price, res.retcode, res.comment))
        return {"error": algo_hint(res)}, 400
    order_log("PLACED #%s %s %s %s lots @ %s sl=%s tp=%s" % (res.order, kind, sym, lots, price, sl, tp))
    return {"ok": True, "ticket": int(res.order)}, 200


def fill_mode(info):
    fm = int(getattr(info, "filling_mode", 0) or 0)
    if fm & 1:
        return mt5.ORDER_FILLING_FOK
    if fm & 2:
        return mt5.ORDER_FILLING_IOC
    return mt5.ORDER_FILLING_RETURN


def place_market(b):
    err, ai = order_guard()
    if err:
        return {"error": err}, 403
    sym = resolve_symbol(b.get("symbol", ""))
    info = mt5.symbol_info(sym) if sym else None
    if info is None:
        return {"error": "Unknown symbol."}, 400
    if not info.visible:
        mt5.symbol_select(sym, True)
    side = str(b.get("side", "")).strip().lower()
    if side not in ("buy", "sell"):
        return {"error": "Side must be buy or sell."}, 400
    try:
        lots = float(b.get("lots"))
        sl = float(b["sl"]) if b.get("sl") not in (None, "", 0) else 0.0
        tp = float(b["tp"]) if b.get("tp") not in (None, "", 0) else 0.0
    except (TypeError, ValueError):
        return {"error": "Lots must be a number."}, 400
    max_lots = float(alerts.load_cfg().get("orders", {}).get("max_lots", 1.0))
    if not (lots > 0) or lots > max_lots:
        return {"error": "Lots must be more than 0 and at most %g (max_lots in config.json)." % max_lots}, 400
    step = info.volume_step or 0.01
    lots = round(round(lots / step) * step, 8)
    if lots < info.volume_min or lots > info.volume_max:
        return {"error": "Lots must be between %g and %g for this symbol." % (info.volume_min, info.volume_max)}, 400
    tick = mt5.symbol_info_tick(sym)
    if tick is None:
        return {"error": "No price for this symbol right now."}, 503
    buy = side == "buy"
    price = tick.ask if buy else tick.bid
    if sl and ((buy and sl >= price) or (not buy and sl <= price)):
        return {"error": "Stop loss is on the wrong side of the price."}, 400
    if tp and ((buy and tp <= price) or (not buy and tp >= price)):
        return {"error": "Take profit is on the wrong side of the price."}, 400
    d = info.digits
    req = {
        "action": mt5.TRADE_ACTION_DEAL, "symbol": sym, "volume": lots,
        "type": mt5.ORDER_TYPE_BUY if buy else mt5.ORDER_TYPE_SELL, "price": price,
        "sl": round(sl, d) if sl else 0.0, "tp": round(tp, d) if tp else 0.0,
        "deviation": 20, "magic": ORDER_MAGIC, "comment": "MyDesk",
        "type_time": mt5.ORDER_TIME_GTC, "type_filling": fill_mode(info),
    }
    res = mt5.order_send(req)
    if res is None:
        return {"error": "MT5 did not answer: %s" % (mt5.last_error(),)}, 502
    if res.retcode != mt5.TRADE_RETCODE_DONE:
        order_log("REJECTED market %s %s %s lots retcode=%s %s" % (side, sym, lots, res.retcode, res.comment))
        return {"error": algo_hint(res)}, 400
    order_log("MARKET %s %s %s lots @ %s deal=%s order=%s" % (side, sym, lots, price, getattr(res, "deal", ""), res.order))
    return {"ok": True, "ticket": int(res.order)}, 200


def close_position(ticket, lots=None):
    err, ai = order_guard()
    if err:
        return {"error": err}, 403
    cur = mt5.positions_get(ticket=ticket)
    if not cur:
        return {"error": "That trade is already closed."}, 404
    p = cur[0]
    info = mt5.symbol_info(p.symbol)
    tick = mt5.symbol_info_tick(p.symbol)
    if info is None or tick is None:
        return {"error": "No price for this symbol right now."}, 503
    buy = p.type == 0
    vol = float(p.volume)
    if lots not in (None, ""):
        try:
            want = float(lots)
        except (TypeError, ValueError):
            return {"error": "Lots must be a number."}, 400
        step = info.volume_step or 0.01
        want = round(round(want / step) * step, 8)
        if want <= 0:
            return {"error": "Lots must be more than 0."}, 400
        if want > vol + 1e-9:
            return {"error": "You only have %s lots open." % vol}, 400
        if want < vol - 1e-9:
            rest = round(vol - want, 8)
            if want < info.volume_min - 1e-9 or rest < info.volume_min - 1e-9:
                return {"error": "Minimum is %s lots, and what stays open must be at least %s too." % (info.volume_min, info.volume_min)}, 400
        vol = min(want, vol)
    req = {
        "action": mt5.TRADE_ACTION_DEAL, "symbol": p.symbol, "volume": vol, "position": int(ticket),
        "type": mt5.ORDER_TYPE_SELL if buy else mt5.ORDER_TYPE_BUY, "price": tick.bid if buy else tick.ask,
        "deviation": 20, "magic": ORDER_MAGIC, "comment": "MyDesk close",
        "type_time": mt5.ORDER_TIME_GTC, "type_filling": fill_mode(info),
    }
    res = mt5.order_send(req)
    if res is None or res.retcode != mt5.TRADE_RETCODE_DONE:
        return {"error": "MT5 refused: %s" % (res.comment if res is not None else mt5.last_error())}, 400
    order_log("CLOSED %s lots of position #%s" % (vol, ticket))
    return {"ok": True}, 200


def modify_position(b):
    err, ai = order_guard()
    if err:
        return {"error": err}, 403
    try:
        ticket = int(b.get("ticket"))
        sl = float(b["sl"]) if b.get("sl") not in (None, "", 0) else 0.0
        tp = float(b["tp"]) if b.get("tp") not in (None, "", 0) else 0.0
    except (TypeError, ValueError, KeyError):
        return {"error": "Trade number, SL and TP must be numbers."}, 400
    cur = mt5.positions_get(ticket=ticket)
    if not cur:
        return {"error": "That trade is already closed."}, 404
    p = cur[0]
    info = mt5.symbol_info(p.symbol)
    tick = mt5.symbol_info_tick(p.symbol)
    if info is None or tick is None:
        return {"error": "No price for this symbol right now."}, 503
    buy = p.type == 0
    ref = tick.bid if buy else tick.ask
    mind = (info.trade_stops_level or 0) * info.point
    if sl and ((buy and sl >= ref) or (not buy and sl <= ref)):
        return {"error": "Stop loss is on the wrong side of the current price."}, 400
    if tp and ((buy and tp <= ref) or (not buy and tp >= ref)):
        return {"error": "Take profit is on the wrong side of the current price."}, 400
    if (sl and abs(ref - sl) < mind) or (tp and abs(tp - ref) < mind):
        return {"error": "SL or TP is too close to the price (minimum distance %g)." % mind}, 400
    d = info.digits
    res = mt5.order_send({"action": mt5.TRADE_ACTION_SLTP, "symbol": p.symbol, "position": ticket,
                          "sl": round(sl, d) if sl else 0.0, "tp": round(tp, d) if tp else 0.0, "magic": ORDER_MAGIC})
    if res is None or res.retcode != mt5.TRADE_RETCODE_DONE:
        return {"error": "MT5 refused: %s" % (res.comment if res is not None else mt5.last_error())}, 400
    order_log("MODIFIED position #%s sl=%s tp=%s" % (ticket, sl, tp))
    return {"ok": True}, 200


def list_orders():
    out = []
    for o in mt5.orders_get() or []:
        if o.type not in ORDER_NAMES:
            continue
        out.append({"ticket": int(o.ticket), "symbol": o.symbol, "type": ORDER_NAMES[o.type], "lots": float(o.volume_current),
                    "price": float(o.price_open), "sl": float(o.sl), "tp": float(o.tp), "time": int(o.time_setup)})
    return {"orders": out}, 200


def list_positions():
    out = []
    for p in mt5.positions_get() or []:
        out.append({"ticket": int(p.ticket), "symbol": p.symbol, "side": "BUY" if p.type == 0 else "SELL", "lots": float(p.volume),
                    "open": float(p.price_open), "price": float(p.price_current), "profit": float(p.profit),
                    "sl": float(p.sl), "tp": float(p.tp), "time": int(p.time)})
    return {"positions": out}, 200


def modify_order(body):
    try:
        ticket = int(body.get("ticket"))
        price = float(body.get("price"))
        sl = float(body["sl"]) if body.get("sl") not in (None, "", 0) else 0.0
        tp = float(body["tp"]) if body.get("tp") not in (None, "", 0) else 0.0
    except Exception:
        return {"error": "Order number, price, SL and TP must be numbers."}, 400
    err, ai = order_guard()
    if err:
        return {"error": err}, 403
    cur = mt5.orders_get(ticket=ticket)
    if not cur:
        return {"error": "That order is not pending any more."}, 404
    o = cur[0]
    info = mt5.symbol_info(o.symbol)
    tick = mt5.symbol_info_tick(o.symbol)
    if info is None or tick is None:
        return {"error": "No price for this symbol right now."}, 503
    buy = o.type in (mt5.ORDER_TYPE_BUY_LIMIT, mt5.ORDER_TYPE_BUY_STOP)
    limit = o.type in (mt5.ORDER_TYPE_BUY_LIMIT, mt5.ORDER_TYPE_SELL_LIMIT)
    mkt = tick.ask if buy else tick.bid
    if price <= 0 or (buy == limit and price >= mkt) or (buy != limit and price <= mkt):
        return {"error": "The price is on the wrong side of the market for this order type."}, 400
    if sl and ((buy and sl >= price) or (not buy and sl <= price)):
        return {"error": "Stop loss is on the wrong side of the order price."}, 400
    if tp and ((buy and tp <= price) or (not buy and tp >= price)):
        return {"error": "Take profit is on the wrong side of the order price."}, 400
    d = info.digits
    res = mt5.order_send({"action": mt5.TRADE_ACTION_MODIFY, "order": ticket, "symbol": o.symbol,
                          "price": round(price, d), "sl": round(sl, d) if sl else 0.0, "tp": round(tp, d) if tp else 0.0,
                          "type_time": o.type_time, "expiration": o.time_expiration, "magic": ORDER_MAGIC})
    if res is None or res.retcode != mt5.TRADE_RETCODE_DONE:
        return {"error": "MT5 refused: %s" % (res.comment if res is not None else mt5.last_error())}, 400
    order_log("MODIFIED pending #%s price=%s sl=%s tp=%s" % (ticket, price, sl, tp))
    return {"ok": True}, 200


def cancel_order(ticket):
    err, ai = order_guard()
    if err:
        return {"error": err}, 403
    cur = mt5.orders_get(ticket=ticket)
    if not cur:
        return {"error": "That order is not pending any more."}, 404
    res = mt5.order_send({"action": mt5.TRADE_ACTION_REMOVE, "order": ticket})
    if res is None or res.retcode != mt5.TRADE_RETCODE_DONE:
        return {"error": "MT5 refused: %s" % (res.comment if res is not None else mt5.last_error())}, 400
    order_log("CANCELLED #%s" % ticket)
    return {"ok": True}, 200


def journal_data(days=400):
    now = datetime.now()
    deals = mt5.history_deals_get(now - timedelta(days=min(max(int(days), 1), 800)), now + timedelta(days=2))
    out = []
    opens = {}
    sltp = {}
    try:
        for od in (mt5.history_orders_get(now - timedelta(days=min(max(int(days), 1), 800)), now + timedelta(days=2)) or []):
            sltp[od.ticket] = (float(od.sl), float(od.tp))
    except Exception:
        pass
    for d in sorted(deals or [], key=lambda x: x.time):
        if d.type in (mt5.DEAL_TYPE_BUY, mt5.DEAL_TYPE_SELL):
            if d.entry == mt5.DEAL_ENTRY_IN:
                if d.position_id not in opens:
                    sl, tp = sltp.get(d.order, (0.0, 0.0))
                    opens[d.position_id] = {"t": int(d.time), "pr": float(d.price), "ty": 0 if d.type == mt5.DEAL_TYPE_BUY else 1, "sl": sl, "tp": tp,
                                            "cm": float(d.commission), "fe": float(getattr(d, "fee", 0.0))}
                continue
            op = opens.get(d.position_id)
            rec = {"t": int(d.time), "o": op["t"] if op else int(d.time), "p": round(float(d.profit + d.commission + d.swap + getattr(d, "fee", 0.0)), 2),
                   "s": d.symbol, "v": float(d.volume), "g": round(float(d.profit), 2), "cp": float(d.price),
                   "cm": round(float(d.commission) + (op["cm"] if op else 0.0), 2), "sw": round(float(d.swap), 2), "fe": round(float(getattr(d, "fee", 0.0)) + (op["fe"] if op else 0.0), 2)}
            if op:
                rec.update({"ty": op["ty"], "op": op["pr"]})
                if op["sl"]:
                    rec["sl"] = op["sl"]
                if op["tp"]:
                    rec["tp"] = op["tp"]
            elif d.type in (mt5.DEAL_TYPE_BUY, mt5.DEAL_TYPE_SELL):
                rec["ty"] = 1 if d.type == mt5.DEAL_TYPE_BUY else 0
            out.append(rec)
        elif d.type == mt5.DEAL_TYPE_BALANCE:
            out.append({"t": int(d.time), "p": round(float(d.profit), 2), "k": "bal"})
    a = mt5.account_info()
    info = {"login": a.login, "name": a.name, "server": a.server, "currency": a.currency, "balance": float(a.balance)} if a else {}
    return {"deals": out, "account": info}, 200


def account_now():
    a = mt5.account_info()
    if a is None:
        return {"error": "MT5 is not logged in: %s" % (mt5.last_error(),)}, 503
    return {"login": int(a.login), "name": str(a.name or ""), "server": str(a.server), "currency": str(a.currency),
            "balance": float(a.balance), "equity": float(a.equity), "type": {0: "DEMO", 1: "CONTEST", 2: "LIVE"}.get(a.trade_mode, "LIVE"),
            "provider": str(getattr(a, "company", "") or a.server),
            "algo": bool(getattr(mt5.terminal_info(), "trade_allowed", True))}, 200


def calc_risk(b):
    """Money at risk and to gain for an order, used by the confirm window before it is placed."""
    try:
        sym, side, lots = str(b.get("symbol", ""))[:40], str(b.get("side", "")).lower(), float(b.get("lots") or 0)
        price = float(b.get("price") or 0)
        sl, tp = float(b.get("sl") or 0), float(b.get("tp") or 0)
    except Exception:
        return {"error": "Bad order."}, 400
    if side not in ("buy", "sell") or lots <= 0:
        return {"error": "Bad order."}, 400
    name = resolve_symbol(sym)
    ai = mt5.account_info()
    if ai is None or mt5.symbol_info(name) is None:
        return {"error": "MT5 is not ready."}, 503
    if price <= 0:
        t = mt5.symbol_info_tick(name)
        price = float((t.ask if side == "buy" else t.bid) if t else 0)
    kind = mt5.ORDER_TYPE_BUY if side == "buy" else mt5.ORDER_TYPE_SELL

    def pnl(to):
        if not to or not price:
            return None
        v = mt5.order_calc_profit(kind, name, lots, price, to)
        return None if v is None else round(float(v), 2)
    loss, gain = pnl(sl), pnl(tp)
    return {"risk": (abs(loss) if loss is not None else None), "reward": gain, "price": price,
            "balance": float(ai.balance), "currency": str(ai.currency),
            "type": {0: "DEMO", 1: "CONTEST", 2: "LIVE"}.get(ai.trade_mode, "LIVE")}, 200


# Functions a trading account can run. The main MT5 runs them here; extra accounts run them in their own worker.
RPC = {"place_market": place_market, "place_pending": place_pending, "close_position": close_position,
       "modify_position": modify_position, "modify_order": modify_order, "cancel_order": cancel_order,
       "list_positions": list_positions, "list_orders": list_orders, "journal_data": journal_data, "account_now": account_now,
       "calc_risk": calc_risk}


def chart_name(sym):
    """Name of the same symbol in the main (chart) MT5, so trades from XAUUSDm show on the XAUUSD chart."""
    if mt5.symbol_info(sym) is not None:
        return sym
    base = re.sub(r"(\.[A-Za-z0-9]+|[#+]|-[A-Za-z]+|[a-z]+)$", "", sym)
    if base and base != sym and mt5.symbol_info(base) is not None:
        return base
    return sym


async def run_acct(request, fn, *args):
    """Run a trading function on the account picked in the page (X-Acct header). Empty = the main MT5."""
    aid = str(request.headers.get("x-acct", "") or "").strip()
    u, adm = request.state.user["user"], is_admin(request)
    if not aid or aid == "main":
        if not adm:
            return {"error": "Add your own MT5 account in Accounts to see and place trades.", "kind": "noacct"}, 403
        return await asyncio.to_thread(RPC[fn], *args)
    a = next((x for x in acc_load() if x.get("id") == aid and acc_mine(x, u, adm)), None)
    if a is None or not a.get("path"):
        if a is not None and _PREP.get(aid) == "preparing":
            return {"error": "Your MT5 is still being set up. Try again in a minute."}, 503
        return {"error": "That trading account is not set up here any more. Pick another one in Accounts.", "kind": "noacct"}, 404
    out, code = await asyncio.to_thread(worker_call, a, fn, list(args))
    if code == 200 and fn in ("list_positions", "list_orders") and isinstance(out, dict):
        key = "positions" if fn == "list_positions" else "orders"

        def mark():
            for x in out.get(key, []):
                x["chart"] = chart_name(x.get("symbol", ""))
        await asyncio.to_thread(mark)
    return out, code


@app.get("/api/orders")
async def orders_api(request: Request):
    out, code = await run_acct(request, "list_orders")
    return JSONResponse(out, status_code=code)


@app.post("/api/orders/modify")
async def order_modify(request: Request):
    try:
        body = await request.json()
    except Exception:
        body = {}
    out, code = await run_acct(request, "modify_order", body)
    return JSONResponse(out, status_code=code)


@app.post("/api/orders/cancel")
async def order_cancel(request: Request):
    try:
        body = await request.json()
        ticket = int(body.get("ticket"))
    except Exception:
        return JSONResponse({"error": "Missing order number."}, status_code=400)
    out, code = await run_acct(request, "cancel_order", ticket)
    return JSONResponse(out, status_code=code)


@app.get("/api/positions")
async def positions_api(request: Request):
    out, code = await run_acct(request, "list_positions")
    return JSONResponse(out, status_code=code)


@app.get("/api/journal")
async def journal_api(request: Request, days: int = 400):
    out, code = await run_acct(request, "journal_data", days)
    if code != 200:
        return {"deals": [], "account": {}, "error": out.get("error", "Could not load account history.")}
    return out


@app.post("/api/positions/modify")
async def position_modify(request: Request):
    try:
        body = await request.json()
    except Exception:
        body = {}
    out, code = await run_acct(request, "modify_position", body)
    return JSONResponse(out, status_code=code)


@app.post("/api/risk")
async def risk_api(request: Request):
    try:
        body = await request.json()
    except Exception:
        body = {}
    out, code = await run_acct(request, "calc_risk", body)
    return JSONResponse(out, status_code=code)


@app.post("/api/market")
async def market_place(request: Request):
    try:
        body = await request.json()
    except Exception:
        body = {}
    out, code = await run_acct(request, "place_market", body)
    return JSONResponse(out, status_code=code)


@app.post("/api/positions/close")
async def position_close(request: Request):
    try:
        body = await request.json()
        ticket = int(body.get("ticket"))
    except Exception:
        return JSONResponse({"error": "Missing trade number."}, status_code=400)
    out, code = await run_acct(request, "close_position", ticket, body.get("lots"))
    return JSONResponse(out, status_code=code)


@app.post("/api/order")
async def order_place(request: Request):
    try:
        body = await request.json()
    except Exception:
        body = {}
    out, code = await run_acct(request, "place_pending", body)
    return JSONResponse(out, status_code=code)


# ---------- MT5 accounts ----------
# Two kinds of saved account:
#  * "switch" accounts (no path): Use logs the main MT5 into them (one at a time, chart follows).
#  * "parallel" accounts (with path): their own MT5 copy + a worker (mt5worker.py), so you can trade
#    on several accounts at the same time while the main MT5 keeps feeding the chart.
import secrets
import subprocess
import sys

ACCOUNTS_FILE = os.path.join(HERE, "accounts.json")
KEY_FILE = os.path.join(HERE, "worker.key")
WORKERS = {}  # account id -> Popen


def acc_load():
    try:
        with open(ACCOUNTS_FILE, "r", encoding="utf-8") as f:
            d = json.load(f)
            d = d if isinstance(d, list) else []
    except Exception:
        return []
    seen, fixed = set(), False
    for a in d:
        if a.get("password") and not a.get("pw"):  # old plain-text password: protect it
            a["pw"] = pw_seal(a.pop("password"))
            fixed = True
    for a in d:  # two accounts must never share an id (switch and delete work by id)
        if a.get("id") in seen:
            a["id"] = "a%d%s" % (int(time.time() * 1000), secrets.token_hex(3))
            fixed = True
        seen.add(a.get("id"))
    if fixed:
        acc_save(d)
    return d


def acc_save(lst):
    tmp = ACCOUNTS_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(lst, f, indent=1)
    os.replace(tmp, ACCOUNTS_FILE)


def worker_key():
    try:
        with open(KEY_FILE, "r", encoding="utf-8") as f:
            k = f.read().strip()
            if k:
                return k
    except Exception:
        pass
    k = secrets.token_hex(16)
    with open(KEY_FILE, "w", encoding="utf-8") as f:
        f.write(k)
    return k


# ---- passwords are never kept as plain text ----
def _dpapi(data, protect):
    """Windows' own encryption for the signed-in Windows user (the same thing browsers use for saved passwords)."""
    import ctypes
    from ctypes import wintypes

    class BLOB(ctypes.Structure):
        _fields_ = [("cbData", wintypes.DWORD), ("pbData", ctypes.POINTER(ctypes.c_char))]
    buf = ctypes.create_string_buffer(data, len(data))
    inp, out = BLOB(len(data), ctypes.cast(buf, ctypes.POINTER(ctypes.c_char))), BLOB()
    fn = ctypes.windll.crypt32.CryptProtectData if protect else ctypes.windll.crypt32.CryptUnprotectData
    if not fn(ctypes.byref(inp), None, None, None, None, 0x1, ctypes.byref(out)):
        raise OSError("Windows could not %s the password" % ("protect" if protect else "read"))
    try:
        return ctypes.string_at(out.pbData, out.cbData)
    finally:
        ctypes.windll.kernel32.LocalFree(out.pbData)


def _xor(data):
    import hashlib
    key, out = worker_key().encode(), bytearray()
    for i in range(0, len(data), 32):
        out += bytes(b ^ k for b, k in zip(data[i:i + 32], hashlib.sha256(key + i.to_bytes(4, "big")).digest()))
    return bytes(out)


def pw_seal(pw):
    import base64 as b64
    if not pw:
        return ""
    if os.name == "nt":
        try:
            return "d1:" + b64.b64encode(_dpapi(pw.encode("utf-8"), True)).decode()
        except Exception:
            pass
    return "x1:" + b64.b64encode(_xor(pw.encode("utf-8"))).decode()


def pw_open(s):
    import base64 as b64
    try:
        if s.startswith("d1:"):
            return _dpapi(b64.b64decode(s[3:]), False).decode("utf-8")
        if s.startswith("x1:"):
            return _xor(b64.b64decode(s[3:])).decode("utf-8")
    except Exception:
        return ""
    return ""


def acc_password(a):
    if a.get("pw"):
        return pw_open(a["pw"])
    return a.get("password") or ""


def acc_owner(a):
    """Who an account belongs to. Accounts saved before owners existed belong to the admin."""
    return a.get("owner") or "@admin"


def acc_mine(a, user, adm):
    o = acc_owner(a)
    return o == user or (adm and o == "@admin")


TERM_DIR = os.path.join(HERE, "terminals")
_PREP = {}  # account id -> "preparing" / error text


def mt5_template():
    """The MT5 to copy for a customer: config "mt5_template" if set, else the main MT5 that feeds the chart."""
    t = str(alerts.load_cfg().get("mt5_template") or "").strip().strip('"')
    if t:
        exe = terminal_exe(t)
        if os.path.isfile(exe):
            return os.path.dirname(exe)
    try:
        ti = mt5.terminal_info()
        return str(getattr(ti, "path", "") or "") if ti else ""
    except Exception:
        return ""


def _ini_utf16(path, text):
    with open(path, "wb") as f:
        f.write(b"\xff\xfe" + text.replace("\n", "\r\n").encode("utf-16-le"))


def mt5_copy(aid):
    """Make this customer's own MT5 (a copy of yours, without your accounts, history or settings). Returns terminal64.exe."""
    import shutil
    src, dst = mt5_template(), os.path.join(TERM_DIR, aid)
    if not src or not os.path.isfile(os.path.join(src, "terminal64.exe")):
        raise RuntimeError("No MT5 found to copy. Open your main MT5, or set \"mt5_template\" in config.json to an MT5 folder.")
    skip = {"bases", "tester", "logs", "config", "profiles", "crash", "history", "files"}
    if not os.path.isfile(os.path.join(dst, "terminal64.exe")):
        shutil.copytree(src, dst, dirs_exist_ok=True,
                        ignore=lambda d, names: [n for n in names if n.lower() in skip or n.lower().endswith(".log")])
    cdir = os.path.join(dst, "Config")
    os.makedirs(cdir, exist_ok=True)
    try:  # broker server list only (no accounts, no passwords), so it can find the customer's broker
        ti = mt5.terminal_info()
        sd = os.path.join(str(getattr(ti, "data_path", "") or ""), "config", "servers.dat")
        if os.path.isfile(sd) and not os.path.isfile(os.path.join(cdir, "servers.dat")):
            shutil.copyfile(sd, os.path.join(cdir, "servers.dat"))
    except Exception:
        pass
    ini = os.path.join(cdir, "common.ini")
    if not os.path.isfile(ini):  # Algo Trading on, and it stays on when the account changes
        _ini_utf16(ini, "[Experts]\nAllowLiveTrading=1\nAllowDllImport=0\nEnabled=1\nAccount=0\nProfile=0\n")
    return os.path.join(dst, "terminal64.exe")


def mt5_copy_remove(aid):
    """Close and delete a customer's MT5 copy (its saved login goes with it)."""
    import shutil
    dst = os.path.join(TERM_DIR, aid)
    if not os.path.isdir(dst):
        return
    if os.name == "nt":
        exe = os.path.join(dst, "terminal64.exe").replace("'", "''")
        try:
            subprocess.run(["powershell", "-NoProfile", "-Command",
                            "Get-Process terminal64 -ErrorAction SilentlyContinue | Where-Object { $_.Path -eq '%s' } | Stop-Process -Force" % exe],
                           timeout=20, creationflags=0x08000000, capture_output=True)
        except Exception:
            pass
    for _ in range(5):
        try:
            shutil.rmtree(dst)
            return
        except Exception:
            time.sleep(1)


def acc_prepare(aid):
    """Background job for a customer's new account: copy MT5, start it, log in, read the balance."""
    try:
        _PREP[aid] = "preparing"
        exe = mt5_copy(aid)
        lst = acc_load()
        a = next((x for x in lst if x.get("id") == aid), None)
        if a is None:
            return
        a["path"] = exe
        acc_save(lst)
        err = worker_start(a)
        out = None
        if not err:
            err, out = worker_wait(a, 120)
        lst = acc_load()
        a = next((x for x in lst if x.get("id") == aid), None)
        if a is None:
            return
        if err:
            a["err"] = str(err)[:300]
            _PREP[aid] = str(err)[:300]
        else:
            a.pop("err", None)
            a.update(balance=out.get("balance"), currency=out.get("currency"), type=out.get("type"),
                     provider=out.get("provider"), sync=int(time.time()))
            if out.get("login") and str(out.get("login")) != str(a.get("login")):
                a["err"] = "Could not log in to %s. Check the account ID, password and server, then add it again." % a.get("login")
            _PREP.pop(aid, None)
        acc_save(lst)
    except Exception as e:
        _PREP[aid] = "Could not set up MT5: %s" % e
        lst = acc_load()
        for x in lst:
            if x.get("id") == aid:
                x["err"] = _PREP[aid][:300]
        acc_save(lst)


def acc_kind(ai):
    return {0: "DEMO", 1: "CONTEST", 2: "LIVE"}.get(getattr(ai, "trade_mode", 2), "LIVE")


def acc_public(a):
    out = {k: a.get(k) for k in ("id", "name", "login", "server", "type", "provider", "balance", "currency", "sync", "used")}
    out["parallel"] = bool(a.get("path")) or bool(a.get("owner"))
    out["path"] = "" if a.get("owner") else (a.get("path") or "")
    out["nopw"] = not a.get("password") and not a.get("pw") and not a.get("path")
    out["live_ok"] = bool(a.get("live_ok"))
    out["own"] = bool(a.get("owner"))
    st = _PREP.get(a.get("id"))
    out["status"] = "preparing" if st == "preparing" else ("error" if (st or a.get("err")) else "ready")
    if st and st != "preparing" or a.get("err"):
        out["err"] = (st if st and st != "preparing" else a.get("err"))
    return out


def acc_login(a):
    """Log the MAIN MT5 terminal into a saved account. Returns (None, account_info) or (error, None).
    With no password saved here, MT5 uses the password it remembers ("Save password" in MT5)."""
    pw = acc_password(a)
    try:
        if pw:
            ok = mt5.login(int(a["login"]), password=pw, server=a["server"])
        else:
            ok = mt5.login(int(a["login"]), server=a["server"])
    except Exception as e:
        return "Could not log in: %s" % e, None
    if not ok:
        if not pw:
            return ("MT5 has no saved password for %s. Press Add Account and enter it again with the password."
                    % a.get("login")), None
        return "MT5 refused the login: %s" % (mt5.last_error(),), None
    ai = mt5.account_info()
    if ai is None:
        return "Logged in, but MT5 gave no account info.", None
    return None, ai


def acc_fill(a, ai):
    a.update(type=acc_kind(ai), provider=str(getattr(ai, "company", "") or a.get("server", "")), balance=float(ai.balance),
             currency=str(ai.currency), sync=int(time.time()))


def acc_skip():
    """Logins you removed from the list on purpose, so auto-save does not bring them back."""
    return {str(x) for x in alerts.load_cfg().get("acc_skip", [])}


def acc_skip_set(login, on):
    cfg = alerts.load_cfg()
    s = {str(x) for x in cfg.get("acc_skip", [])}
    (s.add if on else s.discard)(str(login))
    cfg["acc_skip"] = sorted(s)
    alerts.save_cfg(cfg)


def acc_autosave(lst=None):
    """Save the account MT5 is logged in to, so it never drops off the list when you switch.
    No password is stored for it: switching back uses the password MT5 remembers."""
    lst = acc_load() if lst is None else lst
    try:
        ai = mt5.account_info()
    except Exception:
        ai = None
    if not ai or not getattr(ai, "login", None):
        return lst
    login = int(ai.login)
    for a in lst:
        if str(a.get("login")) == str(login) and not a.get("path"):
            return lst
    if str(login) in acc_skip():
        return lst
    a = {"id": "a%d%s" % (int(time.time() * 1000), secrets.token_hex(3)), "name": str(ai.name or login), "login": login,
         "server": str(ai.server), "auto": True, "used": int(time.time())}
    acc_fill(a, ai)
    lst.append(a)
    acc_save(lst)
    return lst


def acc_back(before, lst):
    """After a failed login, put MT5 back on the account it was on, so the chart keeps its prices."""
    if not before:
        return
    try:
        cur = mt5.account_info()
        if cur and int(cur.login) == int(before.login):
            return
        a = next((x for x in lst if str(x.get("login")) == str(before.login) and not x.get("path")), None)
        acc_login(a or {"login": int(before.login), "server": str(before.server)})
    except Exception:
        pass


def terminal_exe(path):
    p = str(path or "").strip().strip('"')
    if p and os.path.isdir(p):
        p = os.path.join(p, "terminal64.exe")
    return p


def worker_call(a, fn, args=None, timeout=25):
    """Ask an account's worker to run fn. Returns (out, code)."""
    body = json.dumps({"fn": fn, "args": args or []}).encode()
    req = urllib.request.Request("http://127.0.0.1:%d/call" % int(a.get("port", 0)), data=body,
                                 headers={"Content-Type": "application/json", "X-Key": worker_key()})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            d = json.loads(r.read().decode() or "{}")
    except urllib.error.HTTPError as e:
        try:
            d = json.loads(e.read().decode() or "{}")
        except Exception:
            d = {"out": {"error": "Worker error %s" % e.code}, "code": e.code}
    except Exception:
        return {"error": "The MT5 copy for %s is not running. Press Start in Accounts (or open that MT5)." % (a.get("name") or a.get("login"))}, 503
    out, code = d.get("out", {}), int(d.get("code", 500))
    return out, code


def worker_alive(a):
    out, code = worker_call(a, "account_now", [], timeout=4)
    return code == 200, out


def free_worker_port(port):
    """A worker left over from before (stuck, or from an older server run) can hold the port, and the new one then
    fails with WinError 10013. Stop it, but only when it really is one of our mt5worker.py processes."""
    if os.name != "nt" or not port:
        return
    try:
        import subprocess as sp
        ns = sp.run(["netstat", "-ano", "-p", "tcp"], capture_output=True, text=True, timeout=10, creationflags=0x08000000).stdout
        pids = set()
        for ln in ns.splitlines():
            p = ln.split()
            if len(p) >= 5 and p[1].endswith(":%d" % port) and p[3] == "LISTENING":
                pids.add(p[4])
        for pid in pids:
            if not pid.isdigit() or int(pid) == os.getpid():
                continue
            cl = sp.run(["powershell", "-NoProfile", "-Command",
                         "(Get-CimInstance Win32_Process -Filter 'ProcessId=%s').CommandLine" % pid],
                        capture_output=True, text=True, timeout=15, creationflags=0x08000000).stdout
            if "mt5worker.py" in cl:
                sp.run(["taskkill", "/PID", pid, "/F"], capture_output=True, timeout=10, creationflags=0x08000000)
        time.sleep(1.0)
    except Exception:
        pass


def worker_start(a):
    """Start (or restart) the worker for a parallel account."""
    old = WORKERS.get(a["id"])
    if old is not None and old.poll() is None:
        ok, _ = worker_alive(a)
        if ok:
            return None
        old.terminate()
    ok, _ = worker_alive(a)
    if ok:  # an older worker from before a server restart is still running
        return None
    free_worker_port(int(a.get("port") or 0))
    exe = terminal_exe(a.get("path"))
    if not os.path.isfile(exe):
        return "terminal64.exe not found at %s" % exe
    os.makedirs(os.path.join(HERE, "logs"), exist_ok=True)
    logf = open(os.path.join(HERE, "logs", "worker-%s.log" % a["id"]), "a", encoding="utf-8")
    flags = 0x08000000 if os.name == "nt" else 0  # no console window on Windows
    WORKERS[a["id"]] = subprocess.Popen([sys.executable, os.path.join(HERE, "mt5worker.py"), "--id", a["id"], "--port", str(a["port"])],
                                        cwd=HERE, stdout=logf, stderr=subprocess.STDOUT, creationflags=flags)
    return None


def worker_wait(a, secs=60):
    end = time.time() + secs
    last = {}
    while time.time() < end:
        ok, out = worker_alive(a)
        if ok:
            return None, out
        last = out
        p = WORKERS.get(a["id"])
        if p is not None and p.poll() is not None:
            break
        time.sleep(1.5)
    tail = ""
    try:
        with open(os.path.join(HERE, "logs", "worker-%s.log" % a["id"]), "r", encoding="utf-8") as f:
            tail = f.read()[-400:].strip().splitlines()[-1]
    except Exception:
        pass
    return (tail or (last or {}).get("error") or "The MT5 copy did not answer in time."), None


def worker_stop(aid):
    p = WORKERS.pop(aid, None)
    if p is not None and p.poll() is None:
        p.terminate()


def workers_start_all():
    for a in acc_load():
        if a.get("path"):
            try:
                worker_start(a)
            except Exception as e:
                print("worker", a.get("id"), e)


def workers_stop_all():
    for aid in list(WORKERS):
        worker_stop(aid)


WORKER_BASE = 8901  # this copy's MT5 workers use their own ports, so several My Desk copies can run together


def next_port(lst):
    used = {int(x.get("port", 0) or 0) for x in lst}
    p = WORKER_BASE
    while p in used:
        p += 1
    return p


def user_accounts(user):
    """A customer's own MT5 accounts, with live status from their MT5 copy."""
    lst, out, changed = acc_load(), [], False
    for a in lst:
        if acc_owner(a) != user:
            continue
        pa = acc_public(a)
        pa["running"] = False
        if a.get("path") and pa["status"] != "preparing":
            ok, info = worker_alive(a)
            pa["running"] = ok
            if ok:
                pa.update(balance=info.get("balance"), currency=info.get("currency"), type=info.get("type"),
                          provider=info.get("provider"), sync=int(time.time()), algo=info.get("algo", True))
                if info.get("login") and str(info.get("login")) != str(a.get("login")):
                    pa["warn"] = "Not logged in to %s yet. Press Start, or remove and add it again." % a.get("login")
                a.update(balance=pa["balance"], currency=pa["currency"], type=pa["type"], provider=pa["provider"], sync=pa["sync"])
                changed = True
        out.append(pa)
    if changed:
        acc_save(lst)
    return {"accounts": out, "current": None, "own": True}


@app.get("/api/accounts")
async def accounts_api(request: Request):
    if not is_admin(request):
        return await asyncio.to_thread(user_accounts, request.state.user["user"])

    def work():
        saved = acc_autosave()
        lst = []
        ai = mt5.account_info()
        cur = int(ai.login) if ai else None
        changed = False
        for a in saved:
            if acc_owner(a) != "@admin":
                continue  # customers' own accounts are private to them
            pa = acc_public(a)
            if a.get("path"):
                ok, out = worker_alive(a)
                pa["running"] = ok
                if ok:
                    pa.update(balance=out.get("balance"), currency=out.get("currency"), type=out.get("type"), provider=out.get("provider"), sync=int(time.time()), algo=out.get("algo", True))
                    if out.get("login") and str(out.get("login")) != str(a.get("login")):
                        pa["warn"] = "This MT5 copy is logged in to %s, not %s." % (out.get("login"), a.get("login"))
                    a.update(balance=pa["balance"], currency=pa["currency"], type=pa["type"], provider=pa["provider"], sync=pa["sync"])
                    changed = True
            elif ai and str(a.get("login")) == str(cur):
                pa.update(balance=float(ai.balance), currency=str(ai.currency), sync=int(time.time()), main=True,
                          algo=bool(getattr(mt5.terminal_info(), "trade_allowed", True)))
            lst.append(pa)
        if changed:
            acc_save(saved)
        if ai and not any(x.get("main") for x in lst):
            lst.insert(0, {"id": "terminal", "name": str(ai.name or ""), "login": cur, "server": str(ai.server), "type": acc_kind(ai),
                           "provider": str(getattr(ai, "company", "") or ai.server), "balance": float(ai.balance),
                           "currency": str(ai.currency), "sync": int(time.time()), "terminal": True, "main": True, "parallel": False})
        return {"accounts": lst, "current": cur}

    return await asyncio.to_thread(work)


def user_add_account(user, login, pw, srv, name):
    cfg = alerts.load_cfg()
    per, total = int(cfg.get("max_user_accounts", 3)), int(cfg.get("max_mt5_copies", 15))
    with ACC_LOCK:
        lst = acc_load()
        mine = [a for a in lst if acc_owner(a) == user]
        if any(str(a.get("login")) == str(login) for a in mine):
            return {"error": "This account is already in your list."}, 400
        if len(mine) >= per:
            return {"error": "You can add up to %d accounts. Remove one first." % per}, 400
        if sum(1 for a in lst if a.get("owner")) >= total:
            return {"error": "No free MT5 places right now. Please contact us."}, 400
        a = {"id": "a%d%s" % (int(time.time() * 1000), secrets.token_hex(3)), "owner": user, "name": name or str(login),
             "login": login, "server": srv, "pw": pw_seal(pw), "port": next_port(lst), "used": int(time.time())}
        lst.append(a)
        acc_save(lst)
    _PREP[a["id"]] = "preparing"
    threading.Thread(target=acc_prepare, args=(a["id"],), daemon=True).start()
    return {"ok": True, "preparing": True, "account": acc_public(a)}, 200


ACC_LOCK = threading.Lock()


def acc_remove_user(user):
    """A deleted user's MT5 accounts: stop their workers and delete their MT5 copies."""
    with ACC_LOCK:
        lst = acc_load()
        gone = [a for a in lst if a.get("owner") == user]
        if not gone:
            return 0
        acc_save([a for a in lst if a.get("owner") != user])
    for a in gone:
        worker_stop(a["id"])
        try:
            mt5_copy_remove(a["id"])
        except Exception as e:
            print("remove copy", a["id"], e)
        _PREP.pop(a["id"], None)
    return len(gone)


@app.post("/api/accounts")
async def accounts_add(request: Request):
    if not is_admin(request):
        try:
            b = await request.json()
            srv, login, pw = str(b.get("server", "")).strip(), int(str(b.get("login", "")).strip()), str(b.get("password", ""))
            name = str(b.get("name", "")).strip()[:50]
            if not srv or not pw or len(srv) > 80:
                raise ValueError
        except Exception:
            return JSONResponse({"error": "Server, account ID (numbers) and password are needed."}, status_code=400)
        out, code = await asyncio.to_thread(user_add_account, request.state.user["user"], login, pw, srv, name)
        return JSONResponse(out, status_code=code)
    try:
        b = await request.json()
        srv = str(b.get("server", "")).strip()
        login = int(str(b.get("login", "")).strip())
        pw = str(b.get("password", ""))
        name = str(b.get("name", "")).strip()[:50]
        path = str(b.get("path", "")).strip().strip('"')
        if not srv or (not pw and not path):
            raise ValueError
    except Exception:
        return JSONResponse({"error": "Server, account ID (numbers) and password are needed (password can be empty when you give an MT5 folder)."}, status_code=400)

    def work():
        before = mt5.account_info()
        lst = [x for x in acc_autosave() if x.get("owner") or str(x.get("login")) != str(login)]  # customers' own accounts stay
        a = {"id": "a%d%s" % (int(time.time() * 1000), secrets.token_hex(3)), "name": name, "login": login, "server": srv}
        if pw:
            a["pw"] = pw_seal(pw)
        if path:
            exe = terminal_exe(path)
            if not os.path.isfile(exe):
                return {"error": "No terminal64.exe in that folder: %s" % exe}, 400
            a.update(path=exe, port=next_port(lst))
            lst.append(a)
            acc_save(lst)
            err = worker_start(a)
            if not err:
                err, out = worker_wait(a)
            if err:
                return {"error": "Saved, but this MT5 copy did not connect yet: %s" % err, "saved": True}, 400
            a.update(name=name or out.get("name") or str(login), balance=out.get("balance"), currency=out.get("currency"),
                     type=out.get("type"), provider=out.get("provider"), sync=int(time.time()))
            acc_save(lst)
            if str(out.get("login")) != str(login):
                return {"error": "Saved, but that MT5 copy is logged in to %s, not %s. Log it in to %s and press Start." % (out.get("login"), login, login), "saved": True}, 400
            return {"ok": True, "account": acc_public(a)}, 200
        err, ai = acc_login(a)
        if err:
            acc_back(before, lst)
            _acct["t"] = 0
            return {"error": err + " Nothing was changed: MT5 is back on your previous account."}, 400
        a["name"] = name or str(ai.name or login)
        acc_fill(a, ai)
        a["used"] = int(time.time())
        _acct["t"] = 0
        lst.append(a)
        acc_save(lst)
        acc_skip_set(login, False)
        return {"ok": True, "account": acc_public(a)}, 200

    out, code = await asyncio.to_thread(work)
    return JSONResponse(out, status_code=code)


@app.post("/api/accounts/start")
async def accounts_start(request: Request):
    b = await request.json()
    u, adm = request.state.user["user"], is_admin(request)

    def work():
        a = next((x for x in acc_load() if x.get("id") == b.get("id") and acc_mine(x, u, adm)), None)
        if a is not None and a.get("owner") and not a.get("path") and _PREP.get(a["id"]) != "preparing":
            _PREP[a["id"]] = "preparing"  # the copy was never made (or failed): try the whole setup again
            threading.Thread(target=acc_prepare, args=(a["id"],), daemon=True).start()
            return {"ok": True, "preparing": True}, 200
        if a is not None and not a.get("path"):
            a = None
        if a is None:
            return {"error": "Not a parallel account."}, 404
        worker_stop(a["id"])
        err = worker_start(a)
        if not err:
            err, _ = worker_wait(a)
        return ({"error": err}, 400) if err else ({"ok": True}, 200)

    out, code = await asyncio.to_thread(work)
    return JSONResponse(out, status_code=code)


@app.post("/api/accounts/sync")
async def accounts_sync(request: Request):
    """Switch accounts: log the main MT5 into one saved account (or refresh all, then go back)."""
    if not is_admin(request):
        return JSONResponse({"error": "admin only"}, status_code=403)
    b = await request.json()
    target = b.get("id")
    keep = bool(b.get("all"))

    def work():
        lst = acc_autosave()
        before = mt5.account_info()
        bl = int(before.login) if before else None
        errs = []
        todo = [a for a in lst if not a.get("path") and not a.get("owner") and (keep or a.get("id") == target)]
        if not todo and not keep:
            return {"error": "That account is not saved here. Use Add Account to save it."}, 404
        for a in todo:
            err, ai = acc_login(a)
            if err:
                errs.append("%s: %s" % (a.get("name") or a.get("login"), err))
            else:
                acc_fill(a, ai)
                if not keep:
                    a["used"] = int(time.time())
        _acct["t"] = 0
        if keep and bl is not None and todo:
            back = next((a for a in lst if str(a.get("login")) == str(bl) and not a.get("path")), None)
            if back:
                acc_login(back)
        elif errs:
            acc_back(before, lst)
        acc_save(lst)
        return ({"ok": True, "errors": errs}, 200)

    out, code = await asyncio.to_thread(work)
    return JSONResponse(out, status_code=code)


@app.post("/api/accounts/delete")
async def accounts_delete(request: Request):
    b = await request.json()
    u, adm = request.state.user["user"], is_admin(request)

    def work():
        with ACC_LOCK:
            old = acc_load()
            gone = [a for a in old if a.get("id") == b.get("id") and acc_mine(a, u, adm)]
            if not gone:
                return {"error": "Account not found."}, 404
            worker_stop(b.get("id"))
            acc_save([a for a in old if a.get("id") != b.get("id")])
        for a in gone:
            if a.get("owner"):
                mt5_copy_remove(a["id"])  # their MT5 copy and its saved login are deleted too
                _PREP.pop(a["id"], None)
            elif not a.get("path"):
                acc_skip_set(a.get("login"), True)
        return {"ok": True}, 200

    out, code = await asyncio.to_thread(work)
    return JSONResponse(out, status_code=code)


@app.post("/api/accounts/live")
async def accounts_live(request: Request):
    """Switch live (real money) trading on or off for one of YOUR accounts."""
    try:
        b = await request.json()
    except Exception:
        b = {}
    u, adm = request.state.user["user"], is_admin(request)
    on = bool(b.get("on"))
    if on and b.get("confirm") != "I understand":
        return JSONResponse({"error": "Please confirm that this account trades real money."}, status_code=400)
    with ACC_LOCK:
        lst = acc_load()
        a = next((x for x in lst if x.get("id") == b.get("id") and acc_mine(x, u, adm)), None)
        if a is None:
            return JSONResponse({"error": "Account not found."}, status_code=404)
        a["live_ok"] = on
        acc_save(lst)
    return {"ok": True, "live_ok": on}


# ---------- plans and payments (ABA KHQR, you approve each payment by hand) ----------
import base64
import calendar
import threading

PAY_FILE = os.path.join(HERE, "payments.json")
RECEIPT_DIR = os.path.join(HERE, "receipts")
QR_FILE = os.path.join(HERE, "pay_qr.png")
# Backup copy of the ABA QR picture, used when pay_qr.png is missing from the folder.
# A pay_qr.png file next to server.py always wins, so you can change the QR by replacing that file.
QR_BACKUP_B64 = (
    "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"
    "noiIiIiIiKhGGMgTERERERER1QgDeSIiIiIiIqIaYSBPREREREREVCMM5ImIiIiIiIhqhIE8ERERERERUY0wkCciIiIiIiKqEQbyRERERERERDXCQJ6IiIiI"
    "iIioRhjIExEREREREdUIA3kiIiIiIiKiGmEgT0RERERERFQjDOSJiIiIiIiIaoSBPBEREREREVGNMJAnIiIiIiIiqhEG8kREjMHkwgAAIABJREFUREREREQ1"
    "wkCeiIiIiIiIqEYYyBMRERERERHVCAN5IiIiIiIiohphIE9ERERERERUIwzkiYiIiIiIiGqEgTwRERERERFRjTCQJyIiIiIiIqoRBvJERERERERENcJAnoiI"
    "iIiIiKhGGMgTERERERER1QgDeSIiIiIiIqIaYSBPREREREREVCMM5ImIiIiIiIhqhIE8ERERERERUY0wkCciIiIiIiKqEQbyRERERERERDXCQJ6IiIiIiIio"
    "RhjIExEREREREdUIA3kiIiIiIiKiGmEgT0RERERERFQjDOSJiIiIiIiIaoSBPBEREREREVGNMJAnIiIiIiIiqhEG8kREREREREQ1wkCeiIiIiIiIqEYYyBMR"
    "ERERERHVCAN5IiIiIiIiohphIE9ERERERERUIwzkiYiIiIiIiGqEgTwRERERERFRjTCQJyIiIiIiIqoRBvJERERERERENcJAnoiIiIiIiKhGGMgTERERERER"
    "1QgDeSIiIiIiIqIaYSBPREREREREVCMM5ImIiIiIiIhqhIE8ERERERERUY0wkCciIiIiIiKqEQbyRERERERERDXCQJ6IiIiIiIioRhjIExEREREREdUIA3ki"
    "IiIiIiKiGmEgT0RERERERFQjDOSJiIiIiIiIaoSBPBEREREREVGNMJAnIiIiIiIiqhEG8kREREREREQ1wkCeiIiIiIiIqEYYyBMRERERERHVCAN5IiIiIiIi"
    "ohphIE9ERERERERUIwzkiYiIiIiIiGqEgTwRERERERFRjTCQJyIiIiIiIqoRBvJERERERERENcJAnoiIiIiIiKhGGMgTERERERER1QgDeSIiIiIiIqIaYSBP"
    "REREREREVCMM5ImIiIiIiIhqhIE8ERERERERUY0wkCciIiIiIiKqEQbyRERERERERDXCQJ6IiIiIiIioRhjIExEREREREdUIA3kiIiIiIiKiGmEgT0RERERE"
    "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"
    "AADwqUDfvur10EMKDBiQ7lIAbEUEeQAAAMDHAn37qu+//kU3e6ALIcgDAAAAPhcYOFCF998vp1evdJcCYCsgyAMAAACdQMbw4er9+OMKbLNNuksB0M4I8gAA"
    "AEAnkbH77iq47TZa5oFOjiAPAAAAdCJZo0ap11//Kic/P92lAGgnBHkAAACgk8ncf3/l33yznLy8dJcCoB0Q5AEAAIBOKOfYY1X48MNycnLSXQqAFCPIAwAA"
    "AJ1U1gEHqOe110oZGekuBUAKEeQBAACAzspxlHvaaeo1bZoUDKa7GgApQpAHAAAAOrmsww9Xz2uukYxJdykAUoAgDwAAAHRyJhhU3oQJyr7iCikQSHc5ANqI"
    "/jUAAABAF5Hxy1+qdu3adJcBoI1okQcAAAC6CJORoeB556W7DABtRJAHAAAAAMBHCPIAAAAAAPgIQR4AAAAAAB8hyAMAAAAA4CMEeQAAAAAAfIQgDwAAAACA"
    "jxDkAQAAAADwEYI8AAAAAAA+QpAHAAAAAMBHCPIAOqSioiI9/vjjOuOMM7T33nuroKBAO+ywgw499FBdeumlevnll1VVVdWsfYXDYe29994yxsgYow8//LBZ"
    "zxswYICMMerZs6d+/PHHFtU/Y8aM+PHuvvvuRo/HHjvqqKOadR5XXHFF/DlPPvnkFrdv7Tm3Z11ffvml7rjjDo0bN0677rqrunfvroEDB2r//ffXBRdcoBkz"
    "ZmjNmjXNqrOpmjf11a9fPx188MG6/PLL9cknn2xxH3PmzNniMRctWpT0nKKioi0+p63vSXNrAwAAnR9BHkCH88ILL2ivvfbS6aefrhkzZmjBggUqKirSt99+"
    "q7lz5+rPf/6zxowZo6FDh+qFF17Y4v5ee+01LViwIH572rRpLaqnpKREd955Z7O3Lysr03XXXdesbWfOnKmrr766RfU0R1vPOZV1FRcX6/zzz9fQoUM1adIk"
    "Pffcc1qyZInKysq0cuVKvf/++7r//vt1xhlnaODAgbryyiubfZGmOdasWaO3335bN998s0aMGKGbb75Z1tqU7b+52vqeAAAAxATTXQAAJHrxxRd1wgknxG+P"
    "GDFCJ554ovr166eamhp99913evXVV7Vo0SJ9++23mj17to4//vhN7s9a26hF/JFHHtGUKVM0ePDgZtd1++2369e//rWGDh26xW0ffPBBLV++vEX73nvvvXXK"
    "Kac0+zmbk8pzbmtdy5Yt04knnqjPPvssft/PfvYzjRo1Sr169VJtba1+/PFHzZ49W2+//bbq6uo0Z84cXX/99a063uWXX65dd901fjscDmvVqlV66aWX9P77"
    "78e3GTRoUMpe7+ZI1XsCAAAgEeQBdCCVlZWaNGlS/Paf//xnXXzxxQoGk39V3XrrrZo9e7amTJmiM888c7P7fPfdd/Xaa69Jki655BLddtttkqSHHnpIt956"
    "a4vqu+GGG7bYfXz16tW64YYbWrRfSTrnnHM0bNgw7bHHHi1+bkOpPOe21FVRUaEJEybEQ/zw4cP1yCOPaN99921y+wULFuj666/X6aefLsdpXYexI488UqNG"
    "jWp0/6WXXqrJkyfHe1bccMMNOvnkk2WMadVxWiqV7wkAAABd6wF0GAsXLtSyZcskSYMGDWoyxEuS4zg6/PDD9eabb2rEiBGb3edf/vIXSVKPHj00ZcoUnXXW"
    "WZKk++67T6tXr25RfU899ZTmzZu32W3uuuuuZo2XbqisrEzjx4/Xhg0bWvzchlJ5zm2p66677oq/Xr1799ZLL720yRAveb0vnn32WR133HEtPtaWBIPBpItE"
    "X3zxhVauXJny42xKKt8TAAAAgjyADmPVqlXxfweDwSZDfKKcnJzNPv7ll1/qiSeekOS1LBcUFGjChAmSvNb/xx57rMU1XnPNNYpEIk0+tnjxYt1xxx0t3ueQ"
    "IUMkeROoXXjhhQqHwy3eR0wqz7ktdVVWVibNK3DZZZdp0KBBW3ye4zhbfN9bq1+/fgqFQvHbpaWl7XKchtrjcwgAALo2gjyADqOwsDD+72XLlmnatGmbDM3N"
    "8be//S3+79NOO02SdNBBB8Vbhe+66y6VlJQ0a18TJ06UJM2ePVv//ve/m9zmpptuUl1dnSTpvPPOa3adf//739W3b19JXqv/XXfd1eznNpTKc25LXfPnz09q"
    "xT/mmGOa/dz2smrVqvj7I0ndu3ffKsdN5XsCAAAgEeQBdCD77LOPdtppp/jt8847TyNGjNCVV16p5557TosXL04KYpvzww8/xGcFP+aYY+JjvB3H0fnnny/J"
    "C3b//Oc/m7W/KVOmxC80XH311Y1mVX/33XfjLauTJk3S/vvv36z9StLgwYOTWmUvueQSvf76681+fkyqz7ktdS1ZsiT+77y8PO28887Nel57CYfDuv322+O3"
    "hw8frgEDBjS57cyZM/XYY49t9us///lPs46b6vcEAABAYrI7AB1ITk6Opk+frmOPPTbeQrlo0SItWrQovk1hYaHGjBmjsWPH6uijj07qKp1o+vTpqq6uluR1"
    "Z050wgknqLCwUBs2bNDUqVN1xhlnKDMzc7O19evXT9dee60uvPBCffHFF3r00Ud17rnnSpJc140vN1dYWKg//vGP8YnNmuuoo47SbbfdpksuuUSSdNZZZ+mt"
    "t95qVnf0mFSfc1vq2rhxY/zfAwYMUCAQaLTN+eefHx873tA777yjAw44YIv1NTRz5kytWLEifjsSiWjVqlV68cUX47PWS9IVV1yxyYnubrrpphYfd1Pa4z0B"
    "AACgRR5Ah3LIIYfo/fff18SJE5sM6Rs2bNCjjz6q448/Xocffri++eabRtsUFRXpnnvukSTttNNOGj16dNLjPXr0iIfwxYsXN7t1deLEidp9990lSddee63W"
    "r18vSXr55Zf16quvxu/v169fM8822cUXX6zx48dL8lpyf/3rX6uysrJZz22vc25tXelYp13yQviZZ54Z/5owYYKuuOKKpBB/00036Ve/+lW719Ke7wkAAOja"
    "CPIAOpxdd91VDz30kFavXq2ZM2dq6tSpOu2007TtttsmbTdv3jyNGzeuUTf3p59+WuvWrZMkXXDBBU22csaCqSTdeeedcl13i3VlZ2frxhtvlCStWbNG9913"
    "n2pqanTNNddI8rprxyYxa41AIKB77rlHI0eOlCTNmTNHl19+ebNCcXudc2vrys/Pj/975cqVTc51cNJJJ+nRRx+Nf/32t79tVj0tVVhYqAMOOEBTpkzR/Pnz"
    "ddlll2122bnZs2fLWrvZr4ULF27xuO35ngAAgK6NIA+gwyooKNARRxyhP/zhD3r88cf17bffav78+UnhZ8GCBZo9e3b8dlVVVdLM8RdffLGMMY2+YjOyS9Lb"
    "b7+dtI/NGTNmjI499lhJ3nr21113nRYsWCBJuvHGG7c4k/6W5Ofna8aMGfHx+HfffbdmzJix2ee09zm3pq7EMfFlZWXxZQUTjRo1SmeccUb8qzVd6RtqKoSv"
    "X79e77zzjm6++eYtLleYKlvjPQEAAF0XQR6AbwSDQY0YMUKPPPKI9tprr/j9iWOiX3jhhSZD45bce++9zdrOGKPrr79eklRdXa2bb75ZknT00UdrzJgxLT5u"
    "U4YMGaJHHnkkfvu8887TO++8s8nt2/ucW1PXyJEjlZeXF7/98ssvt7g+P9ta7wkAAOiamOwOQIeyZs2a+JJnmxIKhZKWquvdu7ckb2KzxCXSzjnnHOXm5m52"
    "Xy+++KKWLVumF154QR9//HG8+/jm7LXXXvr973+fdKw//elPcpzUXRs97rjj9Kc//UlXXXWVKisrNWfOnCa321rn3NK68vLydNFFF8WHItx00006/vjjk1Yl"
    "6Ky29nsCAAC6HoI8gA5j1apVGjJkiKZMmaLTTjtNAwcObHK7mTNnatasWZKkrKws7bfffpKkWbNmxSc1GzVqlB544IHNjoWWpF122SU+4di0adP04IMPNqvW"
    "yZMn69FHH1VRUZEuuOCCdgleU6ZM0cKFC/XMM89scputec4tqUvylqt75ZVXtGDBAm3YsEHHHnusHnroIR144IFNbt9Zxoen4z0BAABdC0EeQIfx3HPPqaSk"
    "RJdddpkuu+wyHXnkkTrggAPUt29f5eTkqLS0VB988IGeeOKJ+HOuv/76eOC/++674/efc845WwxPkjRu3DhdcsklKisr00MPPaRLL720WWue9+/fX++//75K"
    "S0u14447tuJstywYDOovf/mLvvrqq6Ql+BJtzXNuSV2SNyv7Y489phNOOEHLly/Xl19+qYMOOkiHHXaYDjvsMPXp00fWWq1bt04ffPBBi5fs66ja8z2ZPHmy"
    "CgoKNruvJ554IqnHCgAA6HwI8gA6jD333FOHHHKI5s2bJ8lreZ85c2aT2+bk5OiGG27Q73//e0nSBx98oFdeeUWS1Ldv32aPV+/Vq5fOPvtsTZ06VZL08MMP"
    "x8e9b8ngwYObtV1b9OrVS48//rgOPvhglZWVJT2WjnNuTl2Jhg8frnfeeUeTJk3S448/Lkl644039MYbb2zyOaFQyLfrqbf3e/Lhhx9ucV/hcLgFFQMAAD9i"
    "sjsAHcbBBx+sN998U59++qnuvvtunXnmmRo5cqS23XZb9ejRQ7vvvrvGjh2r++67T19++WV8JnBJeuCBB+L7Oe+889StW7dmH/eMM86I//uee+7RmjVrUndS"
    "KbDHHnvo4YcfbnR/us95U3U11KdPH82YMUPz58/XLbfcEh8rn5OTo8LCQg0dOlQnnniirrzySj3//PNauXKl9t577xbX0xGk+z0BAABdg6moqNjyAsUAOqzy"
    "8nJlZ2cnzRAOAADQlLKyMlVVVbXoQiOAjocWeQAAAAAAfIQgDwAAAACAjxDkAQAAAADwEYI8AAAAAAA+QpAHAOD/s3fn8VVUd//AP3P3rGQlCfumiIIICIhC"
    "caGopX1s9bFaqVqttuqjtm614l7BDeuj+FKf+mi1j9St1lJF3OuCWsCggICAK1sSCNmXm7v//uB187tJ5sxM7sydnEk+73+uYeaebc5c53vOzBwiIiIiB2Eg"
    "T0REREREROQgDOSJiIiIiIiIHISBPBEREREREZGDMJAnIiIiIiIichAG8kREREREREQOwkCeiIiIiIiIyEEYyBMRERERERE5CAN5IiIiIiIiIgdhIE9ERERE"
    "RETkIAzkiYiIiIiIiByEgTwRERERERGRgzCQJyIiIiIiInIQBvJEREREREREDsJAnoiIiIiIiMhBGMgTEREREREROQgDeSIiIiIiIiIHYSBPRERERERE5CAM"
    "5ImIiIiIiIgchIE8ERERERERkYMwkCciIiIiIiJyEAbyRERERERERA7CQJ6IiIiIiIjIQRjIExERERERETkIA3kiIiIiIiIiB2EgT0REREREROQgDOSJiIiI"
    "iIiIHISBPBEREREREZGDMJAnIiIiIiIichAG8kREREREREQOwkCeiIiIiIiIyEEYyBMRERERERE5CAN5IiIiIiIiIgdhIE9ERERERETkIAzkiYiIiIiIiByE"
    "gTwRERERERGRgzCQJyIiIiIiInIQBvJEREREREREDsJAnoiIiIiIiMhBGMgTEREREREROQgDeSIiIiIiIiIH8fR1AYjIvMbGRtTU1OjuV1RUhOLiYt396urq"
    "UF9fz/SYHtNjekyP6TG9fpZeIBCA3+/X/S4RyY0z8kREREREREQOwkCeiIiIiIiIyEGUtra2RF8XgojS19raiqysLOTl5fV1UYiIiEhyLS0tCAaDyM3N7eui"
    "EJEJnJEnIiIiIiIichAG8kREREREREQOwkCeiIiIiIiIyEEYyBMRERERERE5CAN5IiIiIiIiIgdhIE9ERERERETkIAzkiYiIiIiIiByEgTwRERERERGRgzCQ"
    "JyIiIiIiInIQBvJEREREREREDsJAnoiIiIiIiMhBGMgTEREREREROQgDeSIiIiIiIiIHYSBPRERERERE5CAM5ImIiIiIiIgchIE8ERERERERkYMwkCciIiIi"
    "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"
    "AACANEIgDwAAAABAGiGQBwAAAAAgjRDIAwAAAACQRgjkAQAAAABIIwTyAAAAAACkEQJ5AAAAAADSCIE8AAAAAABphEAeAAAAAIA0QiAPAAAAAEAaIZAHAAAA"
    "ACCNEMgDAAAAAJBGCOQBAAAAAEgjBPIAAAAAAKQRAnkAAAAAANIIgTwAAAAAAGmEQB4AAAAAgDRCIA8AAAAAQBohkAcAAAAAII0QyAMAAAAAkEYI5AEAAAAA"
    "SCME8gAAAAAApBECeQAAAAAA0khGU2cAQNNYtmyZPv30U5WUlOjw4cM6fPiwMjMz1aZNGxUVFalLly46//zz1bt376bOKgAAAIAgFofD4W/qTABIjg8//FCz"
    "Zs3Su+++K6fTGddrunbtqp///OeaOnWqCgoKGjmHAAAAAGIhkAdagB9//FF33nmnFixY0OA02rdvr9///ve66qqrTMwZAAAAgPoikAeauTfffFOTJk1SRUWF"
    "Kemde+65mjNnjtq1a2dKegAAAADqh8nugGbK6/Xqzjvv1DXXXGNaEC9JH3zwgQYOHKjPP//ctDQBAAAAxI8WeaCZuuKKK/T222836jH+85//6Oyzz27UYwAA"
    "AAAIRYs80Aw9/vjjjR7ES9LVV1+tw4cPN/pxAKCp+P1+VVRUyOfzpVRayeT3+1VaWqrS0lL5/clt/0l2mTkcjrgng42Hx+MxLS0ACEaLPNDMrF27VsOGDYv7"
    "pufvf/+7xowZE/Lce++9p0suuSSu1w8aNEjLly+vdz7ry+l06rrrrjMez5w5Ux06dIi4/759+3T33XcbN2T9+vXT3XffLZvN1qD0wr3mySef1FFHHRV1n3By"
    "c3NVXFys/v37a+jQoerYsWPU/RuqrKxMEyZMMK6FjIwMvfDCC8rNzW2U46HhnE6nvvvuO51wwglNnRVIOnTokObNm6dly5Zp7dq1qqysVHZ2tgYMGKCLL75Y"
    "V155Zczvi8ZIq7a3335bc+bMCXnu9NNP1+23396g9II5nU4tXbpUy5cv19tvv63KykpJNd9fQ4YM0ciRI3X55ZcrJycnZlp+v18zZszQunXrJEl5eXl6+eWX"
    "I+7fmGVWW0VFhZYtW6YlS5Zo7dq12rdvnySpZ8+eOv/88/Xzn/9cp556atzprVu3TsuXL9fKlSu1detWHT58WF27dlWfPn00YsQIjRo1Sp07d46axsSJE3Xo"
    "0KG4j/nCCy+oVatWce8PoHkgkAeakerqavXv31+7d++Oa/9rr71Ws2bNqvN8fQJ5SXr66ac1bty4uPdviIqKipAbt2+++UZdunQJu+/hw4c1duxYrV69WpJ0"
    "5plnav78+SoqKmpQepFe89VXX6lbt25R94klOztb9957r2666SZlZmbG/bp4LF68WFdffXXIcwsWLNBFF11k6nHQcNu2bdOjjz6qZcuW6bjjjtN7773X1Flq"
    "8T744APdeOONUb9Hi4uLNWvWrJifJTPTqm3Pnj0aNGiQEXgG/OpXv9Kzzz5br7Rq+/zzzzVu3Dh9/fXXUfcbMGCA5s6dW+d7MNjBgwf10EMP6aWXXjKe69Sp"
    "k7Zu3Rp2/8Yss9q++OILTZw4URs2bIi63y233KL7779f2dnZEfdxOBy644479Ne//jVqWoWFhfrDH/6ga665Jux2j8ejdu3aye12x8x/wPfff682bdrEvT+A"
    "5oGu9UAzMnPmzLiD+B49emjGjBnG4w8//ND42bRpU72O+9BDD5k6oV4iKioqNG7cOCOIP+GEE/T3v/89JIhPpq5du6p79+4hP4WFhcb2qqoq3XfffbrzzjtN"
    "77L6+uuv13nujTfeMPUYSMyuXbv02muvqbS0tKmzAklr1qzR5ZdfHvN7dP/+/brqqqu0YsWKpKRVW2Ay09pBvBk2bdqkCy64IGYQL0nr16/XL3/5S1VVVdXZ"
    "VlVVpXnz5mnQoEEhQXw0jVlmte3cuVOXX355zCBeqvnfescdd0T9jp48eXLMIF6SSktLNXHiRC1cuDDs9pKSknoF8QBaroymzgAAc+zfv19//OMf495/6NCh"
    "RutCWVmZpk2bVu8APqCkpESPPfaYpk+f3qDXm8Xlcmny5Mn697//LammsuL111+v0/09mT744IM6LfR+v187d+7U888/r6efflpSTdfISy65RMOGDTPluP/7"
    "3/+0bNkySdIvfvEL/fDDD1q1apUWLFigRx55JGbXTqClqays1O233250IZek0047Tbfeequ6du2qvXv3atasWVq1apUkye1267bbbtMHH3xQpzXUzLTCmTt3"
    "rhYvXixJGjNmjDZu3Kht27YlXAZ+v1+33367ysvLjef69++vW265Rccee6wcDoeWLl2q5557ztj+2Wef6Z133tHIkSMl1QTIixYt0pw5c/Ttt9/GfezGLrPa"
    "pk+frj179hiPO3XqpGnTpql3797yer16//339fjjjxvbX375ZQ0bNkyXXnppnbTWrVunefPmhTx3xx13aPTo0SosLNTu3bs1a9Ys/fOf/zS2P/zww7rkkkuU"
    "lZUV8roDBw6EPL7rrrvUvn37qOcSracAgOaLQB5oJhYuXBhyAxTLvHnzNG7cOPXv31+tWrXSypUrdf3114fcaNTH3//+9yYN5L1er+666y7Nnz9fktSxY0fN"
    "mzdPxxxzTJPlKRKLxaLu3btr+vTp2rZtmxFwL1682LRAPvh9HD16tEpKSowb4GXLlumGG26oV3p+v1/79+/X/v375ff71bZtW3Xu3FkWi6VJ0jhw4ID8fr+K"
    "i4tVXFxcrzQai8fj0Y4dO1RaWqrCwkJ17dq1zk26Wfx+f0qcc3OyfPlyffHFF8bjE088UYsXLw4JEgcPHqzRo0drzZo1kmqGRixZsqTOvBhmplXb1q1bdffd"
    "d0uS7Ha77r33Xl1wwQUNPOtQu3bt0nfffWc87tmzp5YsWRJSGTlo0CBVVFRo7ty5xnOff/65Ecjv3btXv/3tb0PSHTp0qFauXBn12I1ZZrX98MMPIT2WCgsL"
    "9a9//Us9e/YMOVbfvn117bXXGs899thjGjVqVJ3PXu3lWKdMmaIHHnjAeNy9e3cNGDBAw4cPN87x22+/1a5du3TssceGvHb//v0hjydMmBAzkAfQMtG1Hmgm"
    "3nrrrXrtX1FRofPOO8+4AcnNzdW8efN07733NihAOHDggDGRUbL5/X5Nnz5dL7zwgqSam7J58+apb9++TZKfeGVkZOjCCy80HgffxCbC4/EYE2AVFhbq3HPP"
    "1YgRI4ztc+bMibsbv9Pp1OzZszVo0CD16NFDZ5xxhs4880wdd9xxGjhwoF5++eWYMzybkUZVVZVmz56tIUOGqEePHho4cKDOOOMM9ejRQ0OHDtXf/vY3uVyu"
    "iK+fPn268vLylJeXpyeffDLiftu2bTP2y8vLk9frrbPPSy+9ZGx/55135PF49Nxzz6lfv3468cQTNWjQIJ144ok64YQT9Kc//UkOhyPk9Vu2bDFeHzwXxdq1"
    "a0OOHfiprq429lmyZIn69Omjbt266amnnopaZqif2l2dp0yZUqelNz8/X1OmTAl5LtwQFjPTClZdXa3bb7/dGIpxzz336Pjjjw/btb0hunXrpi+//FILFizQ"
    "2LFjdeONN4ad82P48OEhj8vKyoy/jz76aONvu92u3//+93Um5AunscosnNrj86+99tqQID5gzJgxIc9v3LhR33zzTZ39ag+NOffcc+vsk5eXpyFDhoQ8F9zz"
    "IeDHH380/i4sLFS7du0inAWAlo5AHmgGysrK9P7779f7deXl5RoxYoQ++ugj47l77rlHf/rTnxqUj2QseRfOzJkzjS6Q2dnZevXVV3Xaaac1SV7qKy8vz/jb"
    "rHGRa9eu1ZYtWyTVdKtv1aqVunTpYgSNGzZs0Pr162Oms3PnTl122WW66aabwu7/5ZdfavLkybrqqqsizrBsRhrff/+9Lr/8ct1000369NNPw57vxIkTdcUV"
    "V4R0lU2G8vJyTZ48WVOmTKkzrnfPnj164IEH9Itf/KJevWUiqaio0Pjx47Vz504dPHhQ9957rzZv3pxwuqgJkN95552Q5wYNGhR235/+9Kchj//73/+GLMNp"
    "Zlq1Pffcc0bL9umnn66bbrpJksJWODVUbm6uLrroIs2ePVsTJ04Mu0/tirfgiUI7duyoY489VrfccovWrFmjW265RVZr9NvNxiyzcGp3X480WZ/NZlOPHj1C"
    "nvvkk0/q7Fd7otRI32XBQbqksMO+guc96NOnDz1vAERE13qgGUikJbeyslKPP/64zjnnHOO54447rkFphQuyGtvf/vY33XvvvcbjV155pU6rRyoLfu8aWu61"
    "LVq0yPg70N1VqmldCvTcWLx4sU455ZSIaTgcDl133XXGTWvPnj01adIk9evXTz6fT2vXrtXjjz+u8vJy/ec//9G0adP00ksvhdx0mpGG0+nUuHHjjMqm448/"
    "XjfffLP69u0ri8WiTZs2aebMmdq6datWrFihG264QQsXLkzamNE//vGP2rRpk7p166bx48erd+/eOnTokObPn693331XkrRy5Uo9//zzuu222yRJ7du318yZ"
    "MyXVTD743//+10gv8HywwJKJLperToWAmetdt2Q7d+4MKdsePXpE7M6cn5+v008/XWvXrjWe2759u/F5MjOtYBs3btT9998vqabC8umnn270pSTDBZE+n6/O"
    "EKzzzjvP+Ntqteqzzz4zrtvAa6JprDKLpPZSbT/88EPY/aqrq+tM+heu8mzYsGFq06aNUaEwY8YMnXnmmSEB/jvvvBMyjv6yyy4LG8gHV0b26NFDLpdLK1eu"
    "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"
)


def qr_bytes():
    try:
        with open(QR_FILE, "rb") as f:
            return f.read()
    except OSError:
        return base64.b64decode("".join(QR_BACKUP_B64.split()))
PAY_LOCK = threading.Lock()
ORDER_ID_RE = re.compile(r"FTT-\d{4,6}")
IMG_RE = re.compile(r"^data:image/(png|jpeg|webp);base64,([A-Za-z0-9+/=\s]+)$")
CH_PLANS = [{"months": 1, "full": 30, "price": 30}, {"months": 3, "full": 75, "price": 60},
            {"months": 6, "full": 150, "price": 140}, {"months": 12, "full": 300, "price": 225}]
SHOP_DEFAULT = {
    "payee": "SAMNANG PHAL",
    # The text inside pay_qr.png (read from the picture). "Send to ABA" opens ABA Mobile with it.
    # If you change pay_qr.png, put the new QR text in config.json under "shop": {"khqr": "..."}.
    "khqr": "00020101021129450016abaakhppxxx@abaa01090043109850208ABA Bank40600006abaP2P01124CB5F60AAC91020900431098503090119455920404Dual5204599953031165802KH5912SAMNANG PHAL6010Phnom Penh6304A554",
    "products": [
        {"id": "ftt-bot", "kind": "channel", "name": "FTT bot signal", "link": "https://t.me/+C6fxhuIZlD5iMzBl"},
        {"id": "ftt-signal", "kind": "channel", "name": "FTT signal", "link": "https://t.me/+k4hChTgyzmYxZDg1"},
        {"id": "ftt-community", "kind": "channel", "name": "FTT community", "free": True, "link": "https://t.me/FTT_community/1"},
        {"id": "lesson-basic", "kind": "lesson", "name": "Basic lesson", "link": "https://t.me/+BveWKJbQS09lYzU1"},
    ],
    # to change prices or products, put a "shop" block like this one in config.json
    "plans": {"channel": CH_PLANS,
              "lesson": [{"months": 1, "full": 10, "price": 10}]},
}


def shop_cfg():
    c = alerts.load_cfg().get("shop")
    return c if isinstance(c, dict) and c.get("products") and c.get("plans") else SHOP_DEFAULT


def pay_load():
    try:
        with open(PAY_FILE, "r", encoding="utf-8") as f:
            d = json.load(f)
            if isinstance(d, dict) and isinstance(d.get("orders"), list):
                return d
    except Exception:
        pass
    return {"orders": []}


def pay_save(d):
    tmp = PAY_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(d, f, indent=1)
    os.replace(tmp, PAY_FILE)


def add_months(ts, n):
    d = datetime.fromtimestamp(ts)
    y, m = d.year + (d.month - 1 + n) // 12, (d.month - 1 + n) % 12 + 1
    return int(d.replace(year=y, month=m, day=min(d.day, calendar.monthrange(y, m)[1])).timestamp())


def find_product(pid):
    return next((p for p in shop_cfg()["products"] if p.get("id") == pid), None)


def find_plan(prod, months):
    return next((p for p in shop_cfg()["plans"].get(prod.get("kind"), []) if int(p["months"]) == months), None)


def has_receipt(oid):
    return any(os.path.isfile(os.path.join(RECEIPT_DIR, oid + "." + e)) for e in ("png", "jpg", "webp"))


def order_public(o, admin=False):
    out = {k: o.get(k) for k in ("id", "product", "pname", "months", "full", "price", "discount", "status", "created",
                                 "paid_at", "txid", "until", "note")}
    out["receipt"] = has_receipt(o["id"])
    if o.get("status") == "approved":
        out["ended"] = bool(o.get("ended")) or (o.get("until", 0) <= time.time())
    if admin:
        out["user"] = o.get("user")
        out["tg"] = o.get("tg", "")
        if o.get("product") == managed_id() and o.get("status") == "approved":
            out["member"] = {"link": bool(o.get("invite")), "err": o.get("invite_err", ""),
                             "joined": bool(o.get("tg_uid")), "who": o.get("tg_name", "")}
    return out


def subs_of(d, user):
    now, out = time.time(), {}
    for o in d["orders"]:
        if o.get("user") == user and o.get("status") == "approved" and o.get("until", 0) > now:
            out[o["product"]] = max(out.get(o["product"], 0), o["until"])
    return out


@app.get("/pay_qr.png")
async def pay_qr():
    return Response(content=qr_bytes(), media_type="image/png", headers={"Cache-Control": "no-cache"})


@app.get("/api/pay/shop")
async def pay_shop(request: Request):
    u = request.state.user["user"]

    def work():
        cfg = shop_cfg()
        with PAY_LOCK:
            d = pay_load()
        subs = subs_of(d, u)
        prods = []
        for p in cfg["products"]:
            x = {k: p.get(k) for k in ("id", "kind", "name", "desc")}
            if p.get("free"):  # free products need no payment: the link is open to everyone
                x.update(free=True, plans=[], link=p.get("link"))
                prods.append(x)
                continue
            x["plans"] = [{"months": int(q["months"]), "full": q["full"], "price": q["price"],
                           "save": round((q["full"] - q["price"]) * 100.0 / q["full"]) if q["full"] > q["price"] else 0}
                          for q in cfg["plans"].get(p.get("kind"), [])]
            if p["id"] in subs:  # the invite link is shown only to people with an active, approved plan
                x["link"], x["until"] = p.get("link"), subs[p["id"]]
                if p["id"] == managed_id() and managed_chat():
                    mine = [o for o in d["orders"] if o.get("user") == u and o.get("product") == p["id"]
                            and o.get("status") == "approved" and o.get("until", 0) > time.time()]
                    inv = next((o["invite"] for o in reversed(mine) if o.get("invite")), None)
                    if not inv and mine and time.time() - mine[-1].get("invite_try", 0) > 600:
                        inv = make_invite(mine[-1]["id"])  # plans approved before personal links existed
                    if inv:
                        x["link"], x["personal"] = inv, True
            prods.append(x)
        adm = is_admin(request)
        return {"products": prods, "orders": [order_public(o) for o in reversed(d["orders"]) if o.get("user") == u][:30],
                "admin": adm, "waiting": sum(1 for o in d["orders"] if o.get("status") == "review") if adm else 0,
                "qr": True, "payee": cfg.get("payee", ""), "khqr": str(cfg.get("khqr", ""))[:512]}

    return await asyncio.to_thread(work)


@app.post("/api/pay/order")
async def pay_order(request: Request):
    u = request.state.user["user"]
    if too_many("payorder", u, 20, 3600):
        return JSONResponse({"error": "Too many orders. Try again later."}, status_code=429)
    try:
        b = await request.json()
        pid, months = str(b.get("product", "")), int(b.get("months"))
    except Exception:
        return JSONResponse({"error": "Pick a product and a duration."}, status_code=400)
    prod = find_product(pid)
    plan = find_plan(prod, months) if prod and not prod.get("free") else None
    if not plan:
        return JSONResponse({"error": "That plan does not exist."}, status_code=400)

    def work():
        with PAY_LOCK:
            d = pay_load()
            for o in d["orders"]:
                if o.get("user") == u and o.get("product") == pid and o.get("status") == "review":
                    return {"error": "You already sent a payment for this one. Wait for it to be approved."}, 400
            full, price = float(plan["full"]), float(plan["price"])
            o = next((x for x in d["orders"] if x.get("user") == u and x.get("product") == pid and x.get("status") == "new"), None)
            if o is None:
                n = max([int(x["id"][4:]) for x in d["orders"] if ORDER_ID_RE.fullmatch(str(x.get("id")))] + [int(d.get("seq") or 0)]) + 1
                d["seq"] = n  # invoice numbers never repeat, even after an order is removed
                o = {"id": "FTT-%04d" % n, "user": u, "product": pid, "created": int(time.time()), "status": "new"}
                d["orders"].append(o)
            o.update(pname=prod["name"], months=months, full=full, price=price, discount=round(full - price, 2))
            pay_save(d)
            return {"ok": True, "order": order_public(o)}, 200

    out, code = await asyncio.to_thread(work)
    return JSONResponse(out, status_code=code)


# ---------- Telegram: payments, signals and the paid channel ----------
# * Payment notices go ONLY to the chat/topic picked with Connect in Payment > Orders.
# * Signals and alerts go to the chat picked with Connect in the Telegram settings (your signal channel).
# * FTT bot signal customers get their own invite link. The bot remembers who joined with it and
#   removes them from the channel when their plan ends.
# The Telegram calls live here (not in alerts.py) so an older alerts.py cannot break them.
import collections
import html
import urllib.error
import uuid


def tgx(method, data=None, timeout=20):
    """Call the Telegram bot API with JSON. Returns (result, error text)."""
    token, _ = alerts.tg_conf()
    if not token:
        return None, "Telegram bot is not set up. Run telegram_setup.py first."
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
        return None, "Could not reach Telegram: %s" % (str(e) or type(e).__name__)


def tgx_photo(chat, raw, filename, caption, thread=None, timeout=60, parse_mode=None, markup=None):
    """Send a picture with a caption. Returns (message or None, error text)."""
    token, _ = alerts.tg_conf()
    if not token:
        return None, "Telegram bot is not set up."
    b = uuid.uuid4().hex
    mime = "image/png" if filename.endswith(".png") else "image/webp" if filename.endswith(".webp") else "image/jpeg"
    fields = [("chat_id", str(chat)), ("caption", caption[:1024])]
    if thread:
        fields.append(("message_thread_id", str(thread)))
    if parse_mode:
        fields.append(("parse_mode", parse_mode))
    if markup:
        fields.append(("reply_markup", json.dumps(markup)))
    body = b"".join(("--%s\r\nContent-Disposition: form-data; name=\"%s\"\r\n\r\n%s\r\n" % (b, k, val)).encode("utf-8") for k, val in fields)
    body += ("--%s\r\nContent-Disposition: form-data; name=\"photo\"; filename=\"%s\"\r\nContent-Type: %s\r\n\r\n"
             % (b, filename, mime)).encode() + raw + ("\r\n--%s--\r\n" % b).encode()
    try:
        req = urllib.request.Request("https://api.telegram.org/bot%s/sendPhoto" % token, data=body,
                                     headers={"Content-Type": "multipart/form-data; boundary=" + b})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            d = json.load(r)
        return (d.get("result") or {}, "") if d.get("ok") else (None, str(d.get("description") or ""))
    except urllib.error.HTTPError as e:
        try:
            return None, str(json.load(e).get("description") or e)
        except Exception:
            return None, "Telegram error %s" % e.code
    except Exception as e:
        return None, "Could not reach Telegram: %s" % (str(e) or type(e).__name__)


def say(*parts):
    """Print to the server window without crashing on characters Windows cannot show."""
    try:
        print(*parts)
    except Exception:
        try:
            print(" ".join(str(p) for p in parts).encode("ascii", "replace").decode())
        except Exception:
            pass


# ---- reading what the bot sees (one reader for the whole server) ----
TG_RECENT = collections.deque(maxlen=300)
_TGP = {"off": None, "token": None, "err": "", "said": 0, "lock": threading.Lock()}
TG_ALLOWED = ["message", "edited_message", "channel_post", "chat_join_request", "my_chat_member", "callback_query"]


def tg_poll():
    """Fetch new updates from Telegram, keep the last few hundred, and answer join requests."""
    with _TGP["lock"]:
        token, _ = alerts.tg_conf()
        if not token:
            return
        if token != _TGP["token"]:  # new bot: start over
            _TGP.update(token=token, off=None)
            TG_RECENT.clear()
        args = {"timeout": 0, "limit": 100, "allowed_updates": TG_ALLOWED,
                "offset": _TGP["off"] if _TGP["off"] is not None else -100}
        ups, err = tgx("getUpdates", args, timeout=15)
        if ups is None:
            if "webhook" in err.lower():
                tgx("deleteWebhook")
            if time.time() - _TGP["said"] > 600:
                _TGP["said"] = time.time()
                say("telegram:", err)
            _TGP["err"] = err
            return
        _TGP["err"] = ""
        seen = {u.get("update_id") for u in TG_RECENT}
        new = []
        for u in ups:
            _TGP["off"] = u["update_id"] + 1
            if u["update_id"] not in seen:
                TG_RECENT.append(u)
                new.append(u)
    for u in new:
        try:
            if u.get("chat_join_request"):
                tg_join_request(u["chat_join_request"])
            elif u.get("callback_query"):
                tg_callback(u["callback_query"])
            else:
                m = u.get("message") or u.get("channel_post")
                if m and str(m.get("text") or "").startswith("/"):
                    tg_command(m)
        except Exception as e:
            say("telegram update:", type(e).__name__, e)


def tg_find(want, skip=()):
    """Newest chat the bot saw a message in.
    want='pay': private chats and groups. want='signal': channel posts and groups.
    Returns (chat, topic id or None, topic name, error or '')."""
    for u in reversed(TG_RECENT):
        m = u.get("message") or u.get("edited_message")
        post = u.get("channel_post")
        if want == "signal" and post:
            m = post
        if not m:
            continue
        ch = m.get("chat") or {}
        kind = ch.get("type")
        ok = kind in ("group", "supergroup") or (kind == "private" and want == "pay") or (kind == "channel" and want == "signal")
        if not ok or ch.get("id") in skip:
            continue
        th = m.get("message_thread_id") if m.get("is_topic_message") else None
        tname = (((m.get("reply_to_message") or {}).get("forum_topic_created") or {}).get("name")) or ""
        if ch.get("is_forum") and not th:
            return ch, None, "", "general"
        return ch, th, tname, ""
    return None, None, "", "none"


def chat_label(ch, th, tname):
    who = " ".join(x for x in (ch.get("first_name"), ch.get("last_name")) if x) or ch.get("title") or ch.get("username") or str(ch["id"])
    return (who + (" > " + tname if tname else " > topic" if th else ""))[:80]


_bot = {"t": 0, "name": "", "id": 0}


def bot_info():
    if time.time() - _bot["t"] > 600 or not _bot["name"]:
        res, _ = tgx("getMe", timeout=10)
        _bot.update(t=time.time(), name=(res or {}).get("username", ""), id=(res or {}).get("id", 0))
    return _bot


def bot_name():
    return bot_info()["name"]


def tg_send(chat, text, thread=None, reply_to=None, html_mode=False, markup=None):
    data = {"chat_id": chat, "text": text}
    if markup:
        data["reply_markup"] = markup
    if thread:
        data["message_thread_id"] = thread
    if reply_to:
        data["reply_parameters"] = {"message_id": reply_to, "allow_sending_without_reply": True}
    if html_mode:
        data["parse_mode"] = "HTML"
    return tgx("sendMessage", data)


# ---- payments chat ----
def pay_tg_chat():
    """Returns (chat id or None, where it came from). Only the chat picked with Connect is used."""
    cfg = alerts.load_cfg()
    if cfg.get("pay_tg_off"):
        return None, "off"
    if cfg.get("pay_tg_chat"):
        return cfg["pay_tg_chat"], "picked"
    return None, ""


def pay_tg_thread():
    """Topic (thread) id inside the payments group, when you picked one."""
    c = alerts.load_cfg()
    return c.get("pay_tg_thread") if c.get("pay_tg_chat") and not c.get("pay_tg_off") else None


def plan_words(m):
    m = int(m or 0)
    return "1 year" if m == 12 else "1 month" if m == 1 else "%d months" % m


def money(x):
    return "$%g" % float(x or 0)


def pay_status_line(o):
    st = o.get("status")
    if st == "approved":
        return "✅ <b>APPROVED</b>, active until %s" % datetime.fromtimestamp(o.get("until") or time.time()).strftime("%d %b %Y")
    if st == "rejected":
        return "❌ <b>REJECTED</b>: %s" % html.escape(o.get("note") or "")
    if st == "removed":
        return "🗑 <b>REMOVED</b>"
    return "Status: <b>waiting for approval</b>"


def pay_buttons(oid, confirm=None):
    if confirm == "approve":
        return {"inline_keyboard": [[{"text": "✅ Yes, approve " + oid, "callback_data": "ca:" + oid}, {"text": "Cancel", "callback_data": "cx:" + oid}]]}
    if confirm == "reject":
        return {"inline_keyboard": [[{"text": "❌ Yes, reject " + oid, "callback_data": "cr:" + oid}, {"text": "Cancel", "callback_data": "cx:" + oid}]]}
    return {"inline_keyboard": [[{"text": "✅ Approve", "callback_data": "pa:" + oid}, {"text": "❌ Reject", "callback_data": "pr:" + oid}]]}


def pay_tg_text(o):
    """The invoice that goes to the payments topic, with the receipt picture."""
    e = html.escape
    paid = datetime.fromtimestamp(o.get("paid_at") or time.time()).strftime("%d %b %Y, %H:%M")
    lines = ["🧾 <b>INVOICE %s</b>" % e(str(o.get("id"))),
             pay_status_line(o),
             "",
             "Customer: <b>%s</b>" % e(str(o.get("user"))),
             "Product: %s" % e(str(o.get("pname"))),
             "Plan: %s" % plan_words(o.get("months"))]
    if o.get("discount"):
        lines += ["Price: <s>%s</s>" % money(o.get("full")), "Discount: -%s" % money(o.get("discount"))]
    lines += ["<b>Total: %s</b>" % money(o.get("price")),
              "",
              "Transaction ID: <code>%s</code>" % e(str(o.get("txid") or "-")),
              "Paid at: %s" % paid,
              "Receipt: %s" % ("picture above" if has_receipt(o.get("id", "")) else "no picture, only the transaction ID"),
              ""] + (["Tap Approve or Reject below, or use My Desk: Payment > Orders."] if o.get("status") == "review" else [])
    return "\n".join(lines).rstrip()


def pay_tg_send(oid):
    """Returns (ok, error, message id, kind, chat)."""
    chat, _ = pay_tg_chat()
    if not chat:
        return False, "Telegram for payments is not connected. Open Settings > Telegram alerts in My Desk and follow step 1.", None, "", None
    th = pay_tg_thread()
    with PAY_LOCK:
        o = next((dict(x) for x in pay_load()["orders"] if x.get("id") == oid), None)
    if o is None:
        return False, "Order not found.", None, "", None
    text = pay_tg_text(o)
    kb = pay_buttons(oid) if o.get("status") == "review" else None
    pic = next((os.path.join(RECEIPT_DIR, oid + "." + e) for e in ("jpg", "png", "webp")
                if os.path.isfile(os.path.join(RECEIPT_DIR, oid + "." + e))), None)
    if pic:
        with open(pic, "rb") as f:
            msg, err = tgx_photo(chat, f.read(), os.path.basename(pic), text, thread=th, parse_mode="HTML", markup=kb)
        if msg is not None:
            return True, "", msg.get("message_id"), "photo", chat
        res, err2 = tg_send(chat, text + "\n(The picture could not be sent: %s)" % html.escape(err), thread=th, html_mode=True, markup=kb)
        return (True, "", (res or {}).get("message_id"), "text", chat) if res else (False, err2 or err, None, "", None)
    res, err = tg_send(chat, text, thread=th, html_mode=True, markup=kb)
    return bool(res), err, (res or {}).get("message_id"), "text", chat


def pay_set(oid, **kv):
    with PAY_LOCK:
        d = pay_load()
        for x in d["orders"]:
            if x.get("id") == oid:
                x.update(kv)
        pay_save(d)


def pay_notify_tg(oid):
    """Send one order to the payments Telegram chat. Always saves the result on the order."""
    try:
        ok, err, mid, kind, chat = pay_tg_send(oid)
    except Exception as e:
        ok, err, mid, kind, chat = False, "%s: %s" % (type(e).__name__, e), None, "", None
    where = alerts.load_cfg().get("pay_tg_name") or "Telegram"
    try:
        kv = {"tg": ("sent to " + where)[:120] if ok else ("not sent: " + str(err))[:200]}
        if mid:
            kv.update(tg_msg=mid, tg_kind=kind, tg_chat=chat)
        pay_set(oid, **kv)
    except Exception as e:
        say("payment telegram: could not save the result:", e)
    say("payment telegram:", oid, ("sent to " + where) if ok else ("NOT sent - " + str(err)))
    return ok, err


def pay_tg_note(o, text):
    """A short follow-up in the payments topic (approved, rejected, removed, plan ended)."""
    chat, _ = pay_tg_chat()
    if not chat:
        return
    try:
        res, err = tg_send(chat, text, thread=pay_tg_thread(), reply_to=o.get("tg_msg"), html_mode=True)
        if not res:
            say("payment telegram note:", err)
    except Exception as e:
        say("payment telegram note:", e)


def tg_owner():
    """Your own Telegram account id: the private chat telegram_setup.py connected, or the one that connected from the site."""
    cfg = alerts.load_cfg()
    if cfg.get("tg_owner"):
        return int(cfg["tg_owner"])
    c = (cfg.get("telegram") or {}).get("chat_id")
    try:
        if c and int(c) > 0:
            cfg["tg_owner"] = int(c)
            alerts.save_cfg(cfg)
            return int(c)
    except (TypeError, ValueError):
        pass
    return None


def tg_can_decide(uid):
    staff = {int(x) for x in alerts.load_cfg().get("tg_staff", []) if str(x).lstrip("-").isdigit()}
    return bool(uid) and (uid == tg_owner() or uid in staff)


def tg_is_admin_of(chat, uid):
    if not uid:
        return False
    m, _ = tgx("getChatMember", {"chat_id": chat, "user_id": uid}, timeout=10)
    return bool(m) and m.get("status") in ("creator", "administrator")


TG_LOG = collections.deque(maxlen=8)  # what the bot did lately (shown in the Telegram window)


def tg_log(text):
    TG_LOG.append({"t": int(time.time()), "text": str(text)[:200]})
    say("telegram:", text)


def tg_code(new=False):
    """A short secret code, shown only to you in My Desk. Typing it with /payments or /signals proves it is you."""
    cfg = alerts.load_cfg()
    c = cfg.get("tg_code") or {}
    if new or not c.get("code") or c.get("until", 0) < time.time():
        c = {"code": "%06d" % secrets.randbelow(1000000), "until": int(time.time()) + 3600}
        cfg["tg_code"] = c
        alerts.save_cfg(cfg)
    return c["code"]


_TG_BAD = collections.deque()


def tg_command(m):
    """/payments CODE in your Payment topic, or /signals CODE in your signal channel, connects that place."""
    words = str(m.get("text") or "").strip().split()
    cmd, _, to = words[0].lower().partition("@")
    if cmd not in ("/payments", "/signals"):
        return
    if to and to != (bot_name() or "").lower():
        return  # meant for another bot
    ch = m.get("chat") or {}
    kind, owner = ch.get("type"), tg_owner()
    sender = (m.get("from") or {}).get("id")
    th = m.get("message_thread_id") if m.get("is_topic_message") else None
    name = chat_label(ch, th, (((m.get("reply_to_message") or {}).get("forum_topic_created") or {}).get("name")) or "")
    cfg = alerts.load_cfg()
    good = (cfg.get("tg_code") or {})
    by_code = len(words) > 1 and good.get("code") and words[1] == good["code"] and good.get("until", 0) >= time.time()
    by_owner = bool(owner) and (sender == owner if kind != "channel" else tg_is_admin_of(ch["id"], owner))
    if not (by_code or by_owner):
        if len(words) > 1:
            _TG_BAD.append(time.time())
            while _TG_BAD and time.time() - _TG_BAD[0] > 3600:
                _TG_BAD.popleft()
            if len(_TG_BAD) >= 5:  # too many wrong codes: change it, so guessing is useless
                _TG_BAD.clear()
                tg_code(new=True)
                tg_log("5 wrong codes: made a new code (see My Desk)")
        tg_log("%s in %s ignored: %s" % (cmd, name, "wrong or old code" if len(words) > 1 else "no code (type the code from My Desk after the command)"))
        if kind != "channel" and sender:
            tg_send(ch["id"], "Not connected: add the code shown in My Desk (Settings > Telegram), for example %s 123456." % cmd, thread=th)
        return
    if by_code and kind != "channel" and sender:
        cfg["tg_owner"] = sender  # now the bot knows your account (used for the Approve buttons)
        owner = sender
    tgx("deleteMessage", {"chat_id": ch["id"], "message_id": m.get("message_id")})  # do not leave the code in the chat
    if cmd == "/payments":
        if kind == "channel":
            tg_log("/payments refused in channel %s: customers could see payments there" % name)
            return
        cfg["pay_tg_chat"], cfg["pay_tg_name"] = ch["id"], name
        if th:
            cfg["pay_tg_thread"] = th
        else:
            cfg.pop("pay_tg_thread", None)
        cfg.pop("pay_tg_off", None)
        moved = (cfg.get("telegram") or {}).get("chat_id") == ch["id"]
        if moved:  # signals were going to this payments group by mistake: stop that
            t = dict(cfg.get("telegram") or {})
            t["chat_id"], t["name"] = (owner, "your private chat") if owner else (None, "")
            t.pop("thread", None)
            cfg["telegram"] = t
        alerts.save_cfg(cfg)
        tg_send(ch["id"], "✅ My Desk: payment notices and approvals will come here." +
                ("\nSignals were also coming to this group. That is stopped now: post /signals with your code in your signal channel." if moved else ""), thread=th)
        tg_log("payments now go to %s" % name + ("; signals moved out of this group" if moved else ""))
    else:
        if ch.get("id") == cfg.get("pay_tg_chat"):
            tg_send(ch["id"], "This is your payments chat. Post /signals with your code in your signal channel instead.", thread=th)
            tg_log("/signals refused in %s: that is the payments chat" % name)
            return
        t = dict(cfg.get("telegram") or {})
        t.update(chat_id=ch["id"], name=name)
        if th:
            t["thread"] = th
        else:
            t.pop("thread", None)
        cfg["telegram"] = t
        alerts.save_cfg(cfg)
        if owner:
            tg_send(owner, "✅ My Desk: signals and alerts will now go to %s." % name)
        tg_log("signals and alerts now go to %s" % name)
    tg_code(new=True)  # a used code is not reused


def tg_callback(cq):
    """Approve / Reject buttons under a payment in the Payment topic."""
    data, uid = str(cq.get("data") or ""), (cq.get("from") or {}).get("id")
    act, _, oid = data.partition(":")
    msg = cq.get("message") or {}
    where = {"chat_id": (msg.get("chat") or {}).get("id"), "message_id": msg.get("message_id")}

    def answer(text, alert=False):
        tgx("answerCallbackQuery", {"callback_query_id": cq.get("id"), "text": text[:190], "show_alert": alert})

    if act not in ("pa", "pr", "ca", "cr", "cx") or not ORDER_ID_RE.fullmatch(oid):
        return answer("Unknown button.")
    if not tg_can_decide(uid):
        return answer("Only the owner can approve or reject payments.", True)
    with PAY_LOCK:
        o = next((dict(x) for x in pay_load()["orders"] if x.get("id") == oid), None)
    if o is None:
        tgx("editMessageReplyMarkup", dict(where, reply_markup={"inline_keyboard": []}))
        return answer("This order no longer exists.", True)
    if o.get("status") != "review":
        pay_tg_refresh(oid)
        return answer("Already %s." % o.get("status"), True)
    if act in ("pa", "pr", "cx"):
        tgx("editMessageReplyMarkup", dict(where, reply_markup=pay_buttons(oid, {"pa": "approve", "pr": "reject"}.get(act))))
        return answer({"pa": "Tap Yes to approve.", "pr": "Tap Yes to reject.", "cx": "Cancelled."}[act])
    who = " ".join(x for x in ((cq.get("from") or {}).get("first_name"), (cq.get("from") or {}).get("username")) if x)
    out, code = pay_decide_core(oid, "approve" if act == "ca" else "reject", "", by="Telegram: " + who)
    if code != 200:
        return answer(out.get("error", "Could not save."), True)
    pay_after_decide(out["order"])
    answer("Approved." if act == "ca" else "Rejected.")


def pay_tg_refresh(oid, removed=False):
    """Update the invoice message in Telegram: new status, no buttons once it is decided."""
    with PAY_LOCK:
        o = next((dict(x) for x in pay_load()["orders"] if x.get("id") == oid), None)
    if not o or not o.get("tg_msg") or not o.get("tg_chat"):
        return
    if removed:
        o["status"] = "removed"
    where = {"chat_id": o["tg_chat"], "message_id": o["tg_msg"], "parse_mode": "HTML",
             "reply_markup": pay_buttons(oid) if o.get("status") == "review" else {"inline_keyboard": []}}
    text = pay_tg_text(o)
    if o.get("tg_kind") == "photo":
        res, err = tgx("editMessageCaption", dict(where, caption=text[:1024]))
    else:
        res, err = tgx("editMessageText", dict(where, text=text))
    if not res and "not modified" not in err:
        say("payment telegram update:", oid, err)


def pay_decide_core(oid, act, note, by=""):
    with PAY_LOCK:
        d = pay_load()
        o = next((x for x in d["orders"] if x.get("id") == oid), None)
        if o is None:
            return {"error": "Order not found."}, 404
        if o["status"] == "approved":
            return {"error": "This one is already approved."}, 400
        if act == "approve":
            start = max(time.time(), subs_of(d, o["user"]).get(o["product"], 0))
            o.update(status="approved", start=int(start), until=add_months(start, int(o["months"])), note=note)
        else:
            o.update(status="rejected", note=note or "Payment not found. Please check and send the proof again.")
        o["decided"], o["decided_by"] = int(time.time()), by[:60]
        pay_save(d)
        return {"ok": True, "order": order_public(o, True)}, 200


def pay_after_decide(o):
    """Everything that happens after approve / reject (from the site or from Telegram)."""
    _SUBS["t"] = 0
    if o["status"] == "approved" and o.get("product") == managed_id():
        make_invite(o["id"])  # personal link, ready before the customer looks
    alerts.push_event(o["user"], "Your payment %s was %s." % (o["id"], "approved. Your Telegram link is on the My plans tab." if o["status"] == "approved" else "not accepted: " + (o.get("note") or "")))
    pay_tg_refresh(o["id"])
    with PAY_LOCK:
        raw = next((dict(x) for x in pay_load()["orders"] if x.get("id") == o["id"]), o)
    if o["status"] == "approved":
        pay_tg_note(raw, "✅ <b>%s</b> approved%s: %s, %s, %s. Active until %s." % (
            html.escape(o["id"]), (" by " + html.escape(raw.get("decided_by", "")[10:])) if str(raw.get("decided_by", "")).startswith("Telegram: ") else "",
            html.escape(str(o["user"])), html.escape(str(o.get("pname"))), plan_words(o.get("months")),
            datetime.fromtimestamp(o.get("until") or time.time()).strftime("%d %b %Y")))
    else:
        pay_tg_note(raw, "❌ <b>%s</b> rejected: %s" % (html.escape(o["id"]), html.escape(o.get("note") or "")))
    return raw


_BG = set()


def later(fn, *args):
    """Run fn in a worker thread in the background and keep a reference so it is never dropped."""
    t = asyncio.create_task(asyncio.to_thread(fn, *args))
    _BG.add(t)
    t.add_done_callback(_BG.discard)


def pay_notify_later(oid):
    later(pay_notify_tg, oid)


# ---- signal channel (signals, alerts) and the paid FTT bot signal channel ----
def sig_cfg():
    tg_owner()  # save your private chat id as "you" before signals move to a channel
    return alerts.load_cfg().get("telegram") or {}


def managed_id():
    """The paid product whose members the bot manages (FTT bot signal)."""
    return str(alerts.load_cfg().get("managed_product") or "ftt-bot")


def managed_chat():
    """The FTT bot signal channel = the chat connected for signals, when it is a channel or group."""
    c = sig_cfg().get("chat_id")
    try:
        return c if c and int(c) < 0 else None
    except (TypeError, ValueError):
        return None


def bot_rights(chat):
    """What the bot may do in a chat: post, invite with links, remove members."""
    bid = bot_info()["id"]
    if not chat or not bid:
        return {}
    m, err = tgx("getChatMember", {"chat_id": chat, "user_id": bid}, timeout=10)
    if not m:
        return {"error": err}
    st = m.get("status")
    adm = st in ("administrator", "creator")
    return {"admin": adm, "post": st == "creator" or bool(m.get("can_post_messages", st == "administrator")),
            "invite": st == "creator" or bool(m.get("can_invite_users")),
            "ban": st == "creator" or bool(m.get("can_restrict_members"))}


def active_users_of(d, pid, now=None):
    now = now or time.time()
    return {o.get("user") for o in d["orders"] if o.get("product") == pid and o.get("status") == "approved" and o.get("until", 0) > now}


def make_invite(oid):
    """Personal invite link for one approved FTT bot signal order (join requests are checked by the bot)."""
    chat = managed_chat()
    if not chat:
        pay_set(oid, invite_err="The signal channel is not connected yet.", invite_try=int(time.time()))
        return None
    res, err = tgx("createChatInviteLink", {"chat_id": chat, "name": oid, "creates_join_request": True})
    if res and res.get("invite_link"):
        pay_set(oid, invite=res["invite_link"], invite_chat=chat, invite_err="")
        return res["invite_link"]
    pay_set(oid, invite_err=("Could not make the personal link: %s" % err)[:200], invite_try=int(time.time()))
    say("telegram invite:", oid, err)
    return None


def tg_join_request(req):
    """Someone asked to join the FTT bot signal channel with a personal link."""
    chat = (req.get("chat") or {}).get("id")
    uid = (req.get("from") or {}).get("id")
    name = str((req.get("invite_link") or {}).get("name") or "")
    if not chat or not uid or chat != managed_chat() or not ORDER_ID_RE.fullmatch(name):
        return  # not one of our personal links: leave it for you to handle in Telegram
    now = time.time()
    with PAY_LOCK:
        d = pay_load()
        o = next((x for x in d["orders"] if x.get("id") == name), None)
        ok = bool(o) and o.get("status") == "approved" and o.get("until", 0) > now and o.get("tg_uid") in (None, uid)
        if ok:
            o.update(tg_uid=uid, tg_joined=int(now), tg_name=(" ".join(x for x in ((req.get("from") or {}).get("first_name"), (req.get("from") or {}).get("username")) if x))[:60])
            pay_save(d)
    if ok:
        tgx("approveChatJoinRequest", {"chat_id": chat, "user_id": uid})
        alerts.push_event(o["user"], "You joined %s on Telegram." % o.get("pname", "the channel"))
        say("telegram: approved", uid, "for", name)
    else:
        tgx("declineChatJoinRequest", {"chat_id": chat, "user_id": uid})
        say("telegram: declined", uid, "for", name, "(plan not active or link used by someone else)")


def remove_member(user, pid, d):
    """Take a customer out of the FTT bot signal channel and turn off their personal links."""
    chat = managed_chat()
    if not chat:
        return []
    done = []
    mine = [o for o in d["orders"] if o.get("user") == user and o.get("product") == pid]
    for uid in {o.get("tg_uid") for o in mine if o.get("tg_uid")}:
        r1, err = tgx("banChatMember", {"chat_id": chat, "user_id": uid})
        if r1:
            tgx("unbanChatMember", {"chat_id": chat, "user_id": uid, "only_if_banned": True})  # so they can join again after paying
            done.append(uid)
        else:
            say("telegram: could not remove", uid, "-", err)
    for o in mine:
        if o.get("invite"):
            tgx("revokeChatInviteLink", {"chat_id": o.get("invite_chat") or chat, "invite_link": o["invite"]})
    return done


def subs_expire():
    """Plans that just ended: remove the customer from the FTT bot signal channel and tell both sides."""
    pid, now = managed_id(), time.time()
    with PAY_LOCK:
        d = pay_load()
        ended = [o for o in d["orders"] if o.get("status") == "approved" and o.get("until", 0) <= now and not o.get("ended")]
        for o in ended:
            o["ended"] = int(now)
        if ended:
            pay_save(d)
    for o in ended:
        if now - o.get("until", 0) > 3 * 86400:
            continue  # ended long ago (before this check existed): just mark it, no messages
        alerts.push_event(o["user"], "Your %s plan has ended. Renew on the Payment page to keep getting it." % o.get("pname", "plan"))
        if o.get("product") == pid and o.get("user") not in active_users_of(d, pid, now):
            gone = remove_member(o["user"], pid, d)
            pay_tg_note(o, "⏰ <b>%s</b> plan ended: %s, %s.%s" % (html.escape(o["id"]), html.escape(str(o["user"])), html.escape(str(o.get("pname"))),
                                                               " Removed from the channel." if gone else ""))
        else:
            pay_tg_note(o, "⏰ <b>%s</b> plan ended: %s, %s." % (html.escape(o["id"]), html.escape(str(o["user"])), html.escape(str(o.get("pname")))))


_SUBS = {"t": 0, "users": set()}


def sub_users():
    """Users with an active FTT bot signal plan (cached for 30 seconds)."""
    if time.time() - _SUBS["t"] > 30:
        with PAY_LOCK:
            _SUBS.update(t=time.time(), users=active_users_of(pay_load(), managed_id()))
    return _SUBS["users"]


async def tg_loop():
    """Read Telegram every few seconds; check for ended plans every minute."""
    last, cmds = 0, False
    while True:
        if not cmds and alerts.tg_conf()[0]:
            cmds = True
            try:
                await asyncio.to_thread(tgx, "setMyCommands", {"commands": [
                    {"command": "payments", "description": "Owner: send payment notices and approvals here"},
                    {"command": "signals", "description": "Owner: send signals and alerts here"}]})
            except Exception:
                pass
        try:
            await asyncio.to_thread(tg_poll)
        except Exception as e:
            say("telegram poll:", e)
        if time.time() - last > 60:
            last = time.time()
            try:
                await asyncio.to_thread(subs_expire)
            except Exception as e:
                say("plan check:", e)
        await asyncio.sleep(4)


# ---- settings endpoints ----
def pay_tg_state():
    token, _ = alerts.tg_conf()
    chat, src = pay_tg_chat()
    cfg = alerts.load_cfg()
    return {"token": bool(token), "bot": bot_name() if token else "", "on": bool(chat), "source": src,
            "name": cfg.get("pay_tg_name", "") if src == "picked" else ""}


def sig_state(check=False):
    t = sig_cfg()
    cid = t.get("chat_id")
    named, kind = t.get("name") or "", ""
    if cid:  # ask Telegram what this chat is (name, and channel / group / private)
        info, _ = tgx("getChat", {"chat_id": cid}, timeout=10)
        kind = (info or {}).get("type", "")
        named = named or (info or {}).get("title") or " ".join(x for x in ((info or {}).get("first_name"), (info or {}).get("last_name")) if x) or str(cid)
    out = {"token": bool(t.get("token")), "bot": bot_name() if t.get("token") else "", "on": bool(cid),
           "name": named, "kind": kind,
           "managed": bool(managed_chat())}
    if check and managed_chat():
        out["rights"] = bot_rights(managed_chat())
    return out


@app.get("/api/pay/tg")
async def pay_tg_get(request: Request):
    if not is_admin(request):
        return JSONResponse({"error": "admin only"}, status_code=403)
    return await asyncio.to_thread(pay_tg_state)


@app.get("/api/tg/setup")
async def tg_setup_get(request: Request):
    if not is_admin(request):
        return JSONResponse({"error": "admin only"}, status_code=403)
    def work():
        sig, pay = sig_state(True), pay_tg_state()
        cfg = alerts.load_cfg()
        same = bool(cfg.get("pay_tg_chat")) and (cfg.get("telegram") or {}).get("chat_id") == cfg.get("pay_tg_chat")
        sig["chat_id"] = (cfg.get("telegram") or {}).get("chat_id")
        return {"signal": sig, "pay": pay, "code": tg_code(), "same": same, "owner": bool(tg_owner()),
                "log": list(TG_LOG)[::-1], "poll_error": _TGP.get("err", "")}
    return await asyncio.to_thread(work)


@app.post("/api/tg/signal/{action}")
async def tg_signal_action(action: str, request: Request):
    """Connect the chat that gets signals and alerts (your FTT bot signal channel)."""
    if not is_admin(request):
        return JSONResponse({"error": "admin only"}, status_code=403)

    def work():
        token, _ = alerts.tg_conf()
        if not token:
            return {"error": "Telegram bot is not set up. On your PC run: py -3.12 telegram_setup.py"}, 400
        cfg = alerts.load_cfg()
        if action == "connect":
            tg_poll()
            ch, th, tname, why = tg_find("signal", skip={cfg.get("pay_tg_chat")})
            if why == "none":
                return {"error": "The bot has not seen a post yet. Make @%s an admin of your signal channel, post any message there, then tap Connect again." % (bot_name() or "your bot")}, 400
            if why == "general":
                return {"error": "That group has topics. Post the message inside the topic you want, then tap Connect again."}, 400
            name = chat_label(ch, th, tname)
            res, err = tg_send(ch["id"], "✅ My Desk: signals and alerts will be posted here.", thread=th)
            if not res:
                return {"error": "Found %s, but the bot cannot post there: %s. Make the bot an admin that can post messages." % (name, err)}, 400
            t = dict(cfg.get("telegram") or {})
            t.update(chat_id=ch["id"], name=name)
            if th:
                t["thread"] = th
            else:
                t.pop("thread", None)
            cfg["telegram"] = t
            alerts.save_cfg(cfg)
        elif action == "test":
            ok, err = alerts.send_telegram("🧪 Test from My Desk. Signals and alerts will show up here.")
            if not ok:
                return {"error": err}, 400
        else:
            return {"error": "Unknown action."}, 400
        return dict(sig_state(True), ok=True), 200

    out, code = await asyncio.to_thread(work)
    return JSONResponse(out, status_code=code)


@app.post("/api/pay/tg/{action}")
async def pay_tg_action(action: str, request: Request):
    if not is_admin(request):
        return JSONResponse({"error": "admin only"}, status_code=403)
    try:
        body = json.loads((await request.body()).decode("utf-8", "replace")[:2000] or "{}")
    except Exception:
        body = {}

    def work():
        token, _ = alerts.tg_conf()
        if not token:
            return {"error": "Telegram is not set up. On your PC run: py -3.12 telegram_setup.py"}, 400
        cfg = alerts.load_cfg()
        if action == "connect":
            tg_poll()
            ch, th, tname, why = tg_find("pay", skip={(cfg.get("telegram") or {}).get("chat_id")} if managed_chat() else ())
            if why == "none":
                return {"error": "The bot has not seen a message yet. In the Payment topic of your group, send /start (bots always see commands), then tap Connect again."}, 400
            if why == "general":
                return {"error": "The last message was in General. Open the Payment topic, send /start there, then tap Connect again."}, 400
            name = chat_label(ch, th, tname)
            res, err = tg_send(ch["id"], "✅ My Desk: payment notices will come here.", thread=th)
            if not res:
                return {"error": "Found %s, but the bot cannot post there: %s" % (name, err)}, 400
            cfg["pay_tg_chat"], cfg["pay_tg_name"] = ch["id"], name
            if th:
                cfg["pay_tg_thread"] = th
            else:
                cfg.pop("pay_tg_thread", None)
            cfg.pop("pay_tg_off", None)
            own = tg_owner()
            if not own:  # first time: the account that sent the message you just connected is you
                own = next((((u.get("message") or {}).get("from") or {}).get("id") for u in reversed(TG_RECENT)
                            if ((u.get("message") or {}).get("chat") or {}).get("id") == ch["id"]), None)
            if own:
                cfg["tg_owner"] = own
            alerts.save_cfg(cfg)
        elif action == "test":
            chat, _ = pay_tg_chat()
            if not chat:
                return {"error": "Connect Telegram first."}, 400
            res, err = tg_send(chat, "🧪 Test from My Desk. New payments with the invoice and receipt will show up here.", thread=pay_tg_thread())
            if not res:
                return {"error": err}, 400
        elif action == "off":
            cfg["pay_tg_off"] = True
            alerts.save_cfg(cfg)
        elif action == "resend":
            oid = str(body.get("order", ""))
            if not ORDER_ID_RE.fullmatch(oid):
                return {"error": "Bad order number."}, 400
            ok, err = pay_notify_tg(oid)
            if not ok:
                return {"error": err}, 400
        else:
            return {"error": "Unknown action."}, 400
        return dict(pay_tg_state(), ok=True), 200

    out, code = await asyncio.to_thread(work)
    return JSONResponse(out, status_code=code)


@app.post("/api/pay/proof")
async def pay_proof(request: Request):
    u = request.state.user["user"]
    if too_many("payproof", u, 15, 3600):
        return JSONResponse({"error": "Too many tries. Try again later."}, status_code=429)
    try:
        if int(request.headers.get("content-length", "0") or 0) > 7_000_000:
            return JSONResponse({"error": "That picture is too big."}, status_code=413)
        buf = bytearray()
        async for chunk in request.stream():
            buf += chunk
            if len(buf) > 7_000_000:
                return JSONResponse({"error": "That picture is too big."}, status_code=413)
        b = json.loads(bytes(buf) or b"{}")
        if not isinstance(b, dict):
            raise ValueError
    except Exception:
        return JSONResponse({"error": "Could not read that."}, status_code=400)
    oid, txid = str(b.get("order", "")), re.sub(r"[^A-Za-z0-9 _.\-/#]", "", str(b.get("txid", "")))[:60].strip()
    img, raw, ext = str(b.get("image", "")), None, None
    if img:
        m = IMG_RE.match(img[:7_000_000])
        try:
            raw = base64.b64decode(m.group(2)) if m else None
        except Exception:
            raw = None
        if raw is None or len(raw) > 5_000_000:
            return JSONResponse({"error": "Use a PNG, JPG or WEBP picture under 5 MB."}, status_code=400)
        ext = "png" if raw[:4] == b"\x89PNG" else "jpg" if raw[:3] == b"\xff\xd8\xff" else "webp" if raw[:4] == b"RIFF" and raw[8:12] == b"WEBP" else None
        if ext is None:
            return JSONResponse({"error": "That file is not a picture."}, status_code=400)
    if not raw and len(txid) < 4:
        return JSONResponse({"error": "Add the transaction ID or a picture of the receipt."}, status_code=400)

    def work():
        with PAY_LOCK:
            d = pay_load()
            o = next((x for x in d["orders"] if x.get("id") == oid and x.get("user") == u), None)
            if o is None:
                return {"error": "Order not found."}, 404
            if o["status"] not in ("new", "rejected"):
                return {"error": "This order is already %s." % ("waiting for approval" if o["status"] == "review" else o["status"])}, 400
            if raw:
                os.makedirs(RECEIPT_DIR, exist_ok=True)
                for e in ("png", "jpg", "webp"):
                    try:
                        os.remove(os.path.join(RECEIPT_DIR, oid + "." + e))
                    except OSError:
                        pass
                with open(os.path.join(RECEIPT_DIR, oid + "." + ext), "wb") as f:
                    f.write(raw)
            o.update(status="review", txid=txid, paid_at=int(time.time()), note="")
            pay_save(d)
            return {"ok": True, "order": order_public(o)}, 200

    out, code = await asyncio.to_thread(work)
    if code == 200:
        pay_notify_later(out["order"]["id"])
        alerts.push_event("@admin", "Payment to check: %s paid %s $%s for %s (%s)." % (
            u, out["order"]["pname"], ("%g" % out["order"]["price"]), out["order"]["id"], "receipt attached" if out["order"]["receipt"] else "transaction ID"))
    return JSONResponse(out, status_code=code)


@app.get("/api/pay/admin")
async def pay_admin(request: Request):
    if not is_admin(request):
        return JSONResponse({"error": "admin only"}, status_code=403)

    def work():
        with PAY_LOCK:
            d = pay_load()
        return {"orders": [order_public(o, True) for o in reversed(d["orders"])][:300]}

    return await asyncio.to_thread(work)


@app.post("/api/pay/decide")
async def pay_decide(request: Request):
    if not is_admin(request):
        return JSONResponse({"error": "admin only"}, status_code=403)
    try:
        b = await request.json()
        oid, act, note = str(b.get("order", "")), str(b.get("action", "")), str(b.get("note", ""))[:200].strip()
        assert act in ("approve", "reject")
    except Exception:
        return JSONResponse({"error": "Bad request."}, status_code=400)
    out, code = await asyncio.to_thread(pay_decide_core, oid, act, note, "site")
    if code == 200:
        raw = await asyncio.to_thread(pay_after_decide, out["order"])
        out["order"] = order_public(raw, True)
    return JSONResponse(out, status_code=code)


@app.post("/api/pay/remove")
async def pay_remove(request: Request):
    """Admin: delete an order. If it was an active plan, the plan ends now."""
    if not is_admin(request):
        return JSONResponse({"error": "admin only"}, status_code=403)
    try:
        oid = str((await request.json()).get("order", ""))
    except Exception:
        oid = ""
    if not ORDER_ID_RE.fullmatch(oid):
        return JSONResponse({"error": "Bad order number."}, status_code=400)

    def work():
        pid, now = managed_id(), time.time()
        with PAY_LOCK:
            d = pay_load()
            o = next((x for x in d["orders"] if x.get("id") == oid), None)
            if o is None:
                return {"error": "Order not found."}, 404
            was_active = o.get("status") == "approved" and o.get("until", 0) > now
            before = dict(d)
            before["orders"] = list(d["orders"])
            d["orders"] = [x for x in d["orders"] if x.get("id") != oid]
            pay_save(d)
        for e in ("png", "jpg", "webp"):
            try:
                os.remove(os.path.join(RECEIPT_DIR, oid + "." + e))
            except OSError:
                pass
        _SUBS["t"] = 0
        gone = []
        if was_active and o.get("product") == pid and o.get("user") not in active_users_of(d, pid, now):
            gone = remove_member(o["user"], pid, before)  # uses the old list so it still knows their Telegram account
        if was_active:
            alerts.push_event(o["user"], "Your %s plan (%s) was removed by the admin." % (o.get("pname", "plan"), oid))
        if o.get("tg_msg") and o.get("tg_chat"):
            where = {"chat_id": o["tg_chat"], "message_id": o["tg_msg"], "parse_mode": "HTML", "reply_markup": {"inline_keyboard": []}}
            txt = pay_tg_text(dict(o, status="removed"))
            tgx("editMessageCaption" if o.get("tg_kind") == "photo" else "editMessageText",
                dict(where, **({"caption": txt[:1024]} if o.get("tg_kind") == "photo" else {"text": txt})))
        pay_tg_note(o, "🗑 <b>%s</b> removed: %s, %s.%s" % (html.escape(oid), html.escape(str(o.get("user"))), html.escape(str(o.get("pname"))),
                                                         " Removed from the channel." if gone else ""))
        return {"ok": True, "removed": oid, "kicked": len(gone)}, 200

    out, code = await asyncio.to_thread(work)
    return JSONResponse(out, status_code=code)


@app.get("/api/pay/receipt/{oid}")
async def pay_receipt(oid: str, request: Request):
    if not ORDER_ID_RE.fullmatch(oid):
        return JSONResponse({"error": "Not found."}, status_code=404)
    u = request.state.user["user"]
    with PAY_LOCK:
        o = next((x for x in pay_load()["orders"] if x.get("id") == oid), None)
    if o is None or (o.get("user") != u and not is_admin(request)):
        return JSONResponse({"error": "Not found."}, status_code=404)
    for e, mt in (("png", "image/png"), ("jpg", "image/jpeg"), ("webp", "image/webp")):
        fp = os.path.join(RECEIPT_DIR, oid + "." + e)
        if os.path.isfile(fp):
            return FileResponse(fp, media_type=mt)
    return JSONResponse({"error": "No picture."}, status_code=404)


@app.get("/api/news")
async def news_api():
    if time.time() - _news["t"] > 300:
        items, err = await asyncio.to_thread(fetch_news)
        if items or time.time() - _news["t"] > 900:
            _news.update(t=time.time(), items=items, err=err)
        else:
            _news["err"] = err
    return {"items": _news["items"], "error": _news["err"]}


def call_claude(key, model, prompt):
    body = json.dumps({"model": model, "max_tokens": 700, "messages": [{"role": "user", "content": prompt}]}).encode()
    req = urllib.request.Request("https://api.anthropic.com/v1/messages", data=body, headers={
        "x-api-key": key, "anthropic-version": "2023-06-01", "content-type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            d = json.loads(r.read())
        return "".join(b.get("text", "") for b in d.get("content", []) if b.get("type") == "text").strip(), ""
    except urllib.error.HTTPError as e:
        return "", "Claude API error %s. Check the key and model name in config.json." % e.code
    except Exception as e:
        return "", "Could not reach the Claude API: " + str(e)[:100]


_gem_model = {}


def _gem_post(key, model, prompt):
    body = json.dumps({"contents": [{"parts": [{"text": prompt}]}],
                       "generationConfig": {"maxOutputTokens": 2048, "temperature": 0.4}}).encode()
    req = urllib.request.Request("https://generativelanguage.googleapis.com/v1beta/models/%s:generateContent" % model, data=body,
                                 headers={"x-goog-api-key": key, "content-type": "application/json"})
    with urllib.request.urlopen(req, timeout=120) as r:
        d = json.loads(r.read())
    parts = (d.get("candidates") or [{}])[0].get("content", {}).get("parts", [])
    return "".join(p.get("text", "") for p in parts if not p.get("thought")).strip()


def _gem_find(key):
    """Ask Google which models this key can use and pick the newest stable Flash model."""
    req = urllib.request.Request("https://generativelanguage.googleapis.com/v1beta/models?pageSize=200",
                                 headers={"x-goog-api-key": key})
    with urllib.request.urlopen(req, timeout=30) as r:
        ms = json.loads(r.read()).get("models", [])
    bad = ("image", "tts", "embed", "live", "audio", "robot", "computer", "vision", "learnlm", "gemma", "lite", "aqa")
    cands = []
    for m in ms:
        n = m.get("name", "").replace("models/", "")
        if not n.startswith("gemini-") or "generateContent" not in m.get("supportedGenerationMethods", []):
            continue
        if any(b in n for b in bad) or "flash" not in n:
            continue
        v = re.search(r"gemini-(\d+(?:\.\d+)?)", n)
        cands.append((("preview" in n or "exp" in n), -(float(v.group(1)) if v else 0), n))
    cands.sort()
    return [c[2] for c in cands]


def call_gemini(key, model, prompt):
    tried = []
    try:
        queue = [_gem_model.get(key) or model, "gemini-flash-latest"]
        found = None
        while queue:
            m = queue.pop(0)
            if not m or m in tried:
                continue
            tried.append(m)
            try:
                text = _gem_post(key, m, prompt)
                if not text:
                    return "", "Gemini returned no text. Try again in a minute."
                _gem_model[key] = m
                return text, ""
            except urllib.error.HTTPError as e:
                if e.code == 404:
                    if found is None:
                        found = _gem_find(key)
                        queue.extend(found[:3])
                    continue
                raise
        return "", "No usable Gemini model for this key (tried: %s). Set gemini_model in config.json." % ", ".join(tried)
    except urllib.error.HTTPError as e:
        try:
            detail = json.loads(e.read()).get("error", {}).get("message", "")[:140]
        except Exception:
            detail = ""
        if e.code == 429:
            return "", "Gemini free limit reached. Wait a minute and try again."
        if e.code in (400, 401, 403):
            return "", "Gemini rejected the key (%s). Create a new key in aistudio.google.com and save it again. %s" % (e.code, detail)
        return "", "Gemini API error %s. %s" % (e.code, detail)
    except Exception as e:
        return "", "Could not reach the Gemini API: " + str(e)[:100]


def ai_pick(cfg):
    """Returns (provider, key, model). gemini_key wins unless ai_provider says claude."""
    want = str(cfg.get("ai_provider", "")).lower()
    gkey = cfg.get("gemini_key") or os.environ.get("GEMINI_API_KEY", "").strip()
    if want != "claude" and gkey:
        return "gemini", gkey, cfg.get("gemini_model") or "gemini-2.5-flash"
    if cfg.get("anthropic_key"):
        return "claude", cfg["anthropic_key"], cfg.get("anthropic_model") or "claude-sonnet-5-5"
    return "", "", ""


@app.post("/api/ai/key")
async def ai_key(request: Request):
    if not is_admin(request):
        return JSONResponse({"error": "admin only"}, status_code=403)
    try:
        body = await request.json()
    except Exception:
        body = {}
    key = str(body.get("key", "")).strip()
    cfg = alerts.load_cfg()
    if not key:
        cfg.pop("gemini_key", None)
    elif not re.fullmatch(r"[A-Za-z0-9._~+/=-]{20,300}", key):
        return JSONResponse({"error": "That does not look like an API key."}, status_code=400)
    else:
        cfg["gemini_key"] = key
        cfg.pop("ai_provider", None) if cfg.get("ai_provider") == "claude" and not cfg.get("anthropic_key") else None
    alerts.save_cfg(cfg)
    return {"ok": True, "provider": ai_pick(cfg)[0]}


@app.get("/api/ai/fundamental")
async def fa_get(sym: str = "XAUUSD"):
    sym = sym.upper()
    return {"result": alerts.load_cfg().get("fa", {}).get(sym), "ready": True}


@app.post("/api/ai/fundamental")
async def fa_save(request: Request):
    """Manual fundamental analysis: only admin writes, everyone reads."""
    if not is_admin(request):
        return JSONResponse({"error": "admin only"}, status_code=403)
    try:
        body = await request.json()
    except Exception:
        body = {}
    sym = str(body.get("sym", "XAUUSD")).upper()
    if not re.fullmatch(r"[A-Z0-9._#-]{1,30}", sym):
        return JSONResponse({"error": "Bad symbol"}, status_code=400)
    text = str(body.get("text", "")).strip()[:6000]
    cfg = alerts.load_cfg()
    fa = cfg.get("fa", {})
    if text:
        fa[sym] = {"text": text, "time": int(time.time())}
    else:
        fa.pop(sym, None)
    cfg["fa"] = fa
    alerts.save_cfg(cfg)
    return {"ok": True, "result": fa.get(sym)}


import ticks_api
ticks_api.attach(app, resolve_symbol)


if __name__ == "__main__":
    if not mt5.initialize():
        print("MT5 failed to start:", mt5.last_error())
        print("Open MT5 and log in to your demo account first.")
        raise SystemExit(1)
    auth.ensure_admin()
    host = os.environ.get("MYDESK_HOST", "127.0.0.1")
    port = int(os.environ.get("MYDESK_PORT", "8001"))
    print("My Desk 1: MT5 connected. Open http://localhost:%d in your browser." % port)
    print("  Tip: if you also run another My Desk copy, connect Telegram in only one of them.")
    _pc = alerts.load_cfg()
    _sg = _pc.get("telegram") or {}
    print("Signals and alerts on Telegram:", ("to " + str(_sg.get("name") or _sg.get("chat_id"))) if _sg.get("chat_id") else "not connected (Settings > Telegram alerts in My Desk)")
    if _sg.get("chat_id") and _sg.get("chat_id") == _pc.get("pay_tg_chat"):
        print("  WARNING: signals go to the same chat as payments. Open Settings > Telegram alerts in My Desk to fix it.")
    print("Payment notices on Telegram:", ("off" if _pc.get("pay_tg_off") else ("on, to " + str(_pc.get("pay_tg_name") or _pc.get("pay_tg_chat"))) if _pc.get("pay_tg_chat") else "not connected (Payment > Orders > Connect)"))
    if host != "127.0.0.1":
        import socket
        try:
            ip = socket.gethostbyname(socket.gethostname())
            print(f"On your phone (same Wi-Fi) open: http://{ip}:{port}")
        except Exception:
            pass
    uvicorn.run(app, host=host, port=port, log_level="warning")
