"""One trading account = one MT5 copy = one of these workers.

server.py starts this for every account saved with an MT5 folder. It connects to that MT5 copy
(never to the main one that feeds the chart) and runs the same order code as server.py.
It only listens on 127.0.0.1 and needs the key in worker.key, so nothing outside this PC can use it.

Run by hand to test:  py -3.12 mt5worker.py --id a123 --port 8801
"""
import argparse
import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

import MetaTrader5 as mt5

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import server as S  # reuses place_market, close_position, ... and the live/demo guard

LOCK = threading.Lock()
STATE = {"ready": False, "error": "starting"}


def load_acct(aid):
    for a in S.acc_load():
        if a.get("id") == aid:
            return a
    return None


def connect(a):
    """Attach to this account's own MT5 copy. Logs in only if a password was saved."""
    mt5.shutdown()
    kw = {"path": S.terminal_exe(a.get("path")), "timeout": 90000, "portable": True}
    pw = S.acc_password(a)  # stored protected; only opened here, on this PC
    if pw:
        kw.update(login=int(a["login"]), password=pw, server=a["server"])
    ok = mt5.initialize(**kw)
    if not ok and kw.get("portable"):
        kw["portable"] = False  # an MT5 installed normally (not portable) still works this way
        ok = mt5.initialize(**kw)
    if not ok:
        STATE.update(ready=False, error="MT5 copy did not start: %s" % (mt5.last_error(),))
        return False
    ai = mt5.account_info()
    if ai is None and kw.get("portable") and not pw:
        mt5.shutdown()  # maybe a normal (not portable) install that is already logged in
        kw["portable"] = False
        if mt5.initialize(**kw):
            ai = mt5.account_info()
    if ai is None:
        STATE.update(ready=False, error="MT5 copy is open but not logged in. Log in inside that MT5 and press Start.")
        return False
    if str(ai.login) != str(a.get("login")):
        STATE.update(ready=True, error="logged in to %s, not %s" % (ai.login, a.get("login")))
        return True
    STATE.update(ready=True, error="")
    return True


def server_up():
    """True while the My Desk server (START.bat window) is running."""
    import socket
    try:
        socket.create_connection(("127.0.0.1", int(os.environ.get("MYDESK_PORT", "8001"))), timeout=2).close()
        return True
    except OSError:
        return False


def close_my_mt5(a):
    """Close this helper's own MT5 copy (never the main MT5 that feeds the chart)."""
    try:
        mt5.shutdown()
    except Exception:
        pass
    if os.name != "nt" or not a.get("path"):
        return
    try:
        import subprocess
        exe = S.terminal_exe(a.get("path")).replace("'", "''")
        subprocess.run(["powershell", "-NoProfile", "-Command",
                        "Get-Process terminal64 -ErrorAction SilentlyContinue | Where-Object { $_.Path -eq '%s' } | Stop-Process -Force" % exe],
                       timeout=20, creationflags=0x08000000, capture_output=True)
    except Exception:
        pass


def keep_alive(a):
    down = 0
    while True:
        time.sleep(15)
        if server_up():
            down = 0
        else:
            down += 1
            if down >= 3:  # server closed for 45 seconds: close this MT5 copy and stop
                close_my_mt5(a)
                os._exit(0)
            continue
        with LOCK:
            try:
                if mt5.terminal_info() is None:
                    STATE.update(ready=False, error="MT5 copy was closed")  # do not open it again by itself
            except Exception as e:
                STATE.update(ready=False, error=str(e))


def make_handler(aid, key):
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def send(self, code, obj):
            b = json.dumps(obj).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(b)))
            self.end_headers()
            self.wfile.write(b)

        def do_POST(self):
            if self.headers.get("X-Key", "") != key:
                return self.send(403, {"out": {"error": "bad key"}, "code": 403})
            n = int(self.headers.get("Content-Length", 0) or 0)
            try:
                d = json.loads(self.rfile.read(n) or b"{}")
            except Exception:
                d = {}
            fn = S.RPC.get(str(d.get("fn", "")))
            if fn is None:
                return self.send(400, {"out": {"error": "unknown call"}, "code": 400})
            a = load_acct(aid) or {}
            with LOCK:
                if not STATE["ready"]:
                    connect(a)
                if not STATE["ready"]:
                    return self.send(200, {"out": {"error": STATE["error"]}, "code": 503})
                ai = mt5.account_info()
                if d.get("fn") != "account_now" and (ai is None or str(ai.login) != str(a.get("login"))):
                    have = ai.login if ai else "nothing"
                    return self.send(200, {"out": {"error": "Safety stop: this MT5 copy is logged in to %s, not %s. Log it in to the right account first." % (have, a.get("login"))}, "code": 409})
                try:
                    out, code = fn(*(d.get("args") or []))
                except Exception as e:
                    out, code = {"error": "Worker error: %s" % e}, 500
            self.send(200, {"out": out, "code": code})

    return H


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", required=True)
    ap.add_argument("--port", type=int, required=True)
    args = ap.parse_args()
    a = load_acct(args.id)
    if a is None or not a.get("path"):
        print("No saved account with id", args.id, "and an MT5 folder.")
        raise SystemExit(1)
    key = S.worker_key()
    S.GUARD_ID = args.id  # the live switch of THIS account decides live trading here
    with LOCK:
        connect(a)
    print("worker %s: %s" % (args.id, STATE["error"] or "connected to %s" % a.get("login")), flush=True)
    threading.Thread(target=keep_alive, args=(a,), daemon=True).start()
    HTTPServer(("127.0.0.1", args.port), make_handler(args.id, key)).serve_forever()


if __name__ == "__main__":
    main()
