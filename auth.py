import base64
import hashlib
import hmac
import json
import os
import secrets
import time

HERE = os.path.dirname(os.path.abspath(__file__))
USERS_FILE = os.path.join(HERE, "users.json")
KEY_FILE = os.path.join(HERE, "secret.key")


def load_users():
    try:
        with open(USERS_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def save_users(users):
    tmp = USERS_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(users, f, indent=2)
    os.replace(tmp, USERS_FILE)


def hash_pw(password, salt=None):
    salt = salt or secrets.token_hex(16)
    h = hashlib.pbkdf2_hmac("sha256", password.encode(), bytes.fromhex(salt), 200_000).hex()
    return salt + "$" + h


def check_pw(password, stored):
    try:
        salt = stored.split("$")[0]
        return hmac.compare_digest(hash_pw(password, salt), stored)
    except Exception:
        return False


def _secret():
    if not os.path.exists(KEY_FILE):
        with open(KEY_FILE, "wb") as f:
            f.write(secrets.token_bytes(32))
    with open(KEY_FILE, "rb") as f:
        return f.read()


TOKEN_DAYS = 7


def end_sessions(rec):
    """Sign this user out everywhere (used when the password changes)."""
    rec["since"] = int(time.time())


def make_token(user, role, days=TOKEN_DAYS):
    payload = "%s|%s|%d" % (user, role, int(time.time()) + days * 86400)
    sig = hmac.new(_secret(), payload.encode(), "sha256").hexdigest()
    return base64.urlsafe_b64encode((payload + "|" + sig).encode()).decode()


def read_token(token):
    try:
        raw = base64.urlsafe_b64decode(token.encode()).decode()
        user, role, exp, sig = raw.rsplit("|", 3)
        good = hmac.new(_secret(), ("%s|%s|%s" % (user, role, exp)).encode(), "sha256").hexdigest()
        if not hmac.compare_digest(sig, good) or int(exp) < time.time():
            return None
        u = load_users().get(user)
        if not u or u.get("status", "active") != "active":
            return None
        if int(exp) - TOKEN_DAYS * 86400 < int(u.get("since", 0) or 0):
            return None  # signed in before the password was changed: sign in again
        return {"user": user, "role": u.get("role", "viewer")}
    except Exception:
        return None


def ensure_admin():
    """Create the built-in admin account the first time the server starts."""
    users = load_users()
    if "admin" not in users:
        users["admin"] = {"role": "admin", "hash": hash_pw("admin168"),
                          "status": "active", "default_pw": True}
        save_users(users)
