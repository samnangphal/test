import getpass
import re

import auth

print("Create or update a login for My Desk")
name = input("Username (letters/numbers, e.g. kkk): ").strip().lower()
if not re.fullmatch(r"[a-z0-9._@-]{2,40}", name):
    raise SystemExit("Username must be 2-40 characters: letters, numbers . _ - @")
role = input("Role - admin (full access) or viewer (look only) [admin]: ").strip().lower() or "admin"
if role not in ("admin", "viewer"):
    raise SystemExit("Role must be admin or viewer")
print("Note: Windows shows nothing while you type a password. That is normal.")
pw = getpass.getpass("Password (at least 8 characters): ")
if len(pw) < 8:
    raise SystemExit("Password is too short.")
if pw != getpass.getpass("Type the password again: "):
    raise SystemExit("The two passwords did not match.")
users = auth.load_users()
users[name] = {"role": role, "hash": auth.hash_pw(pw), "status": "active"}
auth.save_users(users)
print("Saved. User '%s' (%s) can now log in." % (name, role))
