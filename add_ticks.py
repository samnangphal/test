"""Run once:  py -3.12 add_ticks.py
Adds the footprint / session volume profile data feed to server.py (a backup is kept as server.py.bak)."""
import os, re, shutil, sys
here = os.path.dirname(os.path.abspath(__file__))
sp = os.path.join(here, "server.py")
if not os.path.exists(os.path.join(here, "ticks_api.py")):
    sys.exit("ticks_api.py is missing. Put it in the same folder as server.py.")
src = open(sp, encoding="utf-8").read()
if "ticks_api.attach" in src:
    sys.exit("Already added. Nothing to do. Just restart the server.")
m = list(re.finditer(r'^if __name__ == ["\']__main__["\']:', src, re.M))
if not m:
    sys.exit("Could not find the start block in server.py. Send me the last 30 lines of server.py.")
shutil.copyfile(sp, sp + ".bak")
i = m[-1].start()
add = "import ticks_api\nticks_api.attach(app, resolve_symbol)\n\n\n"
open(sp, "w", encoding="utf-8").write(src[:i] + add + src[i:])
print("Done. Backup saved as server.py.bak. Now close the server window and start it again.")
