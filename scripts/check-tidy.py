"""Check the module against the local versions selected by the Go workspace."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

go = sys.argv[1]
workspace = Path(os.environ["GOWORK"]).resolve()
work = json.loads(subprocess.check_output([go, "work", "edit", "-json", workspace]))
with tempfile.TemporaryDirectory() as tmp:
    modfile = Path(tmp) / "check.mod"
    shutil.copyfile("go.mod", modfile)
    if Path("go.sum").exists():
        shutil.copyfile("go.sum", modfile.with_suffix(".sum"))
    env = {**os.environ, "GOWORK": "off"}
    edits = []
    for rule in work.get("Replace") or []:
        old, new = rule["Old"], rule["New"]
        source = old["Path"]
        if old.get("Version"):
            source += "@" + old["Version"]
        if new.get("Version"):
            target = new["Path"] + "@" + new["Version"]
        else:
            target = str((workspace.parent / new["Path"]).resolve())
        edits.append(f"-replace={source}={target}")
    if edits:
        subprocess.run([go, "mod", "edit", f"-modfile={modfile}", *edits], env=env, check=True)
    subprocess.run([go, "mod", "tidy", "-diff", f"-modfile={modfile}"], env=env, check=True)
