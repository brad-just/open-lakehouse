#!/usr/bin/env python3
"""Format tracked JSON files with 2-space indent (stdlib only). `--check` reports files that would change."""

import json
import subprocess
import sys

check = "--check" in sys.argv
files = subprocess.check_output(["git", "ls-files", "*.json"], text=True).split()
dirty = []
for f in files:
    with open(f, encoding="utf-8") as fh:
        raw = fh.read()
    out = json.dumps(json.loads(raw), indent=2, ensure_ascii=False) + "\n"
    if out != raw:
        dirty.append(f)
        if not check:
            with open(f, "w", encoding="utf-8") as fh:
                fh.write(out)
if dirty:
    print(("would reformat: " if check else "reformatted: ") + ", ".join(dirty))
    sys.exit(1 if check else 0)
print("json: ok")
