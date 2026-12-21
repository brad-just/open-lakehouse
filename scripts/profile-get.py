#!/usr/bin/env -S uv run --quiet --no-project --with pyyaml python
"""Print a value from a profile: profile-get.py <profile> <dotted.key>. UTF-8 safe on old Pythons."""

import io, sys, yaml

d = yaml.safe_load(io.open("profiles/%s/profile.yaml" % sys.argv[1], encoding="utf-8"))
for k in sys.argv[2].split("."):
    d = d[k]
print(d)
