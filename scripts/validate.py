#!/usr/bin/env python3
"""Deterministic repo validation — the gate agents and CI both rely on.

Checks (no cluster needed):
  1. registry + profiles match their JSON schemas
  2. every `needs` target exists, dependency graph is acyclic
  3. every component has components/<name>/values.yaml.gotmpl (local charts exist)
  4. every storage backend referenced by a profile has a directory, and provides files for each
     component that `uses: [storage]` (so a new backend can't silently skip a component)
  5. no obvious secrets committed
Exit code != 0 on failure.
"""
import io, json, os, re, sys
import yaml, jsonschema

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
errors = []

def load(path):
    with io.open(os.path.join(ROOT, path), encoding="utf-8") as f:
        return yaml.safe_load(f)

def schema(name):
    with io.open(os.path.join(ROOT, "schemas", name), encoding="utf-8") as f:
        return json.load(f)

def err(msg):
    errors.append(msg)

reg = load("components/registry.yaml")
try:
    jsonschema.validate(reg, schema("registry.schema.json"))
except jsonschema.ValidationError as e:
    err("registry: %s at %s" % (e.message, "/".join(map(str, e.path))))
comps = reg.get("components", {})

# 2. graph
for name, c in comps.items():
    for dep in c.get("needs", []):
        if dep not in comps:
            err("%s needs unknown component %s" % (name, dep))
def cyc(n, stack):
    if n in stack:
        err("dependency cycle: %s" % " -> ".join(stack + [n])); return
    for d in comps.get(n, {}).get("needs", []):
        if d in comps: cyc(d, stack + [n])
for n in comps: cyc(n, [])

# 3. component files
for name, c in comps.items():
    if not os.path.isfile(os.path.join(ROOT, "components", name, "values.yaml.gotmpl")):
        err("components/%s/values.yaml.gotmpl missing" % name)
    if c["repo"] == "local" and not os.path.isdir(os.path.join(ROOT, c["chart"])):
        err("local chart %s missing" % c["chart"])
    if c["repo"] != "local" and c["repo"] not in reg["repositories"]:
        err("%s uses unknown repo %s" % (name, c["repo"]))

# profiles + backends
storage_backends = set()
for prof in sorted(os.listdir(os.path.join(ROOT, "profiles"))):
    pf = os.path.join("profiles", prof, "profile.yaml")
    if not os.path.isfile(os.path.join(ROOT, pf)):
        continue
    p = load(pf)
    try:
        jsonschema.validate(p, schema("profile.schema.json"))
    except jsonschema.ValidationError as e:
        err("%s: %s" % (pf, e.message))
    storage_backends.add(p["storage"]["backend"])
    for cname in (p.get("components") or {}):
        if cname not in comps:
            err("%s overrides unknown component %s" % (pf, cname))
for b in sorted(storage_backends):
    for name, c in comps.items():
        if "storage" in c.get("uses", []):
            f = os.path.join("backends", "storage", b, name + ".yaml.gotmpl")
            if not os.path.isfile(os.path.join(ROOT, f)):
                err("storage backend %s lacks %s" % (b, f))

# 4b. pipelines: schema, directory == name, SQL layers, unique silver/gold table names
pipes = {}
pdir = os.path.join(ROOT, "pipelines")
if os.path.isdir(pdir):
    seen_tables = {}
    for d in sorted(os.listdir(pdir)):
        pf = os.path.join("pipelines", d, "pipeline.yaml")
        if not os.path.isfile(os.path.join(ROOT, pf)):
            continue
        spec = load(pf)
        try:
            jsonschema.validate(spec, schema("pipeline.schema.json"))
        except jsonschema.ValidationError as e:
            err("%s: %s" % (pf, e.message)); continue
        if spec["name"] != d:
            err("%s: name %r must equal its directory %r" % (pf, spec["name"], d))
        for layer in ("silver", "gold"):
            ldir = os.path.join(pdir, d, layer)
            for f in sorted(os.listdir(ldir)) if os.path.isdir(ldir) else []:
                if not f.endswith(".sql"):
                    err("pipelines/%s/%s/%s: only .sql files are allowed" % (d, layer, f)); continue
                table = re.sub(r"^\d+_", "", f[:-4])
                if not re.match(r"^[a-z][a-z0-9_]*$", table):
                    err("pipelines/%s/%s/%s: table name %r must match [a-z][a-z0-9_]*" % (d, layer, f, table))
                key = layer + "." + table
                if key in seen_tables:
                    err("pipelines/%s/%s/%s: table %s is also built by pipeline %s" % (d, layer, f, key, seen_tables[key]))
                seen_tables[key] = d
                sql = io.open(os.path.join(ldir, f), encoding="utf-8").read()
                if not re.search(r"^\s*(--[^\n]*\n\s*)*(select|with)\b", sql, re.I):
                    err("pipelines/%s/%s/%s: must be a single SELECT (or WITH ...) statement" % (d, layer, f))
        pipes[d] = spec

# 5. secret smell (cheap; CI also runs gitleaks)
pat = re.compile(r"(AKIA[0-9A-Z]{16}|-----BEGIN (RSA |EC )?PRIVATE KEY-----|password\s*[:=]\s*[\"']?[A-Za-z0-9/+]{16,})", re.I)
skip = {".git", ".terraform", "node_modules", ".venv", "__pycache__", ".pytest_cache"}
for dp, dn, fn in os.walk(ROOT):
    dn[:] = [d for d in dn if d not in skip]
    for f in fn:
        if f in ("validate.py",):
            continue
        p = os.path.join(dp, f)
        try:
            txt = io.open(p, encoding="utf-8").read()
        except Exception:
            continue
        if pat.search(txt):
            err("possible secret in %s" % os.path.relpath(p, ROOT))

if errors:
    print("validate: FAILED")
    for e in errors: print("  - " + e)
    sys.exit(1)
print("validate: ok (%d components, %d pipelines, storage backends checked: %s)" % (len(comps), len(pipes), ", ".join(sorted(storage_backends))))
