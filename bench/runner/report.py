#!/usr/bin/env python3
"""Summarise / validate benchmark result files. Python 3.6+ compatible, stdlib + jsonschema only.
report.py <dir>                      Markdown table of all results
report.py <dir> --validate <file>    Validate one result against schemas/bench-result.schema.json
"""

import glob, json, os, statistics, sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def validate(path):
    import jsonschema

    schema = json.load(open(os.path.join(ROOT, "schemas", "bench-result.schema.json")))
    jsonschema.validate(json.load(open(path)), schema)
    print("valid: " + path)


def summarize(d):
    print("| suite | engine | sf | profile | storage | queries | failed | total median (s) |")
    print("|---|---|---|---|---|---|---|---|")
    for p in sorted(glob.glob(os.path.join(d, "*.json"))):
        r = json.load(open(p))
        q = r["queries"]
        failed = sum(1 for x in q if x.get("error"))
        total = sum(statistics.median(x["runs"]) for x in q if x["runs"] and not x.get("error"))
        e = r["environment"]
        print(
            "| %s | %s | %s | %s | %s | %d | %d | %.2f |"
            % (r["suite"], r["engine"], r["scale_factor"], e["profile"], e["storage_backend"], len(q), failed, total)
        )


if __name__ == "__main__":
    if "--validate" in sys.argv:
        validate(sys.argv[sys.argv.index("--validate") + 1])
    else:
        summarize(sys.argv[1] if len(sys.argv) > 1 else "bench/results")
