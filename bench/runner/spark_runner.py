#!/usr/bin/env python3
"""Spark-engine benchmark runner (submitted as a SparkApplication; see bench/k8s/spark-job.yaml.tmpl).
Reads the same query set as the Trino runner against tables already loaded by a Trino run (--skip-load semantics).
Spark SQL dialect differs from Trino SQL: failing queries are recorded with `error`, not fatal.
"""

import glob, json, os, re, sys, time, datetime
from pyspark.sql import SparkSession

suite, sf, profile = sys.argv[1], sys.argv[2], sys.argv[3]
spark = SparkSession.builder.appName("bench-%s" % suite).getOrCreate()
target = "bench_%s_sf%s" % (suite.replace("-", "_"), sf.replace(".", "_"))
spark.sql("USE lakehouse.%s" % target)


def subst(sql):
    # Upstream queries are Trino-templated: [\"]${database}[\"].${schema}.${prefix}table (quotes optional) -> lakehouse.<schema>.table
    sql = re.sub(
        r'"\$\{database\}\.\$\{schema\}\.(\w+)"', r"\1", sql
    )  # upstream quirk: aliases like "${database}.${schema}.itemrevenue"
    sql = re.sub(r'"?\$\{database\}"?\."?\$\{schema\}"?\."?(?:\$\{prefix\})?(\w+)"?', r"lakehouse.%s.\1" % target, sql)
    sql = sql.replace("${scale}", repr(float(sf)))
    return trino_to_spark(sql)


def trino_to_spark(sql):
    """Minimal Trino -> Spark SQL dialect translation for the upstream benchmark queries."""
    sql = re.sub(r'"([^"]+)"', r"`\1`", sql)  # "ident" -> `ident`
    sql = re.sub(r"DECIMAL\s+'(-?[\d.]+)'", r"\1BD", sql)  # DECIMAL '0.9' -> 0.9BD
    sql = re.sub(
        r"OFFSET\s+(\d+)\s+LIMIT\s+(\d+)", r"LIMIT \2 OFFSET \1", sql, flags=re.I
    )  # Trino order -> Spark order
    return sql


def load_queries():
    d = "/opt/queries/%s" % suite
    if os.path.exists(os.path.join(d, "queries.sql")):  # one query per line (ClickBench)
        lines = [l.strip().rstrip(";") for l in open(os.path.join(d, "queries.sql")) if l.strip()]
        return [("q%02d" % i, l) for i, l in enumerate(lines)]
    return [(os.path.basename(p)[:-4], open(p).read().strip().rstrip(";")) for p in sorted(glob.glob(d + "/q*.sql"))]


ONLY = re.compile(os.environ.get("BENCH_ONLY") or ".*")
RUNS = int(os.environ.get("BENCH_RUNS") or 3)
queries = []
for qid, text in load_queries():
    if not ONLY.search(qid):
        continue
    sql = subst(text)
    runs = []
    err = None
    for _ in range(RUNS):
        t0 = time.time()
        try:
            spark.sql(sql).collect()
        except Exception as e:
            err = str(e)[:300]
            break
        runs.append(time.time() - t0)
    row = {"id": qid, "runs": runs}
    if err:
        row["error"] = err
    queries.append(row)
res = {
    "schema_version": 1,
    "suite": suite,
    "engine": "spark",
    "scale_factor": float(sf),
    "started_at": datetime.datetime.utcnow().isoformat() + "Z",
    "environment": {
        "profile": profile,
        "storage_backend": os.environ.get("BENCH_STORAGE_BACKEND", "unknown"),
        "postgres_backend": os.environ.get("BENCH_POSTGRES_BACKEND", "unknown"),
    },
    "queries": queries,
}
print("RESULT_JSON_BEGIN")
print(json.dumps(res, indent=1))
print("RESULT_JSON_END")
