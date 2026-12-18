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
    # Upstream queries are Trino-templated: "${database}"."${schema}"."${prefix}table" -> lakehouse.<schema>.table
    sql = re.sub(r'"\$\{database\}"\."\$\{schema\}"\."\$\{prefix\}(\w+)"', r"lakehouse.%s.\1" % target, sql)
    return sql.replace("${scale}", repr(float(sf)))

queries = []
for p in sorted(glob.glob("/opt/queries/%s/q*.sql" % suite)):
    sql = subst(open(p).read().strip().rstrip(";")); runs = []; err = None
    for _ in range(3):
        t0 = time.time()
        try: spark.sql(sql).collect()
        except Exception as e: err = str(e)[:300]; break
        runs.append(time.time() - t0)
    row = {"id": os.path.basename(p)[:-4], "runs": runs}
    if err: row["error"] = err
    queries.append(row)
res = {"schema_version": 1, "suite": suite, "engine": "spark", "scale_factor": float(sf),
       "started_at": datetime.datetime.utcnow().isoformat() + "Z",
       "environment": {"profile": profile, "storage_backend": os.environ.get("BENCH_STORAGE_BACKEND", "unknown"),
                       "postgres_backend": os.environ.get("BENCH_POSTGRES_BACKEND", "unknown")}, "queries": queries}
print("RESULT_JSON_BEGIN"); print(json.dumps(res, indent=1)); print("RESULT_JSON_END")
