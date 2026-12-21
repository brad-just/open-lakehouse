#!/usr/bin/env python3
"""Benchmark runner (Trino engine). Emits one JSON document matching schemas/bench-result.schema.json
between RESULT_JSON_BEGIN / RESULT_JSON_END markers on stdout.

Env: TRINO_HOST TRINO_PORT BENCH_QUERIES_DIR BENCH_SUITES_DIR BENCH_PROFILE BENCH_STORAGE_BACKEND BENCH_POSTGRES_BACKEND
"""

import argparse, glob, json, os, statistics, sys, time, datetime
from concurrent.futures import ThreadPoolExecutor

import yaml
import trino

CATALOG = "iceberg"


def conn(schema=None):
    return trino.dbapi.connect(
        host=os.environ.get("TRINO_HOST", "trino.trino.svc.cluster.local"),
        port=int(os.environ.get("TRINO_PORT", "8080")),
        user="bench",
        catalog=CATALOG,
        schema=schema,
    )


def run_sql(sql, schema=None):
    cur = conn(schema).cursor()
    cur.execute(sql)
    return cur.fetchall()


def sf_schema(sf):
    return "tiny" if sf <= 0.01 else "sf%d" % int(sf)


def load_connector(suite, sf, target):
    run_sql("CREATE SCHEMA IF NOT EXISTS %s.%s" % (CATALOG, target))
    for t in suite["tables"]:
        run_sql("DROP TABLE IF EXISTS %s.%s.%s" % (CATALOG, target, t))
        run_sql(
            "CREATE TABLE %s.%s.%s AS SELECT * FROM %s.%s.%s"
            % (CATALOG, target, t, suite["connector_catalog"], sf_schema(sf), t)
        )


def normalize_clickbench(arrow):
    """The public parquet stores strings as binary, times as epoch seconds and EventDate as an integer day count;
    ClickBench's Trino queries expect varchar / timestamp / date, so convert before writing the Iceberg table."""
    import pyarrow as pa, pyarrow.compute as pc

    for i, f in enumerate(arrow.schema):
        col = arrow.column(i)
        if pa.types.is_binary(f.type) or pa.types.is_large_binary(f.type):
            arrow = arrow.set_column(i, f.name, col.cast(pa.string()))
        elif f.name in ("EventTime", "ClientEventTime", "LocalEventTime"):
            arrow = arrow.set_column(i, f.name, pc.multiply(col.cast(pa.int64()), 1000000).cast(pa.timestamp("us")))
        elif f.name == "EventDate" and pa.types.is_integer(f.type):
            arrow = arrow.set_column(i, f.name, col.cast(pa.int32()).cast(pa.date32()))
    return arrow


def load_clickbench(sf, target):
    # Loads `sf` partitions of the public ClickBench parquet into an Iceberg table via pyiceberg (REST catalog = Nessie).
    import io, requests, pyarrow.parquet as pq
    from pyiceberg.catalog import load_catalog

    props = {
        "type": "rest",
        "uri": os.environ.get("ICEBERG_REST_URI", "http://nessie.nessie.svc.cluster.local:19120/iceberg/"),
    }
    if os.environ.get("BENCH_STORAGE_BACKEND") == "seaweedfs":  # static creds only exist for local SeaweedFS
        props.update(
            {
                "s3.endpoint": os.environ["S3_ENDPOINT"],
                "s3.access-key-id": os.environ["S3_ACCESS_KEY"],
                "s3.secret-access-key": os.environ["S3_SECRET_KEY"],
                "s3.path-style-access": "true",
            }
        )
    cat = load_catalog("lakehouse", **props)
    cat.create_namespace_if_not_exists(target)
    ident = "%s.hits" % target
    if cat.table_exists(ident):
        cat.drop_table(ident)
    table = None
    for i in range(max(1, int(sf))):
        url = "https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_%d.parquet" % i
        data = requests.get(url, timeout=600).content
        arrow = normalize_clickbench(pq.read_table(io.BytesIO(data)))
        if table is None:
            table = cat.create_table(ident, schema=arrow.schema)
        table.append(arrow)


def timed(sql, schema):
    t0 = time.time()
    try:
        run_sql(sql, schema)
        return time.time() - t0, None
    except Exception as e:  # record failures, never abort the whole suite
        return time.time() - t0, str(e)[:300]


def subst(sql, target, sf):
    # Upstream Trino benchmark queries are templated: "${database}"."${schema}"."${prefix}table", ${scale}
    return (
        sql.replace("${database}", CATALOG)
        .replace("${schema}", target)
        .replace("${prefix}", "")
        .replace("${scale}", repr(float(sf)))
    )


def load_queries(suite, target, sf):
    q = suite["queries"]
    base = os.environ.get("BENCH_QUERIES_DIR", "/opt/queries")
    if "dir" in q:
        return [
            (os.path.basename(p)[:-4], subst(open(p).read().strip().rstrip(";"), target, sf))
            for p in sorted(glob.glob(os.path.join(base, q["dir"], q["pattern"])))
        ]
    lines = [l.strip().rstrip(";") for l in open(os.path.join(base, q["file"])) if l.strip()]
    return [("q%02d" % i, l) for i, l in enumerate(lines)]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--suite", required=True)
    ap.add_argument("--engine", default="trino")
    ap.add_argument("--sf", type=float, default=1)
    ap.add_argument("--profile", default="local")
    ap.add_argument("--runs", type=int)
    ap.add_argument("--skip-load", action="store_true")
    a = ap.parse_args()
    suite_dir = os.environ.get("BENCH_SUITES_DIR", "/opt/suites")
    suite = yaml.safe_load(open(os.path.join(suite_dir, a.suite, "suite.yaml")))
    runs = a.runs or suite.get("runs", 3)
    target = "bench_%s_sf%s" % (a.suite.replace("-", "_"), str(a.sf).replace(".", "_"))
    started = datetime.datetime.utcnow().isoformat() + "Z"
    queries = []

    if a.suite == "iceberg-write":
        run_sql("CREATE SCHEMA IF NOT EXISTS iceberg.%s" % target)
        run_sql("DROP TABLE IF EXISTS iceberg.%s.li" % target)
        src = "tpch.%s.lineitem" % sf_schema(a.sf)
        t, e = timed("CREATE TABLE iceberg.%s.li AS SELECT * FROM %s" % (target, src), None)
        queries.append({"id": "ctas_lineitem", "runs": [t], **({"error": e} if e else {})})
        ins = [timed("INSERT INTO iceberg.%s.li SELECT * FROM %s" % (target, src), None)[0] for _ in range(runs)]
        queries.append({"id": "insert_lineitem", "runs": ins})
        t, e = timed("ALTER TABLE iceberg.%s.li EXECUTE optimize" % target, None)
        queries.append({"id": "optimize", "runs": [t], **({"error": e} if e else {})})
    else:
        if not a.skip_load and suite.get("loader") == "trino-connector":
            load_connector(suite, a.sf, target)
        if not a.skip_load and suite.get("loader") == "clickbench":
            load_clickbench(a.sf, target)
        qs = load_queries(suite, target, a.sf)
        if suite.get("concurrency_levels"):
            for n in suite["concurrency_levels"]:
                lat = []
                t0 = time.time()
                work = [q for _, q in qs] * max(1, runs)
                with ThreadPoolExecutor(max_workers=n) as ex:
                    for t, _e in ex.map(lambda sql: timed(sql, target), work):
                        lat.append(t)
                wall = time.time() - t0
                queries.append(
                    {
                        "id": "clients_%d" % n,
                        "runs": lat,
                        "wall_seconds": wall,
                        "qps": len(work) / wall,
                        "p95": sorted(lat)[int(0.95 * (len(lat) - 1))],
                    }
                )
        else:
            for qid, sql in qs:
                rs, err = [], None
                for _ in range(runs):
                    t, e = timed(sql, target)
                    rs.append(t)
                    err = err or e
                    if e:
                        break
                row = {"id": qid, "runs": rs}
                if err:
                    row["error"] = err
                queries.append(row)

    result = {
        "schema_version": 1,
        "suite": a.suite,
        "engine": a.engine,
        "scale_factor": a.sf,
        "started_at": started,
        "environment": {
            "profile": a.profile,
            "storage_backend": os.environ.get("BENCH_STORAGE_BACKEND", "unknown"),
            "postgres_backend": os.environ.get("BENCH_POSTGRES_BACKEND", "unknown"),
            "workers": int(os.environ.get("BENCH_TRINO_WORKERS", "0")),
        },
        "queries": queries,
    }
    print("RESULT_JSON_BEGIN")
    print(json.dumps(result, indent=1))
    print("RESULT_JSON_END")


if __name__ == "__main__":
    sys.exit(main())
