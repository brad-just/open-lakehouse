# Benchmarks

| Suite | What | Data | Scale factor means |
|---|---|---|---|
| `tpch` | 22 queries | Trino `tpch` connector → Iceberg | TPC-H SF (0.01 = smoke) |
| `tpcds` | 99 queries (+variants) | Trino `tpcds` connector → Iceberg | TPC-DS SF |
| `clickbench` | 43 queries, one wide table | public parquet via pyiceberg | number of `hits_N.parquet` partitions |
| `iceberg-write` | CTAS/INSERT/optimize/expire throughput | TPC-H lineitem | TPC-H SF |
| `concurrency` | throughput/p95 at 1/4/16 clients | TPC-H | TPC-H SF |

```
make images && kind load docker-image open-lakehouse/bench:dev --name lakehouse   # local
make bench SUITE=tpch ENGINE=trino SF=0.01
make bench-report
```
Results are JSON (`schemas/bench-result.schema.json`) with profile/backend/worker metadata so runs are comparable. Scale-out curves: change Trino `server.workers` in the profile, redeploy, rerun `concurrency`.
Results are *derived from* TPC benchmarks and are not official TPC results. Query text is fetched at image build time from upstream (pinned), not vendored.

**Status (verified on a single-node kind cluster, 12 GB VM, `local` profile; every query/step passes)**:

| Suite | Engine | Scale | Result |
|---|---|---|---|
| TPC-H | Trino | SF0.01 | 22/22 |
| TPC-DS | Trino | SF1 | 103/103 (at SF0.01 q90 divides by zero on the tiny data, so SF1 is the default check) |
| ClickBench | Trino | 1 partition | 43/43 |
| Iceberg write | Trino | SF1 | CTAS, INSERT, optimize OK |
| Concurrency | Trino | SF1 | 1/4/16 clients OK |
| TPC-H | Spark | SF0.01 | 22/22 |
| TPC-DS | Spark | SF1 | 103/103 |
| ClickBench | Spark | 1 partition | 43/43 |

The Spark engine (SparkApplication, 1 driver + 1 executor at 2 GiB each, Iceberg REST catalog on Polaris, S3FileIO to SeaweedFS) runs the same upstream Trino-dialect queries after a small translation in `bench/spark_runner.py` (quoted identifiers, `DECIMAL 'x'` literals, `OFFSET .. LIMIT`, upstream alias quirks). Its first query includes a ~80 s JVM warm-up. Numbers at these scales prove the pipeline, not performance.
Not yet verified: cloud profiles and scale factors above 1. Spark reads tables a Trino run of the same suite and scale loaded first (`make bench ENGINE=trino` then `ENGINE=spark`; pass the scale as it was spelled for the load, e.g. `1.0`). Spark needs memory: scale Trino/Superset down or use a 12 GB VM. Debug helpers: `BENCH_ONLY='^(q01|q02)$'` and `BENCH_RUNS=1` limit a Spark run. Iceberg `expire_snapshots` is not benchmarked: table GC settings under Polaris have not been checked.
