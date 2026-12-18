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

**Status (verified on a single-node kind cluster, local/ci profiles)**: on the Trino engine TPC-H SF0.01 22/22 queries, TPC-DS SF0.01 102/103 (q90 divides by zero on the tiny dataset), ClickBench 1 partition 43/43, Iceberg write (CTAS/INSERT/optimize) and concurrency (1/4/16 clients). On the Spark engine (SparkApplication, 1 driver + 1 executor, Iceberg REST catalog on Nessie, S3FileIO to SeaweedFS) TPC-H SF0.01 22/22; the first query includes a ~80 s JVM/class-loading warm-up, so use the later runs. Numbers at these scales prove the pipeline, not performance.
Not yet verified: cloud profiles, scale factors >= 1, Spark on TPC-DS/ClickBench. Spark runs the Trino-dialect query text unchanged, which happened to work for TPC-H; failures are recorded per query. Run the same suite and scale with `ENGINE=trino` first (it loads the data). Iceberg `expire_snapshots` is not benchmarked: Nessie-created tables have GC disabled.
