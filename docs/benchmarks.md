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

**Status (verified on a single-node kind cluster, `ci` profile, Trino engine)**: TPC-H SF0.01 22/22 queries, TPC-DS SF0.01 102/103 (q90 divides by zero on the tiny dataset), ClickBench 1 partition 43/43, Iceberg write (CTAS/INSERT/optimize) and concurrency (1/4/16 clients) all run and validate against the result schema. Numbers at these scales say nothing about performance — they prove the pipeline. Not yet verified: Spark engine (`bench/k8s/spark-job.yaml.tmpl` is a template `run.sh` does not render), cloud profiles, scale factors >= 1.
Iceberg `expire_snapshots` is not benchmarked: Nessie-created tables have GC disabled.
