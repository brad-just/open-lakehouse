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

**Status**: runner code is written but NOT yet exercised against a live cluster; Spark engine support (`bench/k8s/spark-job.yaml.tmpl`) is a template that `run.sh` does not yet render — first target for hardening.
