---
name: run-benchmark
description: Run and compare performance benchmarks (TPC-H, TPC-DS, ClickBench, Iceberg write, concurrency) against the platform. Use for performance, load or comparison requests.
---
# Run a benchmark

Suites live in `bench/suites/`. Scale factor: TPC = SF (0.01 for a smoke run, 1/10/100 real), ClickBench = number of parquet partitions.
1. Ensure the platform is healthy (`make test`), and that images are built/published (`make images`; on kind: `kind load docker-image open-lakehouse/bench:dev --name lakehouse`).
2. Smoke first: `make bench SUITE=tpch ENGINE=trino SF=0.01`. Only then scale up — warn the user about cost/time at SF >= 100 on cloud profiles.
3. `make bench SUITE=<s> ENGINE=<trino|spark> SF=<n>`; results land in `bench/results/*.json` (schema-validated).
4. `make bench-report`. When comparing two runs, check they share profile, scale factor, worker count and component versions; list any differences before drawing conclusions. Failed queries (`error`) are reported, never silently dropped.
5. Trino/Spark SQL dialects differ: Spark failures on TPC queries are expected to be dialect issues unless proven otherwise.
Results are "derived from" TPC benchmarks, not official TPC results — say so in any write-up.
