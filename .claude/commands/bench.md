---
description: Run a benchmark (usage /bench <suite> [engine] [sf])
argument-hint: "<tpch|tpcds|clickbench|iceberg-write|concurrency> [trino|spark] [scale]"
---
Follow the `run-benchmark` skill with suite `$1`, engine `${2:-trino}`, scale factor `${3:-0.01}`. Start with the smoke scale before anything larger.
