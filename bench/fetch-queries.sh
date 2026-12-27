#!/usr/bin/env bash
# Fetch benchmark query text from upstream at image build time (pinned refs). Queries are NOT vendored in this repo:
# TPC-H / TPC-DS text is governed by the TPC EULA; results from these are "derived from" TPC benchmarks, not official.
set -euo pipefail
OUT=${1:?output dir}
TRINO_REF=${TRINO_REF:-484}                 # trinodb/trino tag providing tpch/tpcds queries (Apache-2.0)
CLICKBENCH_REF=${CLICKBENCH_REF:-main}      # TODO: pin to a commit SHA
RAW=https://raw.githubusercontent.com
mkdir -p "$OUT/tpch" "$OUT/tpcds" "$OUT/clickbench"
for i in $(seq -w 1 22); do
  curl -fsSL "$RAW/trinodb/trino/$TRINO_REF/testing/trino-benchmark-queries/src/main/resources/sql/trino/tpch/q$i.sql" -o "$OUT/tpch/q$i.sql"
done
# TPC-DS: q01..q99 plus Trino variant files (q14a, q14b, ...); list via the GitHub contents API is avoided to keep the build offline-friendly.
for i in $(seq -w 1 99); do
  for suffix in "" a b; do
    curl -fsSL "$RAW/trinodb/trino/$TRINO_REF/testing/trino-benchmark-queries/src/main/resources/sql/trino/tpcds/q$i$suffix.sql" -o "$OUT/tpcds/q$i$suffix.sql" 2>/dev/null || rm -f "$OUT/tpcds/q$i$suffix.sql"
  done
done
curl -fsSL "$RAW/ClickHouse/ClickBench/$CLICKBENCH_REF/trino/queries.sql" -o "$OUT/clickbench/queries.sql"  # Trino-dialect variant
echo "fetched: tpch=$(find "$OUT/tpch" -type f | wc -l) tpcds=$(find "$OUT/tpcds" -type f | wc -l) clickbench=$(wc -l < "$OUT/clickbench/queries.sql") lines"
