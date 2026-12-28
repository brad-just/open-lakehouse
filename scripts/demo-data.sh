#!/usr/bin/env bash
# Load demo data into the Iceberg catalog (Trino -> Polaris -> object store) and register Trino in Superset.
#   scripts/demo-data.sh [tiny|sf1]     default: tiny (~1.5M rows total). sf1 is ~8.7M rows in lineitem alone.
# Creates iceberg.demo.{customer,orders,lineitem,part,supplier,nation,region} from the TPC-H generator
# plus a view iceberg.demo.revenue_by_nation. Safe to re-run (drops and recreates the tables).
set -euo pipefail
SCALE=${1:-tiny}
case "$SCALE" in tiny|sf1|sf10) ;; *) echo "scale must be tiny, sf1 or sf10"; exit 1 ;; esac
trino() { kubectl -n trino exec -i deploy/trino-coordinator -- trino --catalog iceberg "$@" 2>&1 | grep -v -E 'WARNING|jline'; }

echo "Loading TPC-H $SCALE into iceberg.demo ..."
trino --execute "CREATE SCHEMA IF NOT EXISTS iceberg.demo" >/dev/null
for t in region nation supplier customer part orders lineitem; do
  trino --execute "DROP TABLE IF EXISTS iceberg.demo.$t" >/dev/null
  printf '  %-9s ' "$t"
  trino --execute "CREATE TABLE iceberg.demo.$t AS SELECT * FROM tpch.$SCALE.$t"
done
trino --execute "CREATE OR REPLACE VIEW iceberg.demo.revenue_by_nation AS
  SELECT n.name AS nation, year(o.orderdate) AS order_year, round(sum(l.extendedprice * (1 - l.discount)), 2) AS revenue
  FROM iceberg.demo.lineitem l JOIN iceberg.demo.orders o ON l.orderkey = o.orderkey
  JOIN iceberg.demo.customer c ON o.custkey = c.custkey JOIN iceberg.demo.nation n ON c.nationkey = n.nationkey
  GROUP BY 1, 2" >/dev/null
echo
echo "Done. Try:  make sql Q=\"select * from demo.revenue_by_nation order by revenue desc limit 10\""
echo "Superset:   database 'trino-lakehouse' (run 'make smoke SMOKE_ARGS=\"-k superset_queries\"' once if it is missing), schema demo"
