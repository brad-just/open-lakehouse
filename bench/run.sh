#!/usr/bin/env bash
# Launch a benchmark as a Kubernetes Job (image: open-lakehouse/bench). Results -> object storage + bench/results/.
set -euo pipefail
SUITE=${1:?suite}; ENGINE=${2:?engine}; SF=${3:?scale factor}; PROFILE=${4:-local}
cd "$(dirname "$0")/.."
[ -f "bench/suites/$SUITE/suite.yaml" ] || { echo "unknown suite: $SUITE (see bench/suites/)"; exit 1; }
IMAGE=${BENCH_IMAGE:-open-lakehouse/bench:dev}
JOB="bench-$SUITE-$ENGINE-$(date +%s)"
BENCH_STORAGE_BACKEND=$(scripts/profile-get.py "$PROFILE" storage.backend)
BENCH_POSTGRES_BACKEND=$(scripts/profile-get.py "$PROFILE" postgres.backend)
BENCH_TRINO_WORKERS=$(kubectl -n trino get deploy trino-worker -o jsonpath='{.spec.replicas}' 2>/dev/null || echo 0)
export BENCH_TRINO_WORKERS JOB SUITE ENGINE SF PROFILE IMAGE BENCH_STORAGE_BACKEND BENCH_POSTGRES_BACKEND
# Trino runner always executes first: it generates/loads the data, and is the Trino result.
# For ENGINE=spark the same tables are queried via SparkApplication (bench/k8s/spark-job.yaml.tmpl); load once with ENGINE=trino.
envsubst < bench/k8s/job.yaml.tmpl | kubectl apply -f -
kubectl -n lakehouse-bench wait --for=condition=complete "job/$JOB" --timeout="${BENCH_TIMEOUT:-3600s}"
mkdir -p bench/results
kubectl -n lakehouse-bench logs "job/$JOB" | sed -n '/^RESULT_JSON_BEGIN$/,/^RESULT_JSON_END$/p' | sed '1d;$d' > "bench/results/$JOB.json"
python3 bench/runner/report.py bench/results --validate "bench/results/$JOB.json"
echo "result: bench/results/$JOB.json"
