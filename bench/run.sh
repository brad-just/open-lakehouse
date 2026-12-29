#!/usr/bin/env bash
# Run a benchmark on the cluster and save the schema-validated result to bench/results/.
#   ENGINE=trino : Kubernetes Job (image open-lakehouse/bench) — generates/loads data, then runs the queries.
#   ENGINE=spark : SparkApplication (image open-lakehouse/spark-bench) — queries tables an earlier trino run loaded
#                  (run the same suite+scale with ENGINE=trino first). Requires the spark-operator component.
set -euo pipefail
SUITE=${1:?suite}; ENGINE=${2:?engine}; SF=${3:?scale factor}; PROFILE=${4:-local}
cd "$(dirname "$0")/.."
[ -f "bench/suites/$SUITE/suite.yaml" ] || { echo "unknown suite: $SUITE (see bench/suites/)"; exit 1; }
JOB="bench-$SUITE-$ENGINE-$(date +%s)"
BENCH_STORAGE_BACKEND=$(scripts/profile-get.py "$PROFILE" storage.backend)
BENCH_POSTGRES_BACKEND=$(scripts/profile-get.py "$PROFILE" postgres.backend)
BENCH_TRINO_WORKERS=$(kubectl -n trino get deploy trino-worker -o jsonpath='{.spec.replicas}' 2>/dev/null || echo 0)
export SPARK_DRIVER_MEMORY=${SPARK_DRIVER_MEMORY:-2g} SPARK_EXECUTOR_MEMORY=${SPARK_EXECUTOR_MEMORY:-2g}
export BENCH_ONLY=${BENCH_ONLY:-} BENCH_RUNS=${BENCH_RUNS:-}
export JOB SUITE ENGINE SF PROFILE BENCH_STORAGE_BACKEND BENCH_POSTGRES_BACKEND BENCH_TRINO_WORKERS
mkdir -p bench/results
OUT="bench/results/$JOB.json"
TIMEOUT=${BENCH_TIMEOUT:-3600}   # seconds

extract() { sed -n '/^RESULT_JSON_BEGIN$/,/^RESULT_JSON_END$/p' | sed '1d;$d'; }

if [ "$ENGINE" = trino ]; then
  export IMAGE=${BENCH_IMAGE:-open-lakehouse/bench:dev}
  envsubst < bench/k8s/job.yaml.tmpl | kubectl apply -f -
  kubectl -n lakehouse-bench wait --for=condition=complete "job/$JOB" --timeout="${TIMEOUT}s"
  kubectl -n lakehouse-bench logs "job/$JOB" | extract > "$OUT"
elif [ "$ENGINE" = spark ]; then
  export SPARK_IMAGE=${SPARK_IMAGE:-open-lakehouse/spark-bench:dev}
  # Storage-specific Spark/Iceberg settings come from the profile's storage backend.
  conf="backends/storage/$BENCH_STORAGE_BACKEND/spark-conf.properties"
  SPARK_STORAGE_CONF=$(grep -vE '^\s*(#|$)' "$conf" | sed -E 's/^([^=]+)=(.*)$/    \1: "\2"/')
  # Static credentials exist only for the in-cluster store; cloud backends use workload identity.
  catalog_refs='CATALOG_CREDENTIAL: {name: lakehouse-catalog, key: credential}, CATALOG_SCOPE: {name: lakehouse-catalog, key: scope}'
  if [ "$BENCH_STORAGE_BACKEND" = seaweedfs ]; then
    SPARK_ENV_SECRETS="envSecretKeyRefs: {AWS_ACCESS_KEY_ID: {name: lakehouse-storage, key: access-key}, AWS_SECRET_ACCESS_KEY: {name: lakehouse-storage, key: secret-key}, $catalog_refs}"
  else SPARK_ENV_SECRETS="envSecretKeyRefs: {$catalog_refs}"; fi
  export SPARK_STORAGE_CONF SPARK_ENV_SECRETS
  envsubst < bench/k8s/spark-job.yaml.tmpl | kubectl apply -f -
  deadline=$(( $(date +%s) + TIMEOUT ))
  while :; do
    state=$(kubectl -n lakehouse-bench get sparkapplication "$JOB" -o jsonpath='{.status.applicationState.state}' 2>/dev/null || true)
    case "$state" in
      COMPLETED) break ;;
      FAILED|SUBMISSION_FAILED) echo "SparkApplication $state"; kubectl -n lakehouse-bench logs "${JOB}-driver" --tail=40 || true; exit 1 ;;
    esac
    [ "$(date +%s)" -lt "$deadline" ] || { echo "timed out (state=${state:-none})"; exit 1; }
    sleep 10
  done
  kubectl -n lakehouse-bench logs "${JOB}-driver" | extract > "$OUT"
else
  echo "unknown engine: $ENGINE (trino|spark)"; exit 1
fi

uv run --quiet --no-dev lakehouse-bench-report --validate "$OUT"
echo "result: $OUT"
