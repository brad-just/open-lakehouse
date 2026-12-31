#!/usr/bin/env bash
# Run one stream on the local platform until the job chart exists (docs/flink-jobs.md):
#   stream-demo.sh up|send|down <name> [producer args]
set -euo pipefail
cd "$(dirname "$0")/.."
usage="usage: stream-demo.sh up|send|down <name>"
action=${1:?$usage}
name=${2:?$usage}
shift 2
dir="streaming/${name}"
job=${name//_/-}
ns=lakehouse-bench
cluster=${CLUSTER:-lakehouse}

[[ -f "${dir}/stream.yaml" ]] || { echo "no ${dir}/stream.yaml" >&2; exit 1; }
# Uses a locally built image and in-cluster storage, so it cannot work elsewhere.
context=$(kubectl config current-context)
[[ "${context}" == kind-* ]] || { echo "this runs on kind only (context is ${context})" >&2; exit 1; }
topic=$(awk '$1 == "topic:" {print $2}' "${dir}/stream.yaml")

render() { uv run --quiet python -m lakehouse.streaming.deploy "$@"; }

run_client() { # run `python <args>` once in the job image, show its log and remove the pod
  local pod="stream-client-$$" phase=""
  render pod "${pod}" "$@" | kubectl apply -f - >/dev/null
  until [[ "${phase}" == Succeeded || "${phase}" == Failed ]]; do
    sleep 2
    phase=$(kubectl -n "${ns}" get pod "${pod}" -o jsonpath='{.status.phase}')
  done
  kubectl -n "${ns}" logs "${pod}"
  kubectl -n "${ns}" delete pod "${pod}" >/dev/null
  [[ "${phase}" == Succeeded ]]
}

case "${action}" in
  up)
    kubectl -n "${ns}" get secret lakehouse-streaming >/dev/null 2>&1 || {
      echo "streaming is not deployed: set streaming.backend in the profile, then make up (docs/streaming.md)" >&2
      exit 1
    }
    docker build -q -f docker/flink/Dockerfile -t open-lakehouse/flink:dev . >/dev/null
    kind load docker-image open-lakehouse/flink:dev --name "${cluster}"
    run_client -m lakehouse.streaming.topics create "${topic}" "${topic}.dlq"
    # A running job keeps the old image's code until it is recreated.
    kubectl -n "${ns}" delete flinkdeployment "${job}" --ignore-not-found --wait=true
    render job "${dir}" | kubectl apply -f -
    echo "waiting for job ${job} (2-3 minutes)"
    kubectl -n "${ns}" wait "flinkdeployment/${job}" --for=jsonpath='{.status.jobStatus.state}'=RUNNING --timeout=600s
    ;;
  send)
    run_client -m lakehouse.streaming.cli --topic "${topic}" --schema "/opt/streams/${name}/schema.avsc" "$@"
    ;;
  down)
    kubectl -n "${ns}" delete flinkdeployment "${job}" --ignore-not-found --wait=true
    echo "removed the job; its topics, Iceberg table and checkpoints are kept"
    ;;
  *) echo "unknown action ${action}" >&2; exit 1 ;;
esac
