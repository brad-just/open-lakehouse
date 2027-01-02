#!/usr/bin/env bash
# Run and feed streams on a kind cluster with a locally built image (docs/flink-jobs.md):
#   stream.sh up|send|down <name> [producer args]
# `up` and `down` deploy the stream-jobs chart with one stream more or less than now. The profile's `streaming.jobs` is what
# a plain `make up` deploys, on any cluster.
set -euo pipefail
cd "$(dirname "$0")/.."
usage="usage: stream.sh up|send|down <name>"
action=${1:?$usage}
name=${2:?$usage}
shift 2
job=${name//_/-}
jobs_ns=streams
client_ns=lakehouse-bench
image=open-lakehouse/flink:dev
tools_image=open-lakehouse/bench:dev   # polaris-init runs in it
cluster=${CLUSTER:-lakehouse}

[[ -f "streaming/${name}/stream.yaml" ]] || { echo "no streaming/${name}/stream.yaml" >&2; exit 1; }
context=$(kubectl config current-context)
[[ "${context}" == kind-* ]] || { echo "this runs on kind only (context is ${context})" >&2; exit 1; }
kubectl -n "${client_ns}" get secret lakehouse-streaming >/dev/null 2>&1 || {
  echo "streaming is not deployed: set streaming.backend in the profile, then make up (docs/streaming.md)" >&2
  exit 1
}

deployed() { # names of the streams that run now
  kubectl -n "${jobs_ns}" get flinkdeployments -o name --ignore-not-found | sed 's#.*/##; s/-/_/g'
}

deploy() { # deploy exactly the streams named on stdin; `deploy logins` also creates the catalog logins
  local values
  values=$(mktemp)
  { echo "streaming:"; echo "  jobs: [$(sort -u | paste -sd, -)]"; } >"${values}"
  if [[ "${1:-}" == logins ]]; then
    # A cluster set up by an older version lacks the jobs' access level. Platform first: it has the credentials.
    # `sync`, because `apply` does nothing when only the code behind the image tag changed.
    helmfile -e "${PROFILE:-local}" --state-values-file "${values}" -l component=platform \
      apply --skip-diff-on-install --suppress-secrets
    helmfile -e "${PROFILE:-local}" --state-values-file "${values}" -l component=polaris-init sync
  fi
  # platform and kafka too: each job has its own credentials and Kafka user.
  helmfile -e "${PROFILE:-local}" --state-values-file "${values}" \
    -l component=platform -l component=kafka -l component=stream-jobs apply --skip-diff-on-install --suppress-secrets
  rm -f "${values}"
}

build() { # build an image and load it into the cluster if it is new there: build <image> <dockerfile>
  local old new
  old=$(docker image inspect -f '{{.Id}}' "$1" 2>/dev/null || true)
  docker build -q -f "$2" -t "$1" . >/dev/null
  new=$(docker image inspect -f '{{.Id}}' "$1")
  if [[ "${old}" != "${new}" ]] || ! docker exec "${cluster}-control-plane" crictl inspecti -q "docker.io/$1" >/dev/null 2>&1; then
    kind load docker-image "$1" --name "${cluster}"
  fi
  [[ "${old}" == "${new}" ]] || changed=1
}

run_client() { # run `python <args>` once in the job image, show its log and remove the pod
  local phase="" deadline=$((SECONDS + ${CLIENT_START_TIMEOUT:-300}))
  pod="stream-client-$$"   # global: the trap runs outside this function
  trap 'kubectl -n "${client_ns}" delete pod "${pod}" --ignore-not-found --wait=false >/dev/null || true' EXIT
  uv run --quiet python -m lakehouse.streaming.client_pod "${pod}" "$@" | kubectl apply -f - >/dev/null
  until [[ "${phase}" == Succeeded || "${phase}" == Failed ]]; do
    # The limit is for starting, not for sending: a long run may take any time.
    if ((SECONDS >= deadline)); then
      echo "client pod ${pod} is not running (${phase:-unknown}):" \
        "$(kubectl -n "${client_ns}" get pod "${pod}" -o jsonpath='{.status.containerStatuses[0].state.waiting.reason} {.status.conditions[?(@.status=="False")].message}' || true)" >&2
      echo "if the image is missing: make images load-images" >&2
      return 1
    fi
    sleep 2
    # One failed request says nothing about the pod.
    phase=$(kubectl -n "${client_ns}" get pod "${pod}" -o jsonpath='{.status.phase}') || phase=""
    if [[ "${phase}" == Running ]]; then deadline=$((SECONDS + ${CLIENT_START_TIMEOUT:-300})); fi
  done
  kubectl -n "${client_ns}" logs "${pod}"
  [[ "${phase}" == Succeeded ]]
}

wait_running() { # until the operator has rolled out the current spec and the job runs
  local state="" deadline=$((SECONDS + 900))
  echo "waiting for job ${job} (2-3 minutes)"
  until [[ "${state}" == "DEPLOYED RUNNING" ]]; do
    ((SECONDS < deadline)) || { echo "job ${job} is not running: kubectl -n ${jobs_ns} describe flinkdeployment ${job}" >&2; exit 1; }
    sleep 5
    # observedGeneration lags behind until the operator has seen the change.
    state=$(kubectl -n "${jobs_ns}" get flinkdeployment "${job}" -o json | jq -r \
      'select(.metadata.generation == .status.observedGeneration) | "\(.status.reconciliationStatus.state) \(.status.jobStatus.state)"')
  done
  echo "job ${job} is running"
}

case "${action}" in
  up)
    build "${tools_image}" docker/bench/Dockerfile
    changed=""
    build "${image}" docker/flink/Dockerfile
    running=$(deployed)
    printf '%s\n' "${running}" "${name}" | sed '/^$/d' | deploy logins
    if [[ -n "${changed}" ]] && grep -qx "${name}" <<<"${running}"; then
      # The tag did not change, so the job must be told to restart for the new code. It keeps its state.
      kubectl -n "${jobs_ns}" patch flinkdeployment "${job}" --type merge -p "{\"spec\":{\"restartNonce\":$(date +%s)}}"
    fi
    wait_running
    ;;
  send)
    topic=$(awk '$1 == "topic:" {print $2}' "streaming/${name}/stream.yaml")
    run_client -m lakehouse.streaming.cli --topic "${topic}" --avro "$@"
    ;;
  down)
    # Not one pipeline: if the lookup failed, deploy would see an empty list and remove every stream.
    running=$(deployed)
    printf '%s\n' "${running}" | sed "/^$/d; /^${name}\$/d" | deploy
    echo "removed the job; its topics, Iceberg table and checkpoints are kept"
    ;;
  *) echo "unknown action ${action}" >&2; exit 1 ;;
esac
