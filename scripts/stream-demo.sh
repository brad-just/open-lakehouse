#!/usr/bin/env bash
# Local demo stack for one stream (docs/flink-jobs.md): stream-demo.sh up|send|down <name> [producer args]
set -euo pipefail
cd "$(dirname "$0")/.."
usage="usage: stream-demo.sh up|send|down <name>"
action=${1:?$usage}
name=${2:?$usage}
shift 2
dir="streaming/${name}"
job=${name//_/-}
ns=lakehouse-bench
operator_ns=flink-operator-dev
operator=https://archive.apache.org/dist/flink/flink-kubernetes-operator-1.16.1/flink-kubernetes-operator-1.16.1-helm.tgz
cluster=${CLUSTER:-lakehouse}

[[ -f "${dir}/stream.yaml" ]] || { echo "no ${dir}/stream.yaml" >&2; exit 1; }
# This stack is unauthenticated and throwaway: never let it reach a real cluster.
context=$(kubectl config current-context)
[[ "${context}" == kind-* ]] || { echo "the demo stack is for kind only (context is ${context})" >&2; exit 1; }
topic=$(awk '$1 == "topic:" {print $2}' "${dir}/stream.yaml")

case "${action}" in
  up)
    docker build -q -f docker/flink/Dockerfile -t open-lakehouse/flink:dev . >/dev/null
    kind load docker-image open-lakehouse/flink:dev --name "${cluster}"
    # The operator has cluster-wide resources, so a second install would fail: reuse one installed elsewhere.
    existing=$(helm list -A --filter '^flink-operator$' --no-headers | awk -v mine="${operator_ns}" '$2 != mine {print $2}')
    if [[ -n "${existing}" ]]; then
      echo "reusing the Flink operator in namespace ${existing} (it must watch ${ns})"
    else
      helm upgrade --install flink-operator "${operator}" -n "${operator_ns}" --create-namespace \
        --set webhook.create=false --set "watchNamespaces={${ns}}" --wait --timeout 8m >/dev/null
    fi
    kubectl apply -f streaming/dev/services.yaml
    kubectl -n "${ns}" rollout status deploy/dev-kafka --timeout=300s
    kubectl -n "${ns}" rollout status deploy/dev-registry --timeout=300s
    for t in "${topic}" "${topic}.dlq"; do
      kubectl -n "${ns}" exec deploy/dev-kafka -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
        --create --if-not-exists --topic "${t}" --partitions 1
    done
    # A running job keeps the old image's code until it is recreated.
    kubectl -n "${ns}" delete flinkdeployment "${job}" --ignore-not-found --wait=true
    uv run --quiet python -m lakehouse.streaming.deploy "${dir}" | kubectl apply -f -
    echo "waiting for job ${job} (2-3 minutes)"
    kubectl -n "${ns}" wait "flinkdeployment/${job}" --for=jsonpath='{.status.jobStatus.state}'=RUNNING --timeout=600s
    ;;
  send)
    kubectl -n "${ns}" run "stream-send-$$" --rm -i --restart=Never --image=open-lakehouse/flink:dev \
      --image-pull-policy=IfNotPresent --command -- /opt/venv/bin/python -m lakehouse.streaming.cli \
      --bootstrap-servers dev-kafka:9092 --topic "${topic}" \
      --registry-url http://dev-registry:8080/apis/ccompat/v7 --schema "/opt/streams/${name}/schema.avsc" "$@"
    ;;
  down)
    kubectl -n "${ns}" delete flinkdeployment "${job}" --ignore-not-found --wait=true
    kubectl delete -f streaming/dev/services.yaml --ignore-not-found
    helm uninstall flink-operator -n "${operator_ns}" || true
    kubectl delete namespace "${operator_ns}" --ignore-not-found
    echo "removed; the Iceberg table and checkpoints are kept"
    ;;
  *) echo "unknown action ${action}" >&2; exit 1 ;;
esac
