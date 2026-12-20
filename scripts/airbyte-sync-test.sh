#!/usr/bin/env bash
# End-to-end Airbyte test: Faker source -> in-cluster Postgres destination, then verify rows landed.
# Idempotent: reuses source/destination/connection by name. Needs the airbyte component and in-cluster Postgres.
set -euo pipefail
PORT=${AIRBYTE_LOCAL_PORT:-8001}
B=http://localhost:$PORT/api/public/v1
kubectl -n airbyte port-forward svc/airbyte-airbyte-server-svc "$PORT:8001" >/dev/null 2>&1 &
PF=$!; trap 'kill $PF 2>/dev/null' EXIT
for _ in $(seq 1 20); do curl -fs "http://localhost:$PORT/api/v1/health" >/dev/null 2>&1 && break; sleep 1; done

api() { curl -fsS -X "$1" "$B$2" -H 'Content-Type: application/json' ${3:+-d "$3"}; }
js()  { "$(dirname "$0")/py" -c "import sys,json;d=json.load(sys.stdin);print($1)"; }
find_id() { api GET "$1" | js "next((x['$2'] for x in d.get('data',[]) if x['name']=='$3'),'')"; }

WS=$(api GET /workspaces | js "d['data'][0]['workspaceId']")
PW=$(kubectl -n airbyte get secret airbyte-db -o jsonpath='{.data.password}' | base64 -d)
HOST=$(kubectl -n airbyte get secret airbyte-db -o jsonpath='{.data.host}' | base64 -d)

SRC=$(find_id /sources sourceId lakehouse-faker)
[ -n "$SRC" ] || SRC=$(api POST /sources "{\"name\":\"lakehouse-faker\",\"workspaceId\":\"$WS\",\"configuration\":{\"sourceType\":\"faker\",\"count\":500}}" | js "d['sourceId']")
DST=$(find_id /destinations destinationId lakehouse-postgres)
[ -n "$DST" ] || DST=$(api POST /destinations "{\"name\":\"lakehouse-postgres\",\"workspaceId\":\"$WS\",\"configuration\":{\"destinationType\":\"postgres\",\"host\":\"$HOST\",\"port\":5432,\"database\":\"airbyte_db\",\"schema\":\"faker_out\",\"username\":\"airbyte\",\"password\":\"$PW\",\"ssl_mode\":{\"mode\":\"disable\"}}}" | js "d['destinationId']")
CON=$(find_id /connections connectionId lakehouse-faker-to-postgres)
[ -n "$CON" ] || CON=$(api POST /connections "{\"name\":\"lakehouse-faker-to-postgres\",\"sourceId\":\"$SRC\",\"destinationId\":\"$DST\",\"schedule\":{\"scheduleType\":\"manual\"}}" | js "d['connectionId']")
echo "source=$SRC destination=$DST connection=$CON"

JOB=$(api POST /jobs "{\"connectionId\":\"$CON\",\"jobType\":\"sync\"}" | js "d['jobId']")
echo "job=$JOB"
for _ in $(seq 1 90); do
  ST=$(api GET "/jobs/$JOB" | js "d['status']")
  case "$ST" in
    succeeded) break ;;
    failed|cancelled) echo "sync $ST"; api GET "/jobs/$JOB"; exit 1 ;;
  esac
  sleep 10
done
[ "$ST" = succeeded ] || { echo "timed out (status=$ST)"; exit 1; }
echo "sync succeeded; rows landed in Postgres:"
kubectl -n lakehouse-system exec lakehouse-pg-1 -c postgres -- psql -U postgres -d airbyte_db -tAc \
  "select table_name, (xpath('/row/c/text()', query_to_xml('select count(*) as c from faker_out.'||table_name, false, true, '')))[1]::text from information_schema.tables where table_schema='faker_out' and table_name in ('users','products','purchases')"
