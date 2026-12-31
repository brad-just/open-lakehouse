# Extending

- **New component** → `add-component` skill or `make new-component NAME=x`; registry entry + `components/x/values.yaml.gotmpl` (+ storage backend files if it uses storage).
- **New backend** (GCS, Cloud SQL, Ceph…) → `add-backend` skill; add a dir under `backends/`, extend the platform chart if Postgres/secrets, add enum to `schemas/profile.schema.json`, add a `terraform/modules/<cloud>`.
- **New benchmark suite** → `bench/suites/<name>/suite.yaml` (+ query source in `bench/fetch-queries.sh`), add the name to `schemas/bench-result.schema.json`.
- **New streaming job** (planned, from [streaming.md](streaming.md) phase 2) → `add-streaming-job` skill: a `streaming/<name>/` directory, no per-job code.
- **Ingress/TLS** (TODO component): add `ingress-nginx` + `cert-manager` to the registry and enable per profile.
Every extension must keep `make validate` green and update the relevant doc.
