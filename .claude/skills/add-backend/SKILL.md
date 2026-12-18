---
name: add-backend
description: Add a new storage, Postgres or secrets backend (e.g. GCS, Cloud SQL, Ceph, external SeaweedFS). Use when asked to support another cloud or storage/database service.
---
# Add a backend

Backends implement a **contract** (`docs/contracts.md`); components stay untouched.
- **Storage** (`storage.backend`): create `backends/storage/<name>/` with a `<component>.yaml.gotmpl` for every component where registry `uses` contains `storage`, plus `spark-conf.properties`. Prefer workload identity; static keys only for in-cluster stores.
- **Postgres** (`postgres.backend`): the contract is Secret `<component>-db` (keys host port database username password jdbc-url uri). Extend `charts/lakehouse-core/templates/postgres-*.yaml` and add the value to `schemas/profile.schema.json`.
- **Secrets**: add a `ClusterSecretStore` branch in `charts/lakehouse-core/templates/secretstore.yaml` and ESO identity annotations in `components/external-secrets/values.yaml.gotmpl`.
Then: add the enum value to `schemas/profile.schema.json`, create/extend a profile, `terraform/modules/<cloud>` if infra is needed (outputs named like profile keys), document in `docs/backends.md`, run `make validate`.
