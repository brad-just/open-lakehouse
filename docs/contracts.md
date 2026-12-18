# Backend contracts

Components depend on **contracts**, never on a cloud service. The `platform` release (`charts/lakehouse-core`) fulfils them from whichever backend the profile selects.

## Postgres contract
Secret `<component>-db` in the component's namespace:

| key | example |
|---|---|
| `host`, `port`, `database`, `username`, `password` | `lakehouse-pg-rw.lakehouse-system.svc…`, `5432`, `nessie_db`, … |
| `jdbc-url` | `jdbc:postgresql://host:5432/nessie_db[?sslmode=require]` |
| `uri`, `connection` | SQLAlchemy `postgresql+psycopg2://user:pw@host:5432/db` (password URL-encoded) |

Fulfilled by: `in-cluster` (CloudNativePG, generated passwords, `lookup` keeps them stable across upgrades), `azure-flexible` / `aws-rds` (ESO ExternalSecret from Key Vault / Secrets Manager; databases created by Terraform or the post-apply step in `docs/backends.md`).

## Storage contract
- **Identity backends (`s3`, `adls`)**: no secret. Pods use IRSA / Azure workload identity via annotated ServiceAccounts (set in `backends/storage/<b>/<component>.yaml.gotmpl`).
- **`seaweedfs`** (local only): Secret `lakehouse-storage` with `endpoint bucket access-key secret-key` in each consuming namespace.
- Warehouse location: `s3://<bucket>/warehouse/` or `abfss://<bucket>@<account>.dfs.core.windows.net/warehouse/`, set in Nessie's values.
- Engines get object-store config from `backends/storage/<b>/<component>.yaml.gotmpl` (Trino/Nessie/Airbyte/Airflow) and `spark-conf.properties` (Spark jobs).

## Secrets contract
`ClusterSecretStore/lakehouse` exists on cloud profiles (ESO). Local profile has none: the platform chart generates Secrets directly.
Known gap: all cloud components share the Postgres admin credential (`postgres.remoteKey`); per-component roles are a TODO.
