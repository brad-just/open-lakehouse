# Backend contracts

Components depend on **contracts**, never on a cloud service. The `platform` release (`charts/lakehouse-core`) fulfils them from whichever backend the profile selects.

## Postgres contract
Secret `<component>-db` in the component's namespace:

| key | example |
|---|---|
| `host`, `port`, `database`, `username`, `password` | `lakehouse-pg-rw.lakehouse-system.svc…`, `5432`, `polaris_db`, … |
| `jdbc-url` | `jdbc:postgresql://host:5432/polaris_db[?sslmode=require]` |
| `uri`, `connection` | SQLAlchemy `postgresql+psycopg2://user:pw@host:5432/db` (password URL-encoded) |

Fulfilled by: `in-cluster` (CloudNativePG, generated passwords, `lookup` keeps them stable across upgrades), `azure-flexible` / `aws-rds` (ESO ExternalSecret from Key Vault / Secrets Manager; databases created by Terraform or the post-apply step in `docs/backends.md`).

## Storage contract
- **Identity backends (`s3`, `adls`)**: no secret. Pods use IRSA / Azure workload identity via annotated ServiceAccounts (set in `backends/storage/<b>/<component>.yaml.gotmpl`).
- **`seaweedfs`** (local only): Secret `lakehouse-storage` with `endpoint bucket access-key secret-key` in each consuming namespace.
- Warehouse location: `s3://<bucket>/warehouse/` or `abfss://<bucket>@<account>.dfs.core.windows.net/warehouse/`, set in the catalog's init values (`backends/storage/<b>/polaris-init.yaml.gotmpl`).
- Engines get object-store config from `backends/storage/<b>/<component>.yaml.gotmpl` (Trino/Polaris/Airbyte/Airflow) and `spark-conf.properties` (Spark jobs).

## Catalog contract (access control)
Components that talk to the Iceberg catalog declare `catalog: admin|ingest|stream|read` in the registry. The platform chart writes Secret `lakehouse-catalog` into their namespace:

| key | meaning |
|---|---|
| `uri`, `oauth2-server-uri`, `warehouse` | Polaris REST endpoint, token endpoint, catalog name (`lakehouse`) |
| `access-level`, `scope` | the level and its OAuth scope, `PRINCIPAL_ROLE:lakehouse-<level>` |
| `client-id`, `client-secret`, `credential` | the level's service principal (`credential` is `id:secret`) |

Levels: **admin** manages all content (Trino, Spark, bench); **ingest** may write only in namespace `bronze` (Airbyte); **stream** may create and append to tables in `bronze` and `silver`, but not drop any (Flink jobs); **read** may list and read everything, never write. Polaris cannot vend credentials for SeaweedFS (no STS), so engines keep their own object-store credentials. The `polaris-init` Job creates everything idempotently (`src/lakehouse/polaris`). Grants are per namespace, so `stream` could write to dbt's silver tables: `make validate` allows one writer per table. To add a level or tighten a privilege edit `grants_for` in `src/lakehouse/polaris/initializer.py`.

## Streaming contract
Selected by the profile's `streaming.backend` (`none` by default). Namespace `lakehouse-bench` (clients that feed and test streams) and components that declare `uses: [streaming]` read Secret `lakehouse-streaming`:

| key | meaning |
|---|---|
| `bootstrap-servers` | Kafka API endpoint |
| `security-protocol`, `sasl-mechanism` | how to connect (`SASL_PLAINTEXT`, `SCRAM-SHA-512` on `strimzi`) |
| `username`, `password` | the namespace's own Kafka user |
| `registry-url` | Confluent-compatible schema registry API |

Each stream job reads Secret `<job>-kafka` in namespace `streams` instead: the same keys, with the job's own Kafka user `job-<job>` (rule S11).

A backend with TLS adds `ca.crt`; none does yet. Only `charts/kafka` and the `strimzi` component may assume Strimzi: create topics through the Kafka API (`python -m lakehouse.streaming.prepare`, or `topics create <topic>`), not with `KafkaTopic` resources. See [streaming.md](streaming.md).

## Secrets contract
`ClusterSecretStore/lakehouse` exists on cloud profiles (ESO). Local profile has none: the platform chart generates Secrets directly.
Known gap: all cloud components share the Postgres admin credential (`postgres.remoteKey`); per-component roles are a TODO.
