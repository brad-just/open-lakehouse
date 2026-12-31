# Components

| Component | Chart (pinned in registry) | Uses | Notes |
|---|---|---|---|
| cnpg | cloudnative-pg | — | In-cluster Postgres operator |
| seaweedfs | seaweedfs/seaweedfs | — | Local object storage |
| external-secrets | external-secrets | — | Cloud profiles only |
| platform | `charts/lakehouse-core` | — | Fulfils DB/storage contracts |
| polaris | apache polaris | postgres, storage | Iceberg catalog (REST, OAuth2, RBAC). Swappable: add another catalog component and repoint engines |
| polaris-init | `charts/polaris-init` | storage | Hook Job: bootstraps the realm, creates catalog, roles, principals and the bronze/silver/gold namespaces (`lakehouse-polaris-init`) |
| spark-operator | kubeflow spark-operator | storage | Jobs as SparkApplication CRDs; custom image in `docker/spark` |
| trino | trinodb/trino | storage | Query engine; also hosts tpch/tpcds generator catalogs |
| airbyte | airbyte/airbyte | postgres, storage | Ingestion |
| airflow | apache-airflow | postgres, storage | KubernetesExecutor; remote logs to object storage |
| superset | apache/superset | postgres | Bundled Redis |
| strimzi | strimzi-kafka-operator | — | Kafka operator. Only with `streaming.backend: strimzi`, like the next four |
| kafka | `charts/kafka` | — | Broker (KRaft) and its users as Strimzi resources |
| schema-registry | `charts/schema-registry` | postgres | Apicurio Registry, Avro schemas, Confluent-compatible API |
| flink-operator | flink-kubernetes-operator | — | Stream jobs as FlinkDeployment CRDs; image in `docker/flink` |
| stream-jobs | `charts/stream-jobs` | storage, streaming | The streams in the profile's `streaming.jobs`, with a hook Job for their topics and schemas ([flink-jobs.md](flink-jobs.md)) |
| observability | kube-prometheus-stack | — | Optional, off by default |

`polaris-init` runs from the locally built `open-lakehouse/bench:dev` image: run `make images load-images` before the first `make up` (`make quickstart` does). Cloud profiles need that image in a registry and `image.tools` set in `profiles/<env>/values/polaris-init.yaml.gotmpl`; `make up` refuses to deploy them without it (`scripts/preflight.py`).

Version coupling: the Spark image, the Polaris server and Trino all use Iceberg **1.12.0** (Trino chart 1.45.0). Upgrade them together; check the bundled version of a new Trino or Polaris release first ([version set](streaming.md#version-set)). With streaming: Flink ↔ Iceberg Flink runtime ↔ Flink Kafka connector ↔ Flink operator ([version set](streaming.md#version-set)).

## Getting data in
- **Demo data**: `make demo-data [SCALE=tiny|sf1]` (TPC-H into `iceberg.demo`, via Trino).
- **Your files**: `make load-file FILE=... [TABLE=schema.name] [MODE=create|append|replace]` (`scripts/load_file.py`, PyIceberg through the Polaris REST catalog). Polaris returns its in-cluster object-store endpoint to REST clients, which overrides a client-side endpoint; the script re-points the table FileIO at a port-forward to work around that.
- **Sources**: Airbyte pipelines straight into Iceberg `bronze` (see [pipelines.md](pipelines.md): `make ingest-apply`), or Spark jobs via `SparkApplication`.
