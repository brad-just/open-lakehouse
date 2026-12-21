# Components

| Component | Chart (pinned in registry) | Uses | Notes |
|---|---|---|---|
| cnpg | cloudnative-pg | — | In-cluster Postgres operator |
| seaweedfs | seaweedfs/seaweedfs | — | Local object storage |
| external-secrets | external-secrets | — | Cloud profiles only |
| platform | `charts/lakehouse-core` | — | Fulfils DB/storage contracts |
| nessie | projectnessie/nessie | postgres, storage | Iceberg catalog (REST). Swappable: add another catalog component and repoint engines |
| spark-operator | kubeflow spark-operator | storage | Jobs as SparkApplication CRDs; custom image in `docker/spark` |
| trino | trinodb/trino | storage | Query engine; also hosts tpch/tpcds generator catalogs |
| airbyte | airbyte/airbyte | postgres, storage | Ingestion |
| airflow | apache-airflow | postgres, storage | KubernetesExecutor; remote logs to object storage |
| superset | apache/superset | postgres | Bundled Redis |
| observability | kube-prometheus-stack | — | Optional, off by default |

Version coupling to watch: Iceberg runtime (Spark image) ↔ Nessie server ↔ Trino's Iceberg connector.

## Getting data in
- **Demo data**: `make demo-data [SCALE=tiny|sf1]` (TPC-H into `iceberg.demo`, via Trino).
- **Your files**: `make load-file FILE=... [TABLE=schema.name] [MODE=create|append|replace]` (`scripts/load_file.py`, PyIceberg through the Nessie REST catalog). Nessie vends its in-cluster object-store endpoint to REST clients, which overrides a client-side endpoint; the script re-points the table FileIO at a port-forward to work around that.
- **Sources**: Airbyte pipelines straight into Iceberg `bronze` (see [pipelines.md](pipelines.md): `make ingest-apply`), or Spark jobs via `SparkApplication`.
