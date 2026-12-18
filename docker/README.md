# Images
| Image | Purpose | Build |
|---|---|---|
| `spark` | Spark + Iceberg + Nessie + S3A + ABFS JARs, runs under spark-operator | `docker build -f docker/spark/Dockerfile .` |
| `superset` | Superset + psycopg2 | `docker build docker/superset` |
| `bench` | Benchmark runner (Trino engine) + upstream queries | `docker build -f docker/bench/Dockerfile .` |

Images are published to GHCR by `.github/workflows/images.yml` (multi-arch, tagged with the git SHA). Pin tags in profiles, never `:latest`.
