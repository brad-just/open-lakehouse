"""Runner settings read from the environment (set by ``bench/k8s/job.yaml.tmpl``)."""

import os
from collections.abc import Mapping
from pathlib import Path
from typing import Self

from pydantic import BaseModel, ConfigDict, SecretStr


class BenchSettings(BaseModel):
    """Where the runner finds Trino, queries and suites, and what it records about the environment.

    Attributes:
        trino_host: Trino coordinator host.
        trino_port: Trino coordinator port.
        queries_dir: Directory with the fetched benchmark queries.
        suites_dir: Directory with the suite definitions.
        iceberg_rest_uri: Iceberg REST catalog (Polaris) used by the ClickBench loader.
        catalog_warehouse: Catalog name Polaris knows the warehouse by.
        catalog_credential: OAuth ``client_id:client_secret`` for the catalog (Secret ``lakehouse-catalog``).
        catalog_scope: OAuth scope, ``PRINCIPAL_ROLE:<role>``.
        storage_backend: Recorded in the result; ``seaweedfs`` also enables static S3 keys.
        postgres_backend: Recorded in the result.
        trino_workers: Recorded in the result.
        s3_endpoint: Static S3 endpoint (SeaweedFS only).
        s3_access_key: Static S3 access key (SeaweedFS only).
        s3_secret_key: Static S3 secret key (SeaweedFS only).
    """

    model_config = ConfigDict(frozen=True)

    trino_host: str = "trino.trino.svc.cluster.local"
    trino_port: int = 8080
    queries_dir: Path = Path("/opt/queries")
    suites_dir: Path = Path("/opt/suites")
    iceberg_rest_uri: str = "http://polaris.polaris.svc.cluster.local:8181/api/catalog"
    catalog_warehouse: str = "lakehouse"
    catalog_credential: SecretStr | None = None
    catalog_scope: str | None = None
    storage_backend: str = "unknown"
    postgres_backend: str = "unknown"
    trino_workers: int = 0
    s3_endpoint: str | None = None
    s3_access_key: str | None = None
    s3_secret_key: SecretStr | None = None

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> Self:
        """Build settings from environment variables (unset or empty values use the defaults).

        Args:
            environ: Mapping to read; defaults to ``os.environ``.

        Returns:
            The settings.
        """
        env = os.environ if environ is None else environ
        names = {
            "trino_host": "TRINO_HOST",
            "trino_port": "TRINO_PORT",
            "queries_dir": "BENCH_QUERIES_DIR",
            "suites_dir": "BENCH_SUITES_DIR",
            "iceberg_rest_uri": "ICEBERG_REST_URI",
            "catalog_warehouse": "CATALOG_WAREHOUSE",
            "catalog_credential": "CATALOG_CREDENTIAL",
            "catalog_scope": "CATALOG_SCOPE",
            "storage_backend": "BENCH_STORAGE_BACKEND",
            "postgres_backend": "BENCH_POSTGRES_BACKEND",
            "trino_workers": "BENCH_TRINO_WORKERS",
            "s3_endpoint": "S3_ENDPOINT",
            "s3_access_key": "S3_ACCESS_KEY",
            "s3_secret_key": "S3_SECRET_KEY",
        }
        return cls.model_validate({field: env[var] for field, var in names.items() if env.get(var)})
