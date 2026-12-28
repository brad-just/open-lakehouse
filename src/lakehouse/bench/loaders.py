"""Data loaders: how a suite's tables get into Iceberg before querying."""

import io
from abc import ABC, abstractmethod
from typing import Any

from lakehouse.bench.config import BenchSettings
from lakehouse.bench.engine import CATALOG, QueryEngine
from lakehouse.models import SuiteSpec

CLICKBENCH_URL = "https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_{i}.parquet"


def tpc_schema(scale_factor: float) -> str:
    """Name of the Trino TPC connector schema for a scale factor (``tiny`` or ``sfN``)."""
    return "tiny" if scale_factor <= 0.01 else f"sf{int(scale_factor)}"


class DataLoader(ABC):
    """Loads a suite's data into the target schema."""

    @abstractmethod
    def load(self, suite: SuiteSpec, scale_factor: float, target_schema: str) -> None:
        """Populate ``iceberg.<target_schema>`` for the suite.

        Args:
            suite: The suite being run.
            scale_factor: Requested scale factor.
            target_schema: Schema to create tables in.
        """


class TrinoConnectorLoader(DataLoader):
    """Copy tables from a generator connector (``tpch``, ``tpcds``) with CTAS."""

    def __init__(self, engine: QueryEngine) -> None:
        """Create the loader.

        Args:
            engine: Engine used to run the CTAS statements.
        """
        self._engine = engine

    def load(self, suite: SuiteSpec, scale_factor: float, target_schema: str) -> None:
        """Create the schema and (re)create every table with ``CREATE TABLE AS SELECT``."""
        self._engine.execute(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{target_schema}")
        for table in suite.tables:
            self._engine.execute(f"DROP TABLE IF EXISTS {CATALOG}.{target_schema}.{table}")
            self._engine.execute(
                f"CREATE TABLE {CATALOG}.{target_schema}.{table} AS "
                f"SELECT * FROM {suite.connector_catalog}.{tpc_schema(scale_factor)}.{table}"
            )


class ClickBenchLoader(DataLoader):
    """Load the public ClickBench parquet partitions into one Iceberg table through the REST catalog (Polaris)."""

    _TIME_COLUMNS = ("EventTime", "ClientEventTime", "LocalEventTime")

    def __init__(self, settings: BenchSettings) -> None:
        """Create the loader.

        Args:
            settings: Catalog URI and (for SeaweedFS) static S3 keys.
        """
        self._settings = settings

    def _catalog_properties(self) -> dict[str, str]:
        s = self._settings
        props = {"type": "rest", "uri": s.iceberg_rest_uri, "warehouse": s.catalog_warehouse}
        # PyIceberg asks for vended credentials unless the header is already set; Polaris rejects the request when
        # it cannot vend any (no STS), and this client has its own object-store keys.
        props["header.X-Iceberg-Access-Delegation"] = ""
        if s.catalog_credential and s.catalog_scope:
            props |= {"credential": s.catalog_credential.get_secret_value(), "scope": s.catalog_scope}
        if s.storage_backend == "seaweedfs" and s.s3_endpoint and s.s3_access_key and s.s3_secret_key:
            props |= {
                "s3.endpoint": s.s3_endpoint,
                "s3.access-key-id": s.s3_access_key,
                "s3.secret-access-key": s.s3_secret_key.get_secret_value(),
                "s3.path-style-access": "true",
            }
        return props

    @classmethod
    def normalize(cls, arrow: Any) -> Any:
        """Convert the public parquet types to what ClickBench's Trino queries expect.

        The files store strings as binary, times as epoch seconds and ``EventDate`` as a day count.

        Args:
            arrow: A ``pyarrow.Table``.

        Returns:
            The converted table.
        """
        import pyarrow as pa
        import pyarrow.compute as pc

        for i, f in enumerate(arrow.schema):
            col = arrow.column(i)
            if pa.types.is_binary(f.type) or pa.types.is_large_binary(f.type):
                arrow = arrow.set_column(i, f.name, col.cast(pa.string()))
            elif f.name in cls._TIME_COLUMNS:
                arrow = arrow.set_column(i, f.name, pc.multiply(col.cast(pa.int64()), 1000000).cast(pa.timestamp("us")))
            elif f.name == "EventDate" and pa.types.is_integer(f.type):
                arrow = arrow.set_column(i, f.name, col.cast(pa.int32()).cast(pa.date32()))
        return arrow

    def load(self, suite: SuiteSpec, scale_factor: float, target_schema: str) -> None:
        """Recreate ``<target_schema>.hits`` from ``scale_factor`` partitions (minimum one)."""
        import pyarrow.parquet as pq
        import requests
        from pyiceberg.catalog import load_catalog

        catalog = load_catalog("lakehouse", **self._catalog_properties())
        catalog.create_namespace_if_not_exists(target_schema)
        ident = f"{target_schema}.hits"
        if catalog.table_exists(ident):
            catalog.drop_table(ident)
        table = None
        for i in range(max(1, int(scale_factor))):
            data = requests.get(CLICKBENCH_URL.format(i=i), timeout=600).content
            arrow = self.normalize(pq.read_table(io.BytesIO(data)))
            if table is None:
                table = catalog.create_table(ident, schema=arrow.schema)
            table.append(arrow)
