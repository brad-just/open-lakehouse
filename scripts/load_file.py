#!/usr/bin/env -S uv run --quiet --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["pyiceberg[pyarrow,s3fs]>=0.9", "pyarrow>=17"]
# ///
"""Load a local CSV / TSV / Parquet / JSON-lines file into an Iceberg table in the lakehouse.

    make load-file FILE=data.csv                      -> iceberg.uploads.data
    make load-file FILE=data.csv TABLE=sales.orders   -> iceberg.sales.orders
    make load-file FILE=a.parquet MODE=replace        -> drop and recreate

The file is parsed locally (schema inferred by Arrow), then written through the Polaris Iceberg REST catalog straight
into the object store, so Trino, Spark and Superset see it immediately. Works with the in-cluster SeaweedFS backend
(static credentials from the `lakehouse-storage` Secret); for cloud backends load via Trino/Spark/Airbyte instead.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import json
import re
import socket
import subprocess
import sys
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path
from types import TracebackType
from typing import Literal

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.json as pajson
import pyarrow.parquet as pq
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NoSuchTableError, TableAlreadyExistsError
from pyiceberg.io import load_file_io

Mode = Literal["create", "append", "replace"]


class LoadError(RuntimeError):
    """A user-facing failure; the message is printed without a traceback."""


class TableReader(ABC):
    """Reads one file format into an Arrow table."""

    @abstractmethod
    def read(self, path: Path) -> pa.Table:
        """Read a file.

        Args:
            path: File to read.

        Returns:
            The parsed table with an inferred schema.
        """


class CsvReader(TableReader):
    """Comma-separated values."""

    def read(self, path: Path) -> pa.Table:
        """Read a CSV file (see ``TableReader.read``)."""
        return pacsv.read_csv(path)


class TsvReader(TableReader):
    """Tab-separated values."""

    def read(self, path: Path) -> pa.Table:
        """Read a TSV file (see ``TableReader.read``)."""
        return pacsv.read_csv(path, parse_options=pacsv.ParseOptions(delimiter="\t"))


class ParquetReader(TableReader):
    """Parquet files."""

    def read(self, path: Path) -> pa.Table:
        """Read a Parquet file (see ``TableReader.read``)."""
        return pq.read_table(path)


class JsonLinesReader(TableReader):
    """One JSON object per line."""

    def read(self, path: Path) -> pa.Table:
        """Read a JSON-lines file (see ``TableReader.read``)."""
        return pajson.read_json(path)


READERS: dict[str, TableReader] = {
    "csv": CsvReader(),
    "tsv": TsvReader(),
    "parquet": ParquetReader(),
    "json": JsonLinesReader(),
}
EXTENSIONS: dict[str, str] = {
    "csv": "csv",
    "tsv": "tsv",
    "txt": "csv",
    "parquet": "parquet",
    "pq": "parquet",
    "json": "json",
    "jsonl": "json",
    "ndjson": "json",
}


def clean(name: str) -> str:
    """Make an identifier safe for Iceberg/Trino: lower case, symbols to ``_``, never starting with a digit."""
    n = re.sub(r"[^0-9a-zA-Z_]+", "_", name).strip("_").lower()
    return f"c_{n}" if not n or n[0].isdigit() else n


@dataclass(frozen=True, slots=True)
class LoadRequest:
    """What to load and where.

    Attributes:
        path: Source file.
        fmt: Key into ``READERS``.
        schema: Target Iceberg namespace.
        table: Target table name.
        mode: ``create`` fails if the table exists, ``append`` adds rows, ``replace`` drops and recreates.
    """

    path: Path
    fmt: str
    schema: str
    table: str
    mode: Mode

    @property
    def identifier(self) -> str:
        """``schema.table``."""
        return f"{self.schema}.{self.table}"

    @classmethod
    def from_args(cls, file: str, table: str | None, fmt: str | None, mode: Mode) -> LoadRequest:
        """Resolve CLI arguments.

        Args:
            file: Path of the file to load.
            table: ``schema.table`` or ``None`` for ``uploads.<file name>``.
            fmt: Explicit format, or ``None`` to guess from the extension.
            mode: Load mode.

        Returns:
            The request.

        Raises:
            LoadError: If the file is missing or its format cannot be guessed.
        """
        path = Path(file).expanduser()
        if not path.is_file():
            raise LoadError(f"no such file: {path}")
        ext = path.suffix.lower().lstrip(".")
        resolved = fmt or EXTENSIONS.get(ext)
        if not resolved:
            raise LoadError(f"cannot guess the format of .{ext}; pass --format")
        schema, _, name = (table or f"uploads.{path.stem}").rpartition(".")
        return cls(path, resolved, clean(schema or "uploads"), clean(name), mode)


class Kubectl:
    """Thin wrapper over the ``kubectl`` binary."""

    def run(self, *args: str) -> str:
        """Run kubectl and return stdout.

        Args:
            *args: Arguments after ``kubectl``.

        Returns:
            Standard output.

        Raises:
            LoadError: If the command fails.
        """
        r = subprocess.run(["kubectl", *args], capture_output=True, text=True, check=False)
        if r.returncode:
            raise LoadError(f"kubectl {' '.join(args)} failed: {r.stderr.strip()}")
        return r.stdout

    def secret(self, namespace: str, name: str, key: str) -> str:
        """Read one decoded Secret value.

        Args:
            namespace: Secret namespace.
            name: Secret name.
            key: Key inside the Secret.

        Returns:
            The decoded value.
        """
        out = self.run("-n", namespace, "get", "secret", name, "-o", f"jsonpath={{.data.{key}}}")
        return base64.b64decode(out).decode()


class PortForward:
    """Context manager for a ``kubectl port-forward`` to a Service on a free local port."""

    def __init__(self, namespace: str, service: str, port: int) -> None:
        """Describe the forward.

        Args:
            namespace: Service namespace.
            service: Service name.
            port: Service port.
        """
        self._target = (namespace, service, port)
        self._proc: subprocess.Popen[bytes] | None = None
        self.local_port = 0

    def __enter__(self) -> PortForward:
        """Start the forward and wait until the local port accepts connections."""
        ns, svc, port = self._target
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.local_port = s.getsockname()[1]
        self._proc = subprocess.Popen(
            ["kubectl", "-n", ns, "port-forward", f"svc/{svc}", f"{self.local_port}:{port}"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        for _ in range(100):
            with socket.socket() as s:
                if s.connect_ex(("127.0.0.1", self.local_port)) == 0:
                    return self
            time.sleep(0.1)
        self._proc.terminate()
        raise LoadError(f"port-forward to {ns}/{svc} did not come up")

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        """Stop the forward."""
        if self._proc is not None:
            self._proc.terminate()


class IcebergLoader:
    """Writes Arrow tables to Iceberg through the in-cluster Polaris REST catalog and SeaweedFS."""

    def __init__(self, kubectl: Kubectl) -> None:
        """Create the loader.

        Args:
            kubectl: Used to read credentials from the cluster.
        """
        self._kubectl = kubectl

    def _credentials(self) -> tuple[str, str]:
        try:
            return (
                self._kubectl.secret("polaris", "lakehouse-storage", "access-key"),
                self._kubectl.secret("polaris", "lakehouse-storage", "secret-key"),
            )
        except LoadError:
            raise LoadError(
                "no in-cluster object store credentials found (Secret polaris/lakehouse-storage). "
                "This helper supports the in-cluster SeaweedFS backend; "
                "on cloud backends load via Trino, Spark or Airbyte."
            ) from None

    def load(self, request: LoadRequest) -> int:
        """Load the file.

        Args:
            request: What to load.

        Returns:
            Number of rows written.

        Raises:
            LoadError: If the table exists in ``create`` mode or the cluster is not reachable.
        """
        data = READERS[request.fmt].read(request.path)
        data = data.rename_columns([clean(c) for c in data.column_names])
        print(f"read {data.num_rows} rows, {data.num_columns} columns from {request.path.name} ({request.fmt})")
        key, secret = self._credentials()
        # The admin access level: this helper creates namespaces and tables.
        catalog_credential = (
            f"{self._kubectl.secret('polaris', 'polaris-principals', 'admin-client-id')}:"
            f"{self._kubectl.secret('polaris', 'polaris-principals', 'admin-client-secret')}"
        )
        with (
            PortForward("polaris", "polaris", 8181) as polaris,
            PortForward("seaweedfs", "seaweedfs-all-in-one", 8333) as s3,
        ):
            io_props = {
                "s3.endpoint": f"http://127.0.0.1:{s3.local_port}",
                "s3.access-key-id": key,
                "s3.secret-access-key": secret,
                "s3.path-style-access": "true",
                "s3.region": "us-east-1",
            }
            catalog = load_catalog(
                "lakehouse",
                **{
                    "type": "rest",
                    "uri": f"http://127.0.0.1:{polaris.local_port}/api/catalog",
                    "warehouse": "lakehouse",
                    "credential": catalog_credential,
                    "scope": "PRINCIPAL_ROLE:lakehouse-admin",
                    # No vended credentials without STS; this client uses the keys below.
                    "header.X-Iceberg-Access-Delegation": "",
                    **io_props,
                },
            )
            catalog.create_namespace_if_not_exists(request.schema)
            ident = request.identifier
            if request.mode == "replace":
                with contextlib.suppress(NoSuchTableError):
                    catalog.drop_table(ident)
            try:
                table = catalog.create_table(ident, schema=data.schema)
            except TableAlreadyExistsError:
                if request.mode != "append":
                    raise LoadError(f"iceberg.{ident} already exists: use MODE=append or MODE=replace") from None
                table = catalog.load_table(ident)
                data = data.cast(table.schema().as_arrow())
            # The catalog hands out its in-cluster S3 endpoint, which overrides ours: point the FileIO at the forward.
            table.io = load_file_io(io_props, table.metadata_location)
            table.append(data)
        return int(data.num_rows)


def main(argv: list[str] | None = None) -> int:
    """Command line entry point.

    Args:
        argv: Arguments; defaults to ``sys.argv[1:]``.

    Returns:
        Process exit code.
    """
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("file")
    ap.add_argument("--table", help="schema.table (default: uploads.<file name>)")
    ap.add_argument("--format", choices=sorted(READERS), help="default: from the file extension")
    ap.add_argument(
        "--mode",
        choices=["create", "append", "replace"],
        default="create",
        help="create: fail if the table exists (default); append: add rows; replace: drop and recreate",
    )
    a = ap.parse_args(argv)
    try:
        request = LoadRequest.from_args(a.file, a.table, a.format, a.mode)
        rows = IcebergLoader(Kubectl()).load(request)
    except LoadError as e:
        print(e, file=sys.stderr)
        return 1
    print(json.dumps({"table": f"iceberg.{request.identifier}", "rows": rows}))
    print(f'query it:  make sql Q="select * from {request.identifier} limit 10"')  # noqa: S608
    return 0


if __name__ == "__main__":
    sys.exit(main())
