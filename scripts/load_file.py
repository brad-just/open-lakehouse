#!/usr/bin/env -S uv run --quiet --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["pyiceberg[pyarrow,s3fs]>=0.9", "pyarrow>=17"]
# ///
"""Load a local CSV / TSV / Parquet / JSON-lines file into an Iceberg table in the lakehouse.

    make load-file FILE=data.csv                      -> iceberg.uploads.data
    make load-file FILE=data.csv TABLE=sales.orders   -> iceberg.sales.orders
    make load-file FILE=a.parquet MODE=replace        -> drop and recreate

The file is parsed locally (schema inferred by Arrow), then written through the Nessie Iceberg REST catalog straight
into the object store, so Trino, Spark and Superset see it immediately. Works with the in-cluster SeaweedFS backend
(static credentials from the `lakehouse-storage` Secret); for cloud backends load via Trino/Spark/Airbyte instead.
"""

import argparse
import base64
import json
import re
import socket
import subprocess
import sys
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.json as pajson
import pyarrow.parquet as pq
from pyiceberg.catalog import load_catalog
from pyiceberg.io import load_file_io
from pyiceberg.exceptions import NoSuchTableError, TableAlreadyExistsError


def kubectl(*args: str) -> str:
    r = subprocess.run(["kubectl", *args], capture_output=True, text=True)
    if r.returncode:
        sys.exit(f"kubectl {' '.join(args)} failed: {r.stderr.strip()}")
    return r.stdout


def secret(ns: str, name: str, key: str) -> str:
    out = kubectl("-n", ns, "get", "secret", name, "-o", f"jsonpath={{.data.{key}}}")
    return base64.b64decode(out).decode()


def forward(ns: str, svc: str, port: int) -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        local = s.getsockname()[1]
    proc = subprocess.Popen(
        ["kubectl", "-n", ns, "port-forward", f"svc/{svc}", f"{local}:{port}"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    forwards.append(proc)
    for _ in range(100):
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", local)) == 0:
                return local
        time.sleep(0.1)
    sys.exit(f"port-forward to {ns}/{svc} did not come up")


forwards: list[subprocess.Popen] = []


def read_table(path: Path, fmt: str) -> pa.Table:
    if fmt == "csv":
        return pacsv.read_csv(path)
    if fmt == "tsv":
        return pacsv.read_csv(path, parse_options=pacsv.ParseOptions(delimiter="\t"))
    if fmt == "parquet":
        return pq.read_table(path)
    if fmt == "json":
        return pajson.read_json(path)
    sys.exit(f"unsupported format {fmt}")


def clean(name: str) -> str:
    n = re.sub(r"[^0-9a-zA-Z_]+", "_", name).strip("_").lower()
    return f"c_{n}" if not n or n[0].isdigit() else n


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("file")
    ap.add_argument("--table", help="schema.table (default: uploads.<file name>)")
    ap.add_argument("--format", choices=["csv", "tsv", "parquet", "json"], help="default: from the file extension")
    ap.add_argument(
        "--mode",
        choices=["create", "append", "replace"],
        default="create",
        help="create: fail if the table exists (default); append: add rows; replace: drop and recreate",
    )
    a = ap.parse_args()

    path = Path(a.file).expanduser()
    if not path.is_file():
        sys.exit(f"no such file: {path}")
    ext = path.suffix.lower().lstrip(".")
    fmt = a.format or {
        "csv": "csv",
        "tsv": "tsv",
        "txt": "csv",
        "parquet": "parquet",
        "pq": "parquet",
        "json": "json",
        "jsonl": "json",
        "ndjson": "json",
    }.get(ext)
    if not fmt:
        sys.exit(f"cannot guess the format of .{ext}; pass --format")
    schema, _, tbl = (a.table or f"uploads.{path.stem}").rpartition(".")
    schema = clean(schema or "uploads")
    tbl = clean(tbl)

    data = read_table(path, fmt)
    data = data.rename_columns([clean(c) for c in data.column_names])
    print(f"read {data.num_rows} rows, {data.num_columns} columns from {path.name} ({fmt})")

    try:
        key, sec = secret("nessie", "lakehouse-storage", "access-key"), secret(
            "nessie", "lakehouse-storage", "secret-key"
        )
    except SystemExit:
        sys.exit(
            "no in-cluster object store credentials found (Secret nessie/lakehouse-storage). "
            "This helper supports the in-cluster SeaweedFS backend; on cloud backends load via Trino, Spark or Airbyte."
        )
    try:
        nessie, s3 = forward("nessie", "nessie", 19120), forward("seaweedfs", "seaweedfs-all-in-one", 8333)
        io_props = {
            "s3.endpoint": f"http://127.0.0.1:{s3}",
            "s3.access-key-id": key,
            "s3.secret-access-key": sec,
            "s3.path-style-access": "true",
            "s3.region": "us-east-1",
        }
        cat = load_catalog("lakehouse", **{"type": "rest", "uri": f"http://127.0.0.1:{nessie}/iceberg/", **io_props})
        cat.create_namespace_if_not_exists(schema)
        ident = f"{schema}.{tbl}"
        if a.mode == "replace":
            try:
                cat.drop_table(ident)
            except NoSuchTableError:
                pass
        try:
            table = cat.create_table(ident, schema=data.schema)
        except TableAlreadyExistsError:
            if a.mode != "append":
                sys.exit(f"iceberg.{ident} already exists: use MODE=append or MODE=replace")
            table = cat.load_table(ident)
            data = data.cast(table.schema().as_arrow())
        # Nessie vends its in-cluster S3 endpoint to clients and it overrides ours; point the table's FileIO at the forward.
        table.io = load_file_io(io_props, table.metadata_location)
        table.append(data)
        print(json.dumps({"table": f"iceberg.{ident}", "rows": data.num_rows}))
        print(f'query it:  make sql Q="select * from {ident} limit 10"')
    finally:
        for p in forwards:
            p.terminate()


if __name__ == "__main__":
    main()
