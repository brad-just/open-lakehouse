"""Spark job that maintains every Iceberg table in the catalog, submitted as a SparkApplication.

Tables are found by listing the catalog, so new ones are covered without any change. The policy is in
``docs/maintenance.md``.

This file deliberately uses only the standard library and PySpark and stays compatible with Python 3.10: it runs in the
Spark image, which has neither pydantic nor the ``lakehouse`` package.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Protocol

log = logging.getLogger("maintenance")

CATALOG = "lakehouse"
ENABLED = "lakehouse.maintenance.enabled"
CLASS = "lakehouse.maintenance.class"
MAX_AGE = "history.expire.max-snapshot-age-ms"
MIN_KEEP = "history.expire.min-snapshots-to-keep"
METADATA_PROPERTIES = {
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "20",
}
RETENTION = {"batch": timedelta(days=7), "streaming": timedelta(hours=24)}
# A shorter orphan age can delete files of a write that is still running.
ORPHAN_AGE = timedelta(days=3)
MODES = ("hourly", "daily", "weekly")


@dataclass(frozen=True)
class Table:
    """A table and its properties.

    Attributes:
        namespace: Namespace parts.
        name: Table name.
        properties: Iceberg table properties.
    """

    namespace: tuple[str, ...]
    name: str
    properties: dict[str, str]

    @property
    def identifier(self) -> str:
        """Name relative to the catalog, quoted for Spark SQL."""
        return ".".join(f"`{part}`" for part in (*self.namespace, self.name))


@dataclass(frozen=True)
class Step:
    """One SQL statement to run against a table.

    Attributes:
        name: What the statement does.
        sql: Spark SQL.
    """

    name: str
    sql: str


@dataclass(frozen=True)
class Options:
    """How to run.

    Attributes:
        mode: ``hourly`` (streaming tables), ``daily`` (batch tables) or ``weekly`` (orphan files, all tables).
        delete_orphans: Delete orphan files; otherwise they are only listed.
        retention: Overrides every table's snapshot retention (for tests).
    """

    mode: str
    delete_orphans: bool = False
    retention: timedelta | None = None


def _literal(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _timestamp(moment: datetime) -> str:
    return "TIMESTAMP " + _literal(moment.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f+00:00"))


class Policy:
    """Decides what a table needs."""

    def __init__(self, options: Options) -> None:
        """Create the policy.

        Args:
            options: How to run.
        """
        self._options = options

    def plan(self, table: Table, now: datetime) -> list[Step]:
        """The statements to run for a table, in order.

        Args:
            table: The table.
            now: Current time (timezone aware).

        Returns:
            Nothing if the table opted out or this mode does not apply to it.

        Raises:
            ValueError: If a maintenance property has an unknown or unreadable value.
        """
        props = table.properties
        if props.get(ENABLED, "true").lower() == "false":
            return []
        kind = props.get(CLASS, "batch")
        if kind not in RETENTION:
            raise ValueError(f"{CLASS} must be one of {sorted(RETENTION)}, not {kind!r}")
        deletable = props.get("gc.enabled", "true").lower() != "false"
        if self._options.mode == "weekly":
            return [self._orphans(table, now)] if deletable else []
        if self._options.mode != ("hourly" if kind == "streaming" else "daily"):
            return []
        steps = []
        missing = {key: value for key, value in METADATA_PROPERTIES.items() if key not in props}
        if missing:
            pairs = ", ".join(f"{_literal(k)}={_literal(v)}" for k, v in missing.items())
            steps.append(
                Step("set_properties", f"ALTER TABLE {CATALOG}.{table.identifier} SET TBLPROPERTIES ({pairs})")
            )
        steps.append(
            Step(
                "compact",
                f"CALL {CATALOG}.system.rewrite_data_files(table => {_literal(table.identifier)}, "
                "options => map('partial-progress.enabled', 'true'))",
            )
        )
        if deletable:
            steps.append(self._expire(table, kind, now))
        return steps

    def _expire(self, table: Table, kind: str, now: datetime) -> Step:
        retention = self._options.retention
        if retention is None:
            age = table.properties.get(MAX_AGE)
            retention = timedelta(milliseconds=int(age)) if age else RETENTION[kind]
        keep = int(table.properties.get(MIN_KEEP, "1"))
        return Step(
            "expire_snapshots",
            f"CALL {CATALOG}.system.expire_snapshots(table => {_literal(table.identifier)}, "
            f"older_than => {_timestamp(now - retention)}, retain_last => {keep})",
        )

    def _orphans(self, table: Table, now: datetime) -> Step:
        dry_run = "false" if self._options.delete_orphans else "true"
        return Step(
            "remove_orphan_files",
            f"CALL {CATALOG}.system.remove_orphan_files(table => {_literal(table.identifier)}, "
            f"older_than => {_timestamp(now - ORPHAN_AGE)}, dry_run => {dry_run}, prefix_listing => true)",
        )


class Engine(Protocol):
    """Runs SQL and returns rows."""

    def rows(self, sql: str) -> list[Any]:
        """Execute a statement and return its rows."""
        ...


class SparkEngine:
    """Runs SQL on a Spark session."""

    def __init__(self, session: Any) -> None:  # noqa: ANN401 - pyspark exists only in the image
        """Create the engine.

        Args:
            session: A ``SparkSession`` with the catalog configured.
        """
        self._session = session

    def rows(self, sql: str) -> list[Any]:
        """Execute a statement and return its rows.

        Args:
            sql: Spark SQL.

        Returns:
            The collected rows.
        """
        return list(self._session.sql(sql).collect())


class Maintainer:
    """Finds tables and applies the policy to each."""

    def __init__(self, engine: Engine, policy: Policy) -> None:
        """Create the maintainer.

        Args:
            engine: Where statements run.
            policy: What each table needs.
        """
        self._engine = engine
        self._policy = policy

    def namespaces(self, parent: tuple[str, ...] = ()) -> Iterator[tuple[str, ...]]:
        """All namespaces below ``parent``, depth first.

        Args:
            parent: Namespace to list; the catalog root by default.

        Yields:
            Namespace parts.
        """
        where = ".".join([CATALOG, *(f"`{part}`" for part in parent)])
        for row in self._engine.rows(f"SHOW NAMESPACES IN {where}"):
            child = str(row[0]).split(".")[-1].strip("`")
            yield (*parent, child)
            yield from self.namespaces((*parent, child))

    def run(self, only: Sequence[str], now: datetime, plan_only: bool = False) -> list[str]:
        """Maintain every table; one failing table does not stop the others.

        Args:
            only: Namespaces (dotted) to limit the run to; empty means all.
            now: Current time (timezone aware).
            plan_only: Log the statements without running them.

        Returns:
            A description of each failure.
        """
        failures: list[str] = []
        namespaces = [tuple(n.split(".")) for n in only] if only else list(self.namespaces())
        for namespace in namespaces:
            where = ".".join([CATALOG, *(f"`{part}`" for part in namespace)])
            try:
                names = [str(row[1]) for row in self._engine.rows(f"SHOW TABLES IN {where}")]
            except Exception as error:  # noqa: BLE001 - report it and continue with the next namespace
                failures.append(f"{where}: {error}")
                log.error("cannot list %s: %s", where, error)
                continue
            for name in names:
                self._maintain(namespace, name, now, plan_only, failures)
        return failures

    def _maintain(
        self, namespace: tuple[str, ...], name: str, now: datetime, plan_only: bool, failures: list[str]
    ) -> None:
        label = ".".join([*namespace, name])
        try:
            identifier = Table(namespace, name, {}).identifier
            rows = self._engine.rows(f"SHOW TBLPROPERTIES {CATALOG}.{identifier}")
            table = Table(namespace, name, {str(row[0]): str(row[1]) for row in rows})
            steps = self._policy.plan(table, now)
            if not steps:
                log.info("%s: skipped", label)
            for step in steps:
                if plan_only:
                    log.info("%s: would %s: %s", label, step.name, step.sql)
                    continue
                result = self._engine.rows(step.sql)
                if step.name == "remove_orphan_files":
                    log.info("%s: %s: %d files", label, step.name, len(result))
                else:
                    log.info("%s: %s: %s", label, step.name, result[0].asDict() if result else "done")
        except Exception as error:  # noqa: BLE001 - one bad table must not stop the rest
            failures.append(f"{label}: {error}")
            log.error("%s: failed: %s", label, error)


def parse_args(argv: Sequence[str]) -> argparse.Namespace:
    """Parse the command line.

    Args:
        argv: Arguments without the program name.

    Returns:
        The arguments.

    Raises:
        SystemExit: If they are invalid.
    """
    parser = argparse.ArgumentParser(description="Maintain Iceberg tables.")
    parser.add_argument("--mode", choices=MODES, required=True)
    parser.add_argument("--namespace", action="append", default=[], help="limit to this namespace (repeatable)")
    parser.add_argument("--plan", action="store_true", help="log the statements without running them")
    parser.add_argument("--delete-orphans", action="store_true", help="weekly: delete instead of listing")
    parser.add_argument("--retention-seconds", type=int, help="override snapshot retention; needs --namespace")
    parser.add_argument("--driver-only", action="store_true", help="run in this process, without executor pods")
    args = parser.parse_args(argv)
    if args.retention_seconds is not None and (args.retention_seconds < 0 or not args.namespace):
        parser.error("--retention-seconds must be 0 or more and needs --namespace")
    return args


def main() -> int:
    """Run maintenance with the catalog credentials from the environment.

    Returns:
        1 if any table failed, else 0.
    """
    from pyspark.sql import SparkSession

    logging.basicConfig(level=logging.INFO, format="MAINTENANCE %(levelname)s %(message)s", stream=sys.stdout)
    log.setLevel(logging.INFO)
    args = parse_args(sys.argv[1:])
    builder = SparkSession.builder.appName(f"maintenance-{args.mode}")
    if args.driver_only:
        builder = builder.master("local[1]")
    session = (
        builder.config(f"spark.sql.catalog.{CATALOG}.credential", os.environ["CATALOG_CREDENTIAL"])
        .config(f"spark.sql.catalog.{CATALOG}.scope", os.environ["CATALOG_SCOPE"])
        .getOrCreate()
    )
    retention = None if args.retention_seconds is None else timedelta(seconds=args.retention_seconds)
    policy = Policy(Options(args.mode, args.delete_orphans, retention))
    failures = Maintainer(SparkEngine(session), policy).run(args.namespace, datetime.now(timezone.utc), args.plan)
    log.info("finished: %d failed", len(failures))
    session.stop()
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
