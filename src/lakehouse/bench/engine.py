"""Query engines the benchmark can drive."""

from abc import ABC, abstractmethod
from dataclasses import dataclass

CATALOG = "iceberg"


@dataclass(frozen=True, slots=True)
class Timing:
    """Outcome of one timed statement.

    Attributes:
        seconds: Wall-clock duration.
        error: Truncated error message, or ``None`` on success.
    """

    seconds: float
    error: str | None = None


class QueryEngine(ABC):
    """Something that can execute SQL against the Iceberg catalog."""

    name: str

    @abstractmethod
    def execute(self, sql: str, schema: str | None = None) -> list[tuple[object, ...]]:
        """Run one statement and fetch all rows.

        Args:
            sql: Statement to run.
            schema: Default schema for unqualified names.

        Returns:
            The result rows.
        """


class TrinoEngine(QueryEngine):
    """Trino over its DB-API client (one connection per statement, like the original runner)."""

    name = "trino"

    def __init__(self, host: str, port: int, user: str = "bench") -> None:
        """Create the engine.

        Args:
            host: Coordinator host.
            port: Coordinator port.
            user: User name sent to Trino.
        """
        self._host = host
        self._port = port
        self._user = user

    def execute(self, sql: str, schema: str | None = None) -> list[tuple[object, ...]]:
        """Run one statement on Trino (see ``QueryEngine.execute``)."""
        import trino  # imported lazily: only the bench image has the client

        conn = trino.dbapi.connect(host=self._host, port=self._port, user=self._user, catalog=CATALOG, schema=schema)
        cur = conn.cursor()
        cur.execute(sql)
        rows: list[tuple[object, ...]] = [tuple(r) for r in cur.fetchall()]
        return rows
