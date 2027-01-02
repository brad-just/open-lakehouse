"""Gives every stateful operator of a stream a fixed ID, so that an upgraded job finds its old state (rule S6).

Flink matches saved state to operators by ID. By default it derives the IDs of a SQL job from the shape of the whole
plan, and Iceberg's SQL sink sets none, so adding a silver table would change the ID of the bronze committer and its
state could not be restored. The IDs here depend only on what an operator is for.
"""

import re
from collections.abc import Iterable, Iterator, Sequence
from typing import Any, Protocol

from pydantic import BaseModel

_ICEBERG_SINK = "IcebergSink "
_ICEBERG_ROLES = {"IcebergFilesCommitter": "committer", "IcebergStreamWriter": "writer"}
# Flink's names for operators that keep nothing between records. Any other operator is refused, not guessed at.
_STATELESS = re.compile(r"^(Python)?(Calc|Correlate)\[|^ConstraintEnforcer\[")
_DEDUPLICATE = "Deduplicate["
_PLAN_HEADING = "== Physical Execution Plan =="
# These only route records: there is no operator behind them.
_ROUTING = ("PartitionTransformation", "UnionTransformation")


class UnstableOperatorError(RuntimeError):
    """An operator may keep state but has no fixed ID, so a later upgrade could lose that state."""


class _PlannedOperator(BaseModel):
    """One operator in the JSON that Flink's ``EXPLAIN`` prints."""

    type: str  # its name
    pact: str


class _Plan(BaseModel):
    nodes: list[_PlannedOperator]


class Transformation(Protocol):
    """The part of Flink's Java ``Transformation`` that is used here."""

    def getId(self) -> int:  # noqa: N802 - Java name
        """Number that is unique within the job."""
        ...

    def getName(self) -> str:  # noqa: N802 - Java name
        """Operator name."""
        ...

    def getInputs(self) -> Iterable[Any]:  # noqa: N802 - Java name
        """Transformations this one reads from."""
        ...

    def getClass(self) -> Any:  # noqa: N802 - Java name
        """Java class."""
        ...

    def setUid(self, uid: str) -> None:  # noqa: N802 - Java name
        """Fix the operator ID."""
        ...


def refuse_unknown(explanation: str, deduplicates: bool) -> None:
    """Refuse a query with an operator that `assign` would refuse, before its table exists.

    Args:
        explanation: What Flink explains about the query, with ``JSON_EXECUTION_PLAN``.
        deduplicates: Whether the job de-duplicates, which is the one stateful step it may have.

    Raises:
        UnstableOperatorError: If an operator may keep state and is not known.
    """
    for node in _Plan.model_validate_json(explanation.partition(_PLAN_HEADING)[2]).nodes:
        known = node.pact == "Data Source" or _STATELESS.match(node.type)
        if not known and not (deduplicates and node.type.startswith(_DEDUPLICATE)):
            raise UnstableOperatorError(f"operator {node.type} may keep state, and has no fixed ID")


def assign(transformations: Iterable[Transformation], catalog: str, deduplicate_key: Sequence[str]) -> list[str]:
    """Set the ID of every stateful operator.

    The de-duplication key is part of its operator's ID: state kept for one key means nothing for another, and a restore
    that fails is better than one that silently forgets or confuses events.

    Args:
        transformations: The job's transformations; their inputs are followed.
        catalog: Name of the Iceberg catalog, left out of the IDs.
        deduplicate_key: Columns silver is de-duplicated on; empty if it is not.

    Returns:
        The IDs, in no particular order.

    Raises:
        UnstableOperatorError: If an operator is unknown, or two would get the same ID.
    """
    nodes = {node.getId(): node for node in _upstream(transformations)}
    tables = dict(_iceberg_tables(nodes.values(), catalog))
    used: list[str] = []
    for identifier, node in nodes.items():
        uid = _uid(node, tables.get(identifier), deduplicate_key)
        if uid is None:
            continue
        if uid in used:
            raise UnstableOperatorError(f"two operators would have the ID {uid}")
        node.setUid(uid)
        used.append(uid)
    return used


def _upstream(transformations: Iterable[Transformation]) -> Iterator[Transformation]:
    """The given transformations and everything they read from, once each."""
    pending, seen = list(transformations), set()
    while pending:
        node = pending.pop()
        if node.getId() not in seen:
            seen.add(node.getId())
            pending.extend(node.getInputs())  # not `+=`: a Java list would try to do the adding
            yield node


def _iceberg_tables(nodes: Iterable[Transformation], catalog: str) -> Iterator[tuple[int, str]]:
    """Which table each Iceberg operator writes. Only the last operator of a sink has the table in its name."""
    for sink in nodes:
        if not sink.getName().startswith(_ICEBERG_SINK):
            continue
        table = sink.getName().removeprefix(_ICEBERG_SINK).removeprefix(f"{catalog}.")
        node = sink
        while node is sink or node.getName() in _ICEBERG_ROLES:
            yield node.getId(), table
            (node,) = node.getInputs()


def _uid(node: Transformation, table: str | None, deduplicate_key: Sequence[str]) -> str | None:
    name, kind = node.getName(), node.getClass().getSimpleName()
    if table is not None:
        return f"{table}:{_ICEBERG_ROLES.get(name, 'sink')}"
    if kind == "SourceTransformation":
        return "source"
    if kind == "SinkTransformation" and name.startswith("dead_letters["):
        return "dead-letters"
    if name.startswith(_DEDUPLICATE) and deduplicate_key:
        return f"deduplicate:{','.join(deduplicate_key)}"
    if kind in _ROUTING or _STATELESS.match(name):
        return None
    raise UnstableOperatorError(f"operator {name} ({kind}) may keep state, and has no fixed ID")
