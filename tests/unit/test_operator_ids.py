import json
from collections.abc import Iterator
from dataclasses import dataclass, field

import pytest

from lakehouse.streaming.operator_ids import UnstableOperatorError, assign, refuse_unknown


@dataclass
class _Class:
    name: str

    def getSimpleName(self) -> str:  # noqa: N802
        return self.name


class _JavaList:
    """Like py4j's: it can be read, but not added to a Python list."""

    def __init__(self, items: list["Node"]) -> None:
        self._items = items

    def __iter__(self) -> Iterator["Node"]:
        return iter(self._items)

    def __radd__(self, other: object) -> None:
        raise AttributeError("'list' object has no attribute '_get_object_id'")


@dataclass
class Node:
    """Stands in for Flink's Java transformation."""

    id: int
    name: str
    inputs: list["Node"] = field(default_factory=list)
    kind: str = "OneInputTransformation"
    uid: str | None = None

    def getId(self) -> int:  # noqa: N802
        return self.id

    def getName(self) -> str:  # noqa: N802
        return self.name

    def getInputs(self) -> _JavaList:  # noqa: N802
        return _JavaList(self.inputs)

    def getClass(self) -> _Class:  # noqa: N802
        return _Class(self.kind)

    def setUid(self, uid: str) -> None:  # noqa: N802
        self.uid = uid


def _iceberg(first: int, table: str, rows: Node) -> Node:
    writer = Node(first, "IcebergStreamWriter", [rows])
    committer = Node(first + 1, "IcebergFilesCommitter", [writer])
    return Node(first + 2, f"IcebergSink lh.{table}", [committer], "SinkTransformation")


def _job(silver: bool, extra_step: bool = False) -> list[Node]:
    """Names as Flink 2.3.1 plans them; the numbers in brackets change with the query."""
    shift = 10 if extra_step else 0
    source = Node(1, "KafkaSource-default_catalog.default_database.source", [], "SourceTransformation")
    decoded = Node(2, f"PythonCalc[{2 + shift}]", [source])
    sinks = [_iceberg(10, "bronze.t", Node(3, f"Calc[{3 + shift}]", [decoded]))]
    if silver:
        shuffled = Node(20, "Exchange[6]", [decoded], "PartitionTransformation")
        first = Node(21, f"Deduplicate[{7 + shift}]", [shuffled])
        sinks.append(_iceberg(30, "silver.t", Node(22, "Calc[8]", [first])))
    bad = Node(40, "PythonCalc[10]", [source])
    return [*sinks, Node(41, f"dead_letters[{12 + shift}]", [bad], "SinkTransformation")]


BRONZE = {"source", "dead-letters", "bronze.t:writer", "bronze.t:committer", "bronze.t:sink"}


def test_adding_silver_keeps_every_existing_id() -> None:
    before = assign(_job(silver=False), "lh", ())
    after = assign(_job(silver=True), "lh", ["event_id"])
    assert set(before) == BRONZE
    assert set(after) - BRONZE == {"deduplicate:event_id", "silver.t:writer", "silver.t:committer", "silver.t:sink"}


def test_ids_do_not_depend_on_the_plans_numbers() -> None:
    plain, changed = (assign(_job(True, extra_step=extra), "lh", ["event_id"]) for extra in (False, True))
    assert set(plain) == set(changed)


def test_changing_the_key_changes_the_id() -> None:
    assert "deduplicate:user_id,event_id" in assign(_job(True), "lh", ["user_id", "event_id"])


@pytest.mark.parametrize("name", ["GroupAggregate[4]", "Join[4]", "SinkMaterializer[4]", "Deduplicate[4]"])
def test_operator_that_may_keep_state_is_refused(name: str) -> None:
    bronze, *_ = _job(silver=False)
    with pytest.raises(UnstableOperatorError, match="may keep state"):
        assign([_iceberg(50, "silver.t", Node(49, name, [bronze.inputs[0].inputs[0].inputs[0]]))], "lh", ())


def test_two_operators_cannot_share_an_id() -> None:
    rows = Node(1, "Calc[1]")
    with pytest.raises(UnstableOperatorError, match="two operators"):
        assign([_iceberg(10, "bronze.t", rows), _iceberg(20, "bronze.t", rows)], "lh", ())


def _explained(*operators: str) -> str:
    """As Flink 2.3.1 prints it, without the fields that are not read."""
    source = {"id": 1, "type": "Source: KafkaSource-default_catalog.default_database.source", "pact": "Data Source"}
    nodes = [source, *({"id": 2, "type": name, "pact": "Operator"} for name in operators)]
    return "== Abstract Syntax Tree ==\nLogicalProject\n\n== Physical Execution Plan ==\n" + json.dumps(
        {"nodes": nodes}
    )


def test_planned_model_is_accepted() -> None:
    refuse_unknown(_explained("PythonCalc[5]", "Calc[6]", "Deduplicate[8]", "Calc[9]"), deduplicates=True)


@pytest.mark.parametrize(
    ("name", "deduplicates"), [("GroupAggregate[11]", True), ("Join[4]", True), ("Deduplicate[8]", False)]
)
def test_planned_model_that_may_keep_state_is_refused(name: str, deduplicates: bool) -> None:
    with pytest.raises(UnstableOperatorError, match="may keep state"):
        refuse_unknown(_explained("Calc[6]", name), deduplicates)
