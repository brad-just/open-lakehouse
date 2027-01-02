import pytest

from lakehouse.checks.flink_sql import summarize


@pytest.mark.parametrize(
    "expression",
    [
        "EXTRACT(HOUR FROM event_time)",
        "TRIM(BOTH ' ' FROM a)",
        "SUBSTRING(UPPER(a) FROM 1 FOR 3)",
        "OVERLAY(a PLACING 'x' FROM 2)",
        "EXTRACT(DAY FROM TRIM(LEADING FROM a))",
        "a IS NOT DISTINCT FROM b",
        "a IS DISTINCT FROM b",
        "JSON_VALUE(a, '$.x' RETURNING INT DEFAULT 0 ON EMPTY)",
        "CAST(a AS ROW<x INT, y STRING>)",
        "'it''s FROM x, y JOIN z'",
        "payload.`count`",
        "`limit`",
        "a /* FROM other GROUP BY b */",
    ],
)
def test_row_level_expressions_are_not_mistaken_for_tables_or_state(expression: str) -> None:
    found = summarize(f"SELECT {expression} AS v, b FROM deduplicated WHERE b IN (1, 2)")
    assert (found.tables, found.not_row_level) == (["deduplicated"], [])


@pytest.mark.parametrize(
    ("sql", "tables"),
    [
        ("SELECT a FROM deduplicated, events", ["deduplicated", "events"]),
        ("SELECT a FROM deduplicated AS d, `events` e WHERE d.a = e.a", ["deduplicated", "events"]),
        ("SELECT a FROM (SELECT a, b FROM deduplicated) AS t", ["deduplicated"]),
        ("SELECT a FROM (SELECT a FROM deduplicated) AS t, events", ["deduplicated", "events"]),
        ("SELECT a FROM deduplicated WHERE a IN (SELECT a FROM deduplicated)", ["deduplicated", "deduplicated"]),
        ("SELECT a FROM lh.`silver`.Other", ["lh.silver.other"]),
        ("SELECT 1", []),
    ],
)
def test_every_table_is_found(sql: str, tables: list[str]) -> None:
    assert summarize(sql).tables == tables


@pytest.mark.parametrize(
    ("sql", "found"),
    [
        ("SELECT COUNT(*) FROM t", ["COUNT()"]),
        ("SELECT DISTINCT a FROM t ORDER  BY a LIMIT 3", ["DISTINCT", "LIMIT", "ORDER BY"]),
        ("SELECT sum(a) OVER w FROM t", ["OVER", "SUM()"]),
        ("SELECT a FROM t UNION ALL SELECT a FROM t", ["UNION"]),
    ],
)
def test_stateful_work_is_found(sql: str, found: list[str]) -> None:
    assert summarize(sql).not_row_level == found
