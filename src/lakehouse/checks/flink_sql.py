"""Finds what a stream's ``SELECT`` reads and whether it is row-level, without a Flink installation.

This reads tokens, not grammar: SQL parsers for Python reject valid Flink syntax (``JSON_VALUE(... RETURNING INT)``,
``ROW<...>``), which would block correct models. The runner has the last word (``operator_ids.py``).
"""

import re
from collections.abc import Iterator
from dataclasses import dataclass, field

_TOKEN = re.compile(r"--[^\n]*|/\*.*?\*/|'(?:[^']|'')*'|`(?:[^`]|``)*`|\w+|[^\w\s]", re.DOTALL)
# Clauses that need state, or a design the runner does not provide (docs/streaming.md, S6).
_CLAUSES = {"JOIN", "DISTINCT", "OVER", "UNION", "INTERSECT", "EXCEPT", "MINUS", "HAVING", "LIMIT", "FETCH", "OFFSET"}
_CLAUSES |= {"MATCH_RECOGNIZE"}
_CLAUSES_WITH_BY = {"GROUP", "ORDER"}
# Flink's built-in aggregate functions. Without GROUP BY they have no keyword that gives them away.
_AGGREGATES = {"COUNT", "SUM", "AVG", "MIN", "MAX", "LISTAGG", "COLLECT", "ARRAY_AGG", "FIRST_VALUE", "LAST_VALUE"}
_AGGREGATES |= {"STDDEV", "STDDEV_POP", "STDDEV_SAMP", "VARIANCE", "VAR_POP", "VAR_SAMP", "APPROX_COUNT_DISTINCT"}
_AGGREGATES |= {"JSON_ARRAYAGG", "JSON_OBJECTAGG"}
# In these, FROM separates arguments: EXTRACT(HOUR FROM event_time).
_FROM_IN_ARGUMENTS = {"EXTRACT", "TRIM", "SUBSTRING", "OVERLAY"}
_END_OF_FROM = {"WHERE", "SELECT"}


@dataclass(slots=True)
class _Scope:
    """What is between one pair of parentheses; the outermost is the whole statement."""

    function: str = ""
    in_from: bool = False  # between FROM and the next clause, where a comma starts another table


@dataclass(frozen=True, slots=True)
class SelectSummary:
    """What a ``SELECT`` does.

    Attributes:
        tables: Every table or view it reads, in lower case, once for each time it is read.
        not_row_level: The clauses and aggregate functions in it that are not row-level work, sorted.
    """

    tables: list[str] = field(default_factory=list)
    not_row_level: list[str] = field(default_factory=list)


def summarize(sql: str) -> SelectSummary:
    """Look through one ``SELECT``.

    Args:
        sql: Flink SQL, comments and string literals included.

    Returns:
        What it reads and does.
    """
    tokens = [token for token in _TOKEN.findall(sql) if not token.startswith(("--", "/*"))]
    return SelectSummary(tables=list(_tables(tokens)), not_row_level=sorted(set(_not_row_level(tokens))))


def _at(tokens: list[str], index: int) -> str:
    """The token in upper case, or nothing outside the statement."""
    return tokens[index].upper() if 0 <= index < len(tokens) else ""


def _is_comparison(tokens: list[str], distinct: int) -> bool:
    """Whether this DISTINCT belongs to ``IS [NOT] DISTINCT FROM``, which compares two values."""
    before = _at(tokens, distinct - 1)
    return before == "IS" or (before == "NOT" and _at(tokens, distinct - 2) == "IS")


def _not_row_level(tokens: list[str]) -> Iterator[str]:
    for index in range(len(tokens)):
        word, following = _at(tokens, index), _at(tokens, index + 1)
        if _at(tokens, index - 1) == ".":
            continue  # a field of a row: `payload.count`
        if word in _CLAUSES and not (word == "DISTINCT" and _is_comparison(tokens, index)):
            yield word
        elif word in _CLAUSES_WITH_BY and following == "BY":
            yield f"{word} BY"
        elif word in _AGGREGATES and following == "(":
            yield f"{word}()"


def _tables(tokens: list[str]) -> Iterator[str]:
    scopes = [_Scope()]
    for index in range(len(tokens)):
        word, scope = _at(tokens, index), scopes[-1]
        if word == "(":
            scopes.append(_Scope(function=_at(tokens, index - 1)))
        elif word == ")" and len(scopes) > 1:
            scopes.pop()
        elif word in _END_OF_FROM:
            scope.in_from = False
        elif word == "FROM":
            if scope.function in _FROM_IN_ARGUMENTS:
                continue
            if _at(tokens, index - 1) == "DISTINCT" and _is_comparison(tokens, index - 1):
                continue
            scope.in_from = True
            yield from _table_at(tokens, index + 1)
        elif word == "," and scope.in_from:
            yield from _table_at(tokens, index + 1)


def _table_at(tokens: list[str], index: int) -> Iterator[str]:
    """The table named here, or nothing for a subquery: what that reads is found at its own FROM."""
    if _at(tokens, index) in ("", "("):
        return
    name = tokens[index].strip("`")
    while _at(tokens, index + 1) == "." and index + 2 < len(tokens):
        index += 2
        name += "." + tokens[index].strip("`")
    yield name.lower()
