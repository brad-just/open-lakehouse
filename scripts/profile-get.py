#!/usr/bin/env -S uv run --quiet --no-dev --project . python
"""Print one value from a profile: ``profile-get.py <profile> <dotted.key>`` (e.g. ``local storage.backend``)."""

import sys
from pathlib import Path
from typing import Any

from lakehouse.models.yamlio import read_yaml


def lookup(data: dict[str, Any], dotted: str) -> Any:
    """Follow a dotted key through nested mappings.

    Args:
        data: Parsed profile.
        dotted: Key such as ``storage.bucket``.

    Returns:
        The value found.

    Raises:
        KeyError: If any part of the path is missing.
    """
    node: Any = data
    for part in dotted.split("."):
        node = node[part]
    return node


def main(argv: list[str]) -> int:
    """Entry point; returns the process exit code."""
    if len(argv) != 2:
        print("usage: profile-get.py <profile> <dotted.key>", file=sys.stderr)
        return 2
    root = Path(__file__).resolve().parents[1]
    try:
        print(lookup(read_yaml(root / "profiles" / argv[0] / "profile.yaml"), argv[1]))
    except (KeyError, OSError) as e:
        print(f"profile-get: {e!r}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
