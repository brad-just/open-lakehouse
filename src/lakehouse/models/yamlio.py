"""Small helper for reading YAML mappings."""

from pathlib import Path
from typing import Any

import yaml


def read_yaml(path: Path) -> dict[str, Any]:
    """Read a YAML file that must contain a mapping.

    Args:
        path: File to read.

    Returns:
        The decoded mapping (empty when the file is empty).

    Raises:
        ValueError: If the document is not a mapping.
    """
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    if data is None:
        return {}
    if not isinstance(data, dict):
        raise ValueError(f"{path}: expected a YAML mapping, got {type(data).__name__}")
    return data
