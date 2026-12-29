"""Deploy-time checks that ``make validate`` cannot do, because templating an incomplete profile is legitimate."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import yaml

from lakehouse.models import Profile

LOCAL_IMAGE_PREFIX = "open-lakehouse/"
PLACEHOLDER = "CHANGE_ME"


def needs_registry_images(profile: Profile) -> bool:
    """Whether a profile targets a cluster that cannot use images loaded into kind.

    Args:
        profile: The profile being deployed.

    Returns:
        ``True`` when either backend is outside the cluster.
    """
    return profile.storage.backend != "seaweedfs" or profile.postgres.backend != "in-cluster"


def _images(node: Any) -> Iterator[str]:
    if isinstance(node, dict):
        for key, value in node.items():
            if key == "image" and isinstance(value, str):
                yield value
            else:
                yield from _images(value)
    elif isinstance(node, list):
        for item in node:
            yield from _images(item)


def unpullable_images(manifests: str) -> list[str]:
    """Images in rendered manifests that a cloud cluster cannot pull.

    Args:
        manifests: Multi-document YAML, as printed by ``helmfile template``.

    Returns:
        The locally built or placeholder image references, sorted and without duplicates.
    """
    found = {image for document in yaml.safe_load_all(manifests) for image in _images(document)}
    return sorted(i for i in found if i.startswith(LOCAL_IMAGE_PREFIX) or PLACEHOLDER in i)
