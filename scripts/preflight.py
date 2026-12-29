#!/usr/bin/env -S uv run --quiet --no-dev --project . python
"""Refuse a cloud deploy that would use a locally built init image: ``preflight.py <profile> [component]``.

``polaris-init`` blocks Trino, Spark and Airbyte, so an image the cluster cannot pull stalls the whole deploy.
Set ``ALLOW_LOCAL_IMAGES=1`` to skip, e.g. for a kind cluster that uses cloud storage.
"""

import logging
import os
import subprocess
import sys
from pathlib import Path

from lakehouse.models import Profile
from lakehouse.preflight import needs_registry_images, unpullable_images

log = logging.getLogger("preflight")


def main(argv: list[str]) -> int:
    """Entry point; returns the process exit code."""
    logging.basicConfig(format="preflight: %(message)s")
    if not argv or len(argv) > 2:
        log.error("usage: preflight.py <profile> [component]")
        return 2
    name, component = argv[0], argv[1] if len(argv) == 2 else ""
    # Deploying one other component does not (re)run the init Job.
    if component not in ("", "polaris-init") or os.environ.get("ALLOW_LOCAL_IMAGES") == "1":
        return 0
    root = Path(__file__).resolve().parents[1]
    if not needs_registry_images(Profile.from_file(root / "profiles" / name / "profile.yaml")):
        return 0
    command = ["helmfile", "-e", name, "-l", "component=polaris-init", "template", "--skip-deps"]
    rendered = subprocess.run(command, cwd=root, check=True, capture_output=True, text=True).stdout
    bad = unpullable_images(rendered)
    if not bad:
        return 0
    log.error(
        "profile '%s' would run polaris-init from %s, which its cluster cannot pull. Push the image "
        "(docker/bench/Dockerfile) to a registry and set image.tools in profiles/%s/values/polaris-init.yaml.gotmpl.",
        name,
        ", ".join(bad),
        name,
    )
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
