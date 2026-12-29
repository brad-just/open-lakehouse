"""Cloud deploys must not use images that only exist on the developer's machine."""

from pathlib import Path

from lakehouse.models import Profile
from lakehouse.preflight import needs_registry_images, unpullable_images

ROOT = Path(__file__).resolve().parents[2]

MANIFEST = """
kind: Job
spec:
  template:
    spec:
      initContainers: [{name: a, image: "apache/polaris-admin-tool:1.10.0"}]
      containers: [{name: b, image: "open-lakehouse/bench:dev"}]
---
kind: Secret
"""


def test_only_local_images_are_reported() -> None:
    assert unpullable_images(MANIFEST) == ["open-lakehouse/bench:dev"]
    assert unpullable_images(MANIFEST.replace("open-lakehouse/bench:dev", "registry.example/bench:1")) == []
    assert unpullable_images(MANIFEST.replace("open-lakehouse/bench:dev", "CHANGE_ME/bench:1"))


def test_cloud_profiles_need_registry_images() -> None:
    needed = {
        name: needs_registry_images(Profile.from_file(ROOT / "profiles" / name / "profile.yaml"))
        for name in ("local", "ci", "aws", "azure")
    }
    assert needed == {"local": False, "ci": False, "aws": True, "azure": True}
