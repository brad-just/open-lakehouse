"""Typed settings read from environment variables.

Plain pydantic models with a ``from_env`` constructor, so they work wherever pydantic is installed, including the
Airflow image (which does not ship ``pydantic-settings``).
"""

import os
from collections.abc import Mapping
from typing import Self

from pydantic import BaseModel, ConfigDict, SecretStr


class AirbyteSettings(BaseModel):
    """How to reach Airbyte and (optionally) authenticate.

    Attributes:
        url: Server base URL.
        api_token: Static bearer token (``AIRBYTE_API_TOKEN``).
        client_id: Application client id (``AIRBYTE_CLIENT_ID``).
        client_secret: Application client secret (``AIRBYTE_CLIENT_SECRET``).
    """

    model_config = ConfigDict(frozen=True)

    url: str = "http://airbyte-airbyte-server-svc.airbyte.svc.cluster.local:8001"
    api_token: SecretStr | None = None
    client_id: str | None = None
    client_secret: SecretStr | None = None

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> Self:
        """Build settings from ``AIRBYTE_*`` variables (empty values count as unset).

        Args:
            environ: Mapping to read; defaults to ``os.environ``.

        Returns:
            The settings.
        """
        env = os.environ if environ is None else environ

        def get(name: str) -> str | None:
            return env.get(f"AIRBYTE_{name}") or None

        values = {
            "url": (get("URL") or cls.model_fields["url"].default).rstrip("/"),
            "api_token": get("API_TOKEN"),
            "client_id": get("CLIENT_ID"),
            "client_secret": get("CLIENT_SECRET"),
        }
        return cls.model_validate(values)


class DbtPodSettings(BaseModel):
    """How the DAG factory launches the dbt pod.

    Attributes:
        image: dbt image.
        image_pull_policy: Kubernetes pull policy.
        git_sync_image: git-sync image used by the init container.
        git_sync_repo: Repository holding ``dbt/``.
        git_sync_ref: Branch or tag to check out.
        namespace: Namespace the pod runs in.
    """

    model_config = ConfigDict(frozen=True)

    image: str = "open-lakehouse/dbt:dev"
    image_pull_policy: str = "IfNotPresent"
    git_sync_image: str = "registry.k8s.io/git-sync/git-sync:v4.4.2"
    git_sync_repo: str = "https://github.com/brad-just/open-lakehouse.git"
    git_sync_ref: str = "main"
    namespace: str = "airflow"

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> Self:
        """Build settings from ``DBT_*`` and ``GIT_SYNC_*`` variables (set by ``components/airflow``).

        Args:
            environ: Mapping to read; defaults to ``os.environ``.

        Returns:
            The settings.
        """
        env = os.environ if environ is None else environ
        mapping = {
            "image": "DBT_IMAGE",
            "image_pull_policy": "DBT_IMAGE_PULL_POLICY",
            "git_sync_image": "GIT_SYNC_IMAGE",
            "git_sync_repo": "GIT_SYNC_REPO",
            "git_sync_ref": "GIT_SYNC_REF",
            "namespace": "DBT_NAMESPACE",
        }
        return cls.model_validate({k: env[v] for k, v in mapping.items() if env.get(v)})
