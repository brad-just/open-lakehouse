"""The ``profiles/<env>/profile.yaml`` format: which backends an environment uses."""

from pathlib import Path
from typing import Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field

from lakehouse.models.stream import StreamName
from lakehouse.models.yamlio import read_yaml


class StorageChoice(BaseModel):
    """Object storage backend and its settings (account, bucket, ...)."""

    model_config = ConfigDict(extra="allow", frozen=True)

    backend: Literal["seaweedfs", "s3", "adls"]


class PostgresChoice(BaseModel):
    """PostgreSQL backend and its settings."""

    model_config = ConfigDict(extra="allow", frozen=True)

    backend: Literal["in-cluster", "aws-rds", "azure-flexible"]


class SecretsChoice(BaseModel):
    """Secrets backend and its settings."""

    model_config = ConfigDict(extra="allow", frozen=True)

    backend: Literal["generated", "aws-secrets-manager", "azure-key-vault"]


class StreamingChoice(BaseModel):
    """Kafka backend and its settings; ``none`` deploys no streaming component.

    Attributes:
        backend: Who runs Kafka.
        jobs: Streams to run: directories under ``streaming/``.
    """

    model_config = ConfigDict(extra="allow", frozen=True)

    backend: Literal["none", "strimzi"] = "none"
    jobs: list[StreamName] = Field(default_factory=list)


class DagSyncSpec(BaseModel):
    """Where Airflow git-syncs DAGs and dbt models from (YAML keys are camelCase)."""

    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)

    repo: str
    branch: str | None = None
    credentials_secret: str | None = Field(default=None, alias="credentialsSecret")
    ssh_key_secret: str | None = Field(default=None, alias="sshKeySecret")


class DbtImageSpec(BaseModel):
    """Image settings for the dbt pod launched by pipeline DAGs."""

    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)

    image: str | None = None
    image_pull_policy: Literal["Always", "IfNotPresent", "Never"] | None = Field(default=None, alias="imagePullPolicy")


class Profile(BaseModel):
    """A deployment profile.

    Attributes:
        storage: Object storage backend.
        postgres: PostgreSQL backend.
        secrets: Secrets backend.
        streaming: Kafka backend; streaming is off when the key is absent.
        sizing: Resource sizing class.
        components: Per-component overrides, keyed by component name.
        dags: Git-sync settings for Airflow.
        dbt: dbt pod image settings.
    """

    model_config = ConfigDict(extra="allow", frozen=True)

    storage: StorageChoice
    postgres: PostgresChoice
    secrets: SecretsChoice
    streaming: StreamingChoice = StreamingChoice()
    sizing: Literal["small", "medium", "large"] | None = None
    components: dict[str, dict[str, Any]] | None = None
    dags: DagSyncSpec | None = None
    dbt: DbtImageSpec | None = None

    @property
    def backends(self) -> dict[str, str]:
        """Selected backend per contract kind."""
        return {
            "storage": self.storage.backend,
            "postgres": self.postgres.backend,
            "secrets": self.secrets.backend,
            "streaming": self.streaming.backend,
        }

    @classmethod
    def from_file(cls, path: Path) -> Self:
        """Load and validate a profile file.

        Args:
            path: Path to ``profile.yaml``.

        Returns:
            The validated profile.
        """
        return cls.model_validate(read_yaml(path))
