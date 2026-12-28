"""The ``pipelines/<name>/pipeline.yaml`` format: one Airbyte source plus how its dbt models are selected."""

from pathlib import Path
from typing import Annotated, Any, Self

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

from lakehouse.models.yamlio import read_yaml

PipelineName = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_]{0,40}$")]
ConnectorId = Annotated[str, StringConstraints(pattern=r"^[0-9a-f-]{36}$")]
SecretName = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_]+$")]


class SourceSpec(BaseModel):
    """The Airbyte source of a pipeline.

    Attributes:
        definition_id: Airbyte connector definition id (``make ingest-defs`` lists them).
        config: Connector configuration passed to Airbyte as is.
        secrets: Config keys filled from named secrets at apply time, never committed.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    definition_id: ConnectorId
    config: dict[str, Any]
    secrets: dict[str, SecretName] = Field(default_factory=dict)


class DbtSpec(BaseModel):
    """How the pipeline's dbt models are selected.

    Attributes:
        select: Any dbt node selector. Defaults to ``tag:<pipeline name>``.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    select: str | None = Field(default=None, description="dbt node selector; default tag:<name>.")


class PipelineSpec(BaseModel):
    """A complete pipeline definition.

    Attributes:
        name: Pipeline name; also the Airbyte connection name, bronze table prefix and DAG id suffix.
        description: Free text shown in Airflow.
        schedule: Airflow cron expression or preset (``@daily``); ``None`` means manual.
        tags: Extra Airflow tags.
        source: The Airbyte source.
        dbt: dbt selection settings.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    name: PipelineName
    description: str | None = None
    schedule: str | None = Field(default=None, description="Airflow cron expression or preset (@daily); null = manual.")
    tags: list[str] = Field(default_factory=list)
    source: SourceSpec
    dbt: DbtSpec = Field(default_factory=DbtSpec)

    @property
    def dbt_select(self) -> str:
        """The dbt selector for this pipeline's models."""
        return self.dbt.select or f"tag:{self.name}"

    @classmethod
    def from_file(cls, path: Path) -> Self:
        """Load and validate a ``pipeline.yaml``.

        Args:
            path: Path to the file; its parent directory name must equal the pipeline name.

        Returns:
            The validated spec.

        Raises:
            ValueError: If the directory name does not match the pipeline name.
            pydantic.ValidationError: If the content is invalid.
        """
        spec = cls.model_validate(read_yaml(path))
        if path.parent.name != spec.name:
            raise ValueError(f"{path}: directory name {path.parent.name!r} must equal pipeline name {spec.name!r}")
        return spec
