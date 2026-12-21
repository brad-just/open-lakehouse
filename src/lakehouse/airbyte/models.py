"""Typed views of the Airbyte API responses this repo uses."""

from pydantic import BaseModel, ConfigDict, Field


class Connection(BaseModel):
    """An Airbyte connection."""

    model_config = ConfigDict(extra="ignore", frozen=True, populate_by_name=True)

    connection_id: str = Field(alias="connectionId")
    name: str
    status: str | None = None


class Job(BaseModel):
    """An Airbyte job (a sync run)."""

    model_config = ConfigDict(extra="ignore", frozen=True, populate_by_name=True)

    job_id: int = Field(alias="jobId")
    status: str
    rows_synced: int | None = Field(default=None, alias="rowsSynced")
    bytes_synced: int | None = Field(default=None, alias="bytesSynced")
