"""The Avro record schemas streams declare: the subset a stream can turn into table columns (rule S7)."""

from typing import Annotated, Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator

type Primitive = Literal["string", "long", "int", "double", "boolean"]

# Avro type -> Flink SQL type of the decoded column.
_COLUMN_TYPES: dict[str, str] = {
    "string": "STRING",
    "long": "BIGINT",
    "int": "INT",
    "double": "DOUBLE",
    "boolean": "BOOLEAN",
}

# Names starting with `_` are the runner's own columns (Kafka position, ingestion time).
FieldName = Annotated[str, StringConstraints(pattern=r"^[A-Za-z][A-Za-z0-9_]*$")]
RecordName = Annotated[str, StringConstraints(pattern=r"^[A-Za-z_][A-Za-z0-9_.]*$")]


class TimestampType(BaseModel):
    """A point in time: ``{"type": "long", "logicalType": "timestamp-millis"}``."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    type: Literal["long"]
    logical_type: Literal["timestamp-millis"] = Field(alias="logicalType")


type ValueType = Primitive | TimestampType


class AvroField(BaseModel):
    """One field of a record.

    Attributes:
        name: Column name.
        type: A supported type, or ``["null", <type>]`` for an optional value.
        default: Value for records written before the field existed; the registry requires one on every added field.
        doc: Free text.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    name: FieldName
    type: ValueType | tuple[Literal["null"], ValueType]
    default: Any = None
    doc: str | None = None

    @property
    def optional(self) -> bool:
        """Whether the value may be null."""
        return isinstance(self.type, tuple)

    @property
    def primitive(self) -> Primitive:
        """The Avro primitive behind the field, without the optional and timestamp wrappers."""
        kind = self.type[1] if isinstance(self.type, tuple) else self.type
        return kind.type if isinstance(kind, TimestampType) else kind


class AvroSchema(BaseModel):
    """A record schema (``streaming/<name>/*.avsc``)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    type: Literal["record"]
    name: RecordName
    namespace: RecordName | None = None
    doc: str | None = None
    fields: list[AvroField] = Field(min_length=1)

    @model_validator(mode="after")
    def _unique_names(self) -> Self:
        # Flink compares column names exactly, but Trino ignores case.
        names = [field.name.lower() for field in self.fields]
        if repeated := {name for name in names if names.count(name) > 1}:
            raise ValueError(f"repeated fields: {', '.join(sorted(repeated))}")
        return self


def columns(schema: dict[str, Any]) -> list[tuple[str, str]]:
    """The columns a record schema decodes to.

    Args:
        schema: An Avro record schema.

    Returns:
        ``(name, Flink SQL type)`` per field, in order. ``timestamp-millis`` is a ``BIGINT`` of epoch milliseconds.

    Raises:
        pydantic.ValidationError: If the schema is not a record of types the job can map.
    """
    return [(field.name, _COLUMN_TYPES[field.primitive]) for field in AvroSchema.model_validate(schema).fields]
