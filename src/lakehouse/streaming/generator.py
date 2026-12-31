"""Seeded synthetic purchases, with the faults a streaming job must survive mixed in on request."""

import random
from collections import deque
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Protocol, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from lakehouse.streaming.events import PurchaseEvent


class RecordKind(StrEnum):
    """Why a record looks the way it does."""

    VALID = "valid"
    DUPLICATE = "duplicate"
    LATE = "late"
    MALFORMED = "malformed"


@dataclass(frozen=True, slots=True)
class Record:
    """A message ready to publish.

    Attributes:
        key: Message key.
        value: Message body.
        kind: What the record is meant to test; not part of the message.
    """

    key: str
    value: bytes
    kind: RecordKind


class GeneratorSettings(BaseModel):
    """What to generate.

    Attributes:
        run_id: Identifies this run inside every event.
        seed: The same seed and clock produce the same records.
        users: Buyers are numbered 1..users.
        products: Products are numbered 1..products.
        duplicate_rate: Share of records that repeat a recent one.
        late_rate: Share of events backdated by up to ``max_lateness_seconds``.
        malformed_rate: Share of records a consumer must send to its dead-letter topic.
        max_lateness_seconds: Upper bound on how old a late event is.
    """

    model_config = ConfigDict(frozen=True)

    run_id: str = Field(min_length=1)
    seed: int = 0
    users: int = Field(default=500, ge=1)
    products: int = Field(default=100, ge=1)
    duplicate_rate: float = Field(default=0.0, ge=0, le=1)
    late_rate: float = Field(default=0.0, ge=0, le=1)
    malformed_rate: float = Field(default=0.0, ge=0, le=1)
    max_lateness_seconds: int = Field(default=600, ge=1)

    @model_validator(mode="after")
    def _rates_fit(self) -> Self:
        if self.duplicate_rate + self.late_rate + self.malformed_rate > 1:
            raise ValueError("duplicate_rate, late_rate and malformed_rate must add up to at most 1")
        return self


class EventSource(Protocol):
    """Anything that yields an endless stream of records."""

    def records(self) -> Iterator[Record]:
        """Yield records until the caller stops asking."""
        ...


class SyntheticPurchaseSource:
    """Generates :class:`PurchaseEvent` records.

    ``sequence`` counts new events only. Duplicates repeat one and malformed records use none, so the valid events of
    a run, de-duplicated, are numbered without gaps.
    """

    def __init__(self, settings: GeneratorSettings, clock: Callable[[], datetime]) -> None:
        """Create the source.

        Args:
            settings: What to generate.
            clock: Returns the current time as an aware datetime.
        """
        self._settings = settings
        self._clock = clock

    def records(self) -> Iterator[Record]:
        """Yield records until the caller stops asking.

        Yields:
            The next record. Each call to ``records`` starts the same seeded sequence again.
        """
        settings = self._settings
        rng = random.Random(settings.seed)  # noqa: S311 - test data, not security
        recent: deque[Record] = deque(maxlen=100)
        sequence = 0
        while True:
            roll = rng.random()
            if roll < settings.malformed_rate:
                yield self._malformed(rng)
            elif roll < settings.malformed_rate + settings.duplicate_rate and recent:
                original = rng.choice(recent)
                yield Record(original.key, original.value, RecordKind.DUPLICATE)
            else:
                late = roll >= 1 - settings.late_rate
                record = self._event(rng, sequence, late)
                sequence += 1
                recent.append(record)
                yield record

    def _event(self, rng: random.Random, sequence: int, late: bool) -> Record:
        settings = self._settings
        event_time = self._clock()
        if late:
            event_time -= timedelta(seconds=rng.randint(1, settings.max_lateness_seconds))
        quantity = rng.randint(1, 5)
        event = PurchaseEvent(
            event_id=f"{settings.run_id}-{sequence}",
            run_id=settings.run_id,
            sequence=sequence,
            event_time=event_time,
            user_id=rng.randint(1, settings.users),
            product_id=rng.randint(1, settings.products),
            quantity=quantity,
            amount_cents=quantity * rng.randint(100, 20_000),
        )
        kind = RecordKind.LATE if late else RecordKind.VALID
        return Record(str(event.user_id), event.model_dump_json().encode(), kind)

    def _malformed(self, rng: random.Random) -> Record:
        user = rng.randint(1, self._settings.users)
        body = rng.choice(
            [
                b'{"event_id": "truncated',  # not JSON
                f'{{"user_id": {user}}}'.encode(),  # fields missing
                f'{{"user_id": {user}, "amount_cents": "a lot"}}'.encode(),  # wrong type
            ]
        )
        return Record(str(user), body, RecordKind.MALFORMED)
