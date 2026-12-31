"""Moves records from a source to a sink at a steady rate."""

from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from itertools import islice

from lakehouse.streaming.generator import EventSource, RecordKind
from lakehouse.streaming.sinks import EventSink


@dataclass(frozen=True, slots=True)
class PublishSummary:
    """What a run sent.

    Attributes:
        total: Records sent.
        by_kind: Records sent per kind, for comparing with what a consumer stored.
    """

    total: int
    by_kind: dict[RecordKind, int]


class Publisher:
    """Publishes a fixed number of records."""

    def __init__(
        self, source: EventSource, sink: EventSink, clock: Callable[[], float], sleep: Callable[[float], None]
    ) -> None:
        """Create the publisher.

        Args:
            source: Where records come from.
            sink: Where they go; closed when the run ends.
            clock: Monotonic time in seconds.
            sleep: Pause function.
        """
        self._source = source
        self._sink = sink
        self._clock = clock
        self._sleep = sleep

    def run(self, count: int, rate: float) -> PublishSummary:
        """Send ``count`` records.

        Args:
            count: How many records to send.
            rate: Records per second; 0 sends as fast as possible.

        Returns:
            What was sent.

        Raises:
            DeliveryError: If the sink could not deliver everything.
        """
        kinds: Counter[RecordKind] = Counter()
        start = self._clock()
        for index, record in enumerate(islice(self._source.records(), count)):
            if rate > 0:
                # Schedule from the start time so that small delays do not accumulate.
                wait = start + index / rate - self._clock()
                if wait > 0:
                    self._sleep(wait)
            self._sink.send(record)
            kinds[record.kind] += 1
        self._sink.close()
        return PublishSummary(total=kinds.total(), by_kind=dict(kinds))
