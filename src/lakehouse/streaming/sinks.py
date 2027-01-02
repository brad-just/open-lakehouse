"""Where records go: a text stream (no broker needed) or a Kafka topic."""

from abc import ABC, abstractmethod
from collections.abc import Callable
from typing import Protocol, TextIO

from lakehouse.streaming.generator import Record


class DeliveryError(RuntimeError):
    """The broker did not accept every record."""


class EventSink(ABC):
    """Destination of published records."""

    @abstractmethod
    def send(self, record: Record) -> None:
        """Publish one record; delivery may be asynchronous until :meth:`close`.

        Args:
            record: What to publish.
        """

    @abstractmethod
    def close(self) -> None:
        """Wait until everything sent is delivered.

        Raises:
            DeliveryError: If any record was not delivered.
        """


class LineSink(EventSink):
    """Writes each message body as one line."""

    def __init__(self, stream: TextIO) -> None:
        """Create the sink.

        Args:
            stream: Open text stream; the caller owns it.
        """
        self._stream = stream

    def send(self, record: Record) -> None:
        """Write the body and a newline.

        Args:
            record: What to write.
        """
        self._stream.write(record.value.decode() + "\n")

    def close(self) -> None:
        """Flush the stream."""
        self._stream.flush()


class KafkaProducerClient(Protocol):
    """The part of ``confluent_kafka.Producer`` the sink uses."""

    def produce(self, topic: str, *, value: bytes, key: str, on_delivery: Callable[..., None]) -> None:
        """Queue one message."""
        ...

    def poll(self, timeout: float) -> int:
        """Run pending delivery callbacks."""
        ...

    def flush(self, timeout: float) -> int:
        """Wait for queued messages; returns how many are still undelivered."""
        ...


class KafkaSink(EventSink):
    """Publishes to one Kafka topic."""

    def __init__(self, producer: KafkaProducerClient, topic: str, flush_timeout: float = 30.0) -> None:
        """Create the sink.

        Args:
            producer: A configured Kafka producer.
            topic: Topic to publish to.
            flush_timeout: Seconds :meth:`close` waits for outstanding messages.
        """
        self._producer = producer
        self._topic = topic
        self._flush_timeout = flush_timeout
        self._errors: list[str] = []

    def send(self, record: Record) -> None:
        """Queue the record, waiting for room while the producer's queue is full.

        Args:
            record: What to publish.

        Raises:
            DeliveryError: If the queue is full and the broker is not taking messages.
        """
        while True:
            try:
                self._producer.produce(self._topic, value=record.value, key=record.key, on_delivery=self._delivered)
                break
            except BufferError:
                # Ends: the client gives up on undeliverable messages after its own timeout and reports them as errors.
                if self._errors:
                    raise DeliveryError(f"queue full, {len(self._errors)} failed: {self._errors[0]}") from None
                self._producer.poll(0.5)
        self._producer.poll(0)

    def close(self) -> None:
        """Flush the producer.

        Raises:
            DeliveryError: If messages failed or are still undelivered after the timeout.
        """
        pending = self._producer.flush(self._flush_timeout)
        if pending or self._errors:
            first = self._errors[0] if self._errors else "timed out"
            raise DeliveryError(f"{pending} undelivered, {len(self._errors)} failed: {first}")

    def _delivered(self, error: object, _message: object) -> None:
        if error is not None:
            self._errors.append(str(error))
