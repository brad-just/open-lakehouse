"""Create or inspect Kafka topics: ``python -m lakehouse.streaming.topics create|count <topic>...``.

``committed --group flink-<job> <topic>`` prints where a job recreated without its state would start reading, and
``commit --group flink-<job> --offset <partition>=<next offset> <topic>`` moves it. Flink commits its offsets a
checkpoint behind, even when it stops with a savepoint, so a handover sets them from what the table holds
(docs/flink-jobs.md).

The broker does not create topics on first use, so whoever deploys a stream creates them here.
"""

import argparse
import logging
import sys
from collections.abc import Mapping, Sequence

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient
from confluent_kafka.cimpl import NewTopic

from lakehouse.streaming.connection import KafkaConnection

log = logging.getLogger(__name__)


class TopicAdmin:
    """Topic operations over any Kafka-compatible broker."""

    def __init__(self, connection: KafkaConnection, timeout: float = 30.0) -> None:
        """Create the client.

        Args:
            connection: Broker and credentials.
            timeout: Seconds per request.
        """
        self._connection = connection
        self._timeout = timeout

    def reachable(self) -> bool:
        """Whether the broker answers and accepts the credentials (at most 10 seconds)."""
        try:
            AdminClient(self._connection.client_config()).list_topics(timeout=10)
        except KafkaException as error:
            log.info("Kafka: %s", error)
            return False
        return True

    def create(self, topic: str, partitions: int = 1) -> bool:
        """Create a topic with the broker's default replication, unless it exists.

        Args:
            topic: Topic name.
            partitions: Partition count for a new topic.

        Returns:
            True when it was created, False when it already existed.

        Raises:
            KafkaException: If the broker refuses.
        """
        admin = AdminClient(self._connection.client_config())
        request = admin.create_topics([NewTopic(topic, num_partitions=partitions)], request_timeout=self._timeout)
        try:
            request[topic].result()
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
            return False
        return True

    def count(self, topic: str) -> int:
        """Records ever written to a topic.

        Args:
            topic: Topic name.

        Returns:
            The sum of its partitions' end offsets.
        """
        consumer = Consumer({**self._connection.client_config(), "group.id": "topic-count"})
        try:
            ends = [consumer.get_watermark_offsets(p, timeout=self._timeout) for p in self._partitions(consumer, topic)]
            return sum(int(high) for _, high in ends)
        finally:
            consumer.close()

    def committed(self, topic: str, group: str) -> dict[int, int | None]:
        """Next offset a consumer group reads in each partition.

        Args:
            topic: Topic name.
            group: Consumer group.

        Returns:
            Offset by partition; ``None`` where the group has committed nothing.
        """
        consumer = Consumer({**self._connection.client_config(), "group.id": group})
        try:
            found = consumer.committed(self._partitions(consumer, topic), timeout=self._timeout)
            return {p.partition: p.offset if p.offset >= 0 else None for p in found}
        finally:
            consumer.close()

    def commit(self, topic: str, group: str, offsets: Mapping[int, int]) -> None:
        """Set the next offset a consumer group reads. The group's job must be stopped.

        Args:
            topic: Topic name.
            group: Consumer group.
            offsets: Next offset for every partition of the topic.

        Raises:
            ValueError: If a partition is missing or does not exist.
            KafkaException: If the broker refuses, e.g. because the group is in use.
        """
        consumer = Consumer({**self._connection.client_config(), "group.id": group})
        try:
            if (existing := {p.partition for p in self._partitions(consumer, topic)}) != set(offsets):
                raise ValueError(f"{topic} has partitions {sorted(existing)}: give an offset for each")
            wanted = [TopicPartition(topic, partition, offset) for partition, offset in offsets.items()]
            consumer.commit(offsets=wanted, asynchronous=False)
        finally:
            consumer.close()

    def _partitions(self, consumer: Consumer, topic: str) -> list[TopicPartition]:
        return [
            TopicPartition(topic, p)
            for p in consumer.list_topics(topic, timeout=self._timeout).topics[topic].partitions
        ]


def main(argv: Sequence[str] | None = None) -> int:
    """Entry point; returns the process exit code."""
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser(prog="topics", description="Create or inspect Kafka topics.")
    parser.add_argument("action", choices=["create", "count", "committed", "commit"])
    parser.add_argument("--group", help="consumer group, for committed and commit")
    parser.add_argument("--offset", action="append", default=[], metavar="PARTITION=OFFSET", help="for commit")
    parser.add_argument("topics", nargs="+")
    args = parser.parse_args(argv)
    if (args.action in ("committed", "commit")) != bool(args.group):
        parser.error("committed and commit need --group, and nothing else takes it")
    if (args.action == "commit") != bool(args.offset):
        parser.error("commit needs --offset, and nothing else takes it")
    offsets = {int(partition): int(offset) for partition, _, offset in (item.partition("=") for item in args.offset)}
    admin = TopicAdmin(KafkaConnection.from_env())
    for topic in args.topics:
        if args.action == "commit":
            admin.commit(topic, args.group, offsets)
            log.info("%s: %s starts at %s", topic, args.group, offsets)
        elif args.action == "count":
            log.info("%s=%d", topic, admin.count(topic))
        elif args.action == "committed":
            for partition, offset in admin.committed(topic, args.group).items():
                log.info("%s[%d]=%s", topic, partition, offset)
        else:
            log.info("%s: %s", topic, "created" if admin.create(topic) else "exists")
    return 0


if __name__ == "__main__":
    sys.exit(main())
