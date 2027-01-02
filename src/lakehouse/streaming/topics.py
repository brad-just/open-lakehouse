"""Create or count Kafka topics: ``python -m lakehouse.streaming.topics create|count <topic>...``.

The broker does not create topics on first use, so whoever deploys a stream creates them here.
"""

import argparse
import logging
import sys
from collections.abc import Sequence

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
            partitions = consumer.list_topics(topic, timeout=self._timeout).topics[topic].partitions
            ends = [consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=self._timeout) for p in partitions]
            return sum(int(high) for _, high in ends)
        finally:
            consumer.close()


def main(argv: Sequence[str] | None = None) -> int:
    """Entry point; returns the process exit code."""
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser(prog="topics", description="Create or count Kafka topics.")
    parser.add_argument("action", choices=["create", "count"])
    parser.add_argument("topics", nargs="+")
    args = parser.parse_args(argv)
    admin = TopicAdmin(KafkaConnection.from_env())
    for topic in args.topics:
        if args.action == "count":
            log.info("%s=%d", topic, admin.count(topic))
        else:
            log.info("%s: %s", topic, "created" if admin.create(topic) else "exists")
    return 0


if __name__ == "__main__":
    sys.exit(main())
