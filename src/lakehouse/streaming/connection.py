"""How a client reaches Kafka: the keys of Secret ``lakehouse-streaming``, read from the environment."""

import os
from collections.abc import Mapping
from typing import Self

from pydantic import BaseModel, ConfigDict, Field, SecretStr

# Environment variable -> key of Secret lakehouse-streaming (docs/contracts.md).
SECRET_ENV = {
    "KAFKA_BOOTSTRAP_SERVERS": "bootstrap-servers",
    "KAFKA_SECURITY_PROTOCOL": "security-protocol",
    "KAFKA_SASL_MECHANISM": "sasl-mechanism",
    "KAFKA_USERNAME": "username",
    "KAFKA_PASSWORD": "password",
    "SCHEMA_REGISTRY_URL": "registry-url",
}

# The Kafka SQL connector jar relocates the Kafka client, login modules included.
_SCRAM_MODULE = "org.apache.flink.kafka.shaded.org.apache.kafka.common.security.scram.ScramLoginModule"


# The value types librdkafka accepts; dict is invariant, so clients want exactly this type.
type ClientConfig = dict[str, str | int | float | bool]


class KafkaConnection(BaseModel):
    """Broker address and credentials; without a user name the connection is unauthenticated."""

    model_config = ConfigDict(frozen=True)

    bootstrap_servers: str = Field(alias="KAFKA_BOOTSTRAP_SERVERS", min_length=1)
    security_protocol: str = Field(default="PLAINTEXT", alias="KAFKA_SECURITY_PROTOCOL")
    sasl_mechanism: str | None = Field(default=None, alias="KAFKA_SASL_MECHANISM", pattern=r"^SCRAM-SHA-(256|512)$")
    username: str | None = Field(default=None, alias="KAFKA_USERNAME")
    password: SecretStr | None = Field(default=None, alias="KAFKA_PASSWORD")

    @classmethod
    def from_env(cls, environ: Mapping[str, str] = os.environ, bootstrap_servers: str | None = None) -> Self:
        """Read and validate the environment.

        Args:
            environ: Environment variables.
            bootstrap_servers: Overrides the broker address.

        Returns:
            The connection.
        """
        override = {"KAFKA_BOOTSTRAP_SERVERS": bootstrap_servers} if bootstrap_servers else {}
        return cls.model_validate({**environ, **override})

    def client_config(self) -> ClientConfig:
        """Settings for ``confluent_kafka`` clients."""
        config: ClientConfig = {
            "bootstrap.servers": self.bootstrap_servers,
            "security.protocol": self.security_protocol,
        }
        if self.sasl_mechanism and self.username and self.password:
            config |= {
                "sasl.mechanism": self.sasl_mechanism,
                "sasl.username": self.username,
                "sasl.password": self.password.get_secret_value(),
            }
        return config

    def flink_options(self) -> dict[str, str]:
        """Table options for Flink's Kafka SQL connector."""
        options = {
            "properties.bootstrap.servers": self.bootstrap_servers,
            "properties.security.protocol": self.security_protocol,
        }
        if self.sasl_mechanism and self.username and self.password:
            login = (
                f'{_SCRAM_MODULE} required username="{self.username}" password="{self.password.get_secret_value()}";'
            )
            options |= {"properties.sasl.mechanism": self.sasl_mechanism, "properties.sasl.jaas.config": login}
        return options
