from time import monotonic
from typing import cast

from confluent_kafka import IsolationLevel, TopicCollection, TopicPartition
from confluent_kafka.admin import (  # type: ignore[attr-defined]
    AdminClient,
    ListOffsetsResultInfo,
    OffsetSpec,
    TopicDescription,
)

from .config import KafkaConfig, SourceConfig


def make_admin(config: KafkaConfig) -> AdminClient:
    brokers = config.bootstrap_servers
    options: dict[str, str | int | float | bool] = {
        "bootstrap.servers": brokers if isinstance(brokers, str) else ",".join(brokers),
        "security.protocol": config.security_protocol,
        "allow.auto.create.topics": False,
        "client.id": "spark-kafka-lag",
    }
    if config.sasl_mechanism and config.sasl_username and config.sasl_password:
        options.update(
            {
                "sasl.mechanisms": config.sasl_mechanism,
                "sasl.username": config.sasl_username,
                "sasl.password": config.sasl_password,
            }
        )
    if config.ssl_ca_location:
        options["ssl.ca.location"] = config.ssl_ca_location
    return AdminClient(options)


def latest_offsets(admin: AdminClient, source: SourceConfig, timeout: float) -> dict[int, int]:
    deadline = monotonic() + timeout

    def remaining() -> float:
        seconds = deadline - monotonic()
        if seconds <= 0:
            raise TimeoutError("Kafka offset lookup timed out")
        return seconds

    topic = source.topic
    descriptions = admin.describe_topics(TopicCollection([topic]), request_timeout=remaining())
    description = cast(TopicDescription, descriptions[topic].result(timeout=remaining()))
    partitions = {info.id for info in description.partitions}
    if source.partitions is not None:
        absent = set(source.partitions) - partitions
        if absent:
            raise RuntimeError(f"configured partitions not found in Kafka: {sorted(absent)}")
        partitions = set(source.partitions)
    if not partitions:
        raise RuntimeError("Kafka returned no partitions")

    latest: OffsetSpec = OffsetSpec.latest()  # type: ignore[no-untyped-call]
    requests = {TopicPartition(topic, partition): latest for partition in partitions}
    futures = admin.list_offsets(
        requests,
        isolation_level=IsolationLevel[source.isolation_level.upper()],
        request_timeout=remaining(),
    )
    offsets = {
        tp.partition: cast(ListOffsetsResultInfo, future.result(timeout=remaining())).offset
        for tp, future in futures.items()
    }
    if offsets.keys() != partitions or any(offset < 0 for offset in offsets.values()):
        raise RuntimeError("Kafka did not return a valid end offset for every requested partition")
    return offsets
