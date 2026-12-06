from concurrent.futures import Future
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from confluent_kafka import TopicPartition

from spark_kafka_lag import kafka
from spark_kafka_lag.config import KafkaConfig, SourceConfig


def test_admin_client_is_read_only_and_supports_sasl_ssl(monkeypatch):
    create = Mock()
    monkeypatch.setattr(kafka, "AdminClient", create)
    kafka.make_admin(
        KafkaConfig(
            bootstrap_servers=["one:9092", "two:9092"],
            security_protocol="SASL_SSL",
            sasl_mechanism="SCRAM-SHA-512",
            sasl_username="user",
            sasl_password="test-value",
            ssl_ca_location="/ca.pem",
        )
    )
    create.assert_called_once_with(
        {
            "bootstrap.servers": "one:9092,two:9092",
            "security.protocol": "SASL_SSL",
            "allow.auto.create.topics": False,
            "client.id": "spark-kafka-lag",
            "sasl.mechanisms": "SCRAM-SHA-512",
            "sasl.username": "user",
            "sasl.password": "test-value",
            "ssl.ca.location": "/ca.pem",
        }
    )


def test_admin_uses_no_consumer_group_or_sasl_for_plaintext(monkeypatch):
    create = Mock()
    monkeypatch.setattr(kafka, "AdminClient", create)
    kafka.make_admin(KafkaConfig(bootstrap_servers="localhost:9092"))
    assert set(create.call_args.args[0]) == {
        "bootstrap.servers",
        "security.protocol",
        "allow.auto.create.topics",
        "client.id",
    }


def future_with(value):
    future = Future()
    future.set_result(value)
    return future


@pytest.mark.parametrize("offset", [None, -1])
def test_invalid_kafka_offsets_fail_poll(offset):
    admin = Mock()
    admin.describe_topics.return_value = {
        "orders": future_with(SimpleNamespace(partitions=[SimpleNamespace(id=0)]))
    }
    admin.list_offsets.return_value = (
        {}
        if offset is None
        else {TopicPartition("orders", 0): future_with(SimpleNamespace(offset=offset))}
    )
    source = SourceConfig(kafka="dev", topic="orders", checkpoint="/state")
    with pytest.raises(RuntimeError, match="valid end offset for every requested partition"):
        kafka.latest_offsets(admin, source, 5)


def test_kafka_requests_use_one_deadline(monkeypatch):
    clock = iter((0.0, 0.0, 1.0, 6.0))
    monkeypatch.setattr(kafka, "monotonic", lambda: next(clock))
    admin = Mock()
    admin.describe_topics.return_value = {
        "orders": future_with(SimpleNamespace(partitions=[SimpleNamespace(id=0)]))
    }
    source = SourceConfig(kafka="dev", topic="orders", checkpoint="/state")
    with pytest.raises(TimeoutError, match="Kafka offset lookup timed out"):
        kafka.latest_offsets(admin, source, 5)
    assert admin.describe_topics.call_args.kwargs["request_timeout"] == 5.0
    admin.list_offsets.assert_not_called()
