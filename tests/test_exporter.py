from concurrent.futures import Future
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from confluent_kafka import IsolationLevel, TopicPartition
from prometheus_client import CollectorRegistry, generate_latest

from spark_kafka_lag.config import Config, KafkaConfig, SourceConfig
from spark_kafka_lag.exporter import LagCollector, Snapshot, poll_source
from spark_kafka_lag.kafka import latest_offsets

PREFIX = "spark_kafka_"


def make_source(**options):
    return SourceConfig(kafka="prod", topic="events", checkpoint="/state", **options)


def make_collector(sources):
    return LagCollector(
        Config(
            kafka_clusters={"prod": KafkaConfig(bootstrap_servers="localhost:9092")},
            sources=sources,
        )
    )


def collector_and_registry(**options):
    collector = make_collector({"spark-events": make_source(**options)})
    registry = CollectorRegistry()
    registry.register(collector)
    return collector, registry


def test_exported_metrics_and_reset_on_failed_poll():
    name = "spark-events"
    collector, registry = collector_and_registry(labels={"team": "data"})
    labels = {
        "source": name,
        "kafka_cluster": "prod",
        "topic": "events",
        "team": "data",
    }
    assert registry.get_sample_value(PREFIX + "source_up", labels) == 0
    collector.update(name, Snapshot.from_offsets(13, {0: 90, 1: 5}, {0: 100, 1: 5}))
    assert registry.get_sample_value(PREFIX + "source_up", labels) == 1
    assert registry.get_sample_value(PREFIX + "checkpoint_batch_id", labels) == 13
    assert registry.get_sample_value(PREFIX + "partition_lag", {**labels, "partition": "0"}) == 10
    assert registry.get_sample_value(PREFIX + "partition_lag", {**labels, "partition": "1"}) == 0
    assert registry.get_sample_value(PREFIX + "topic_lag", labels) == 10
    last_ok = registry.get_sample_value(PREFIX + "last_success_timestamp_seconds", labels)
    assert last_ok > 0
    collector.update(name, None)
    assert registry.get_sample_value(PREFIX + "source_up", labels) == 0
    assert registry.get_sample_value(PREFIX + "topic_lag", labels) is None
    assert registry.get_sample_value(PREFIX + "partition_lag", {**labels, "partition": "0"}) is None
    assert registry.get_sample_value(PREFIX + "last_success_timestamp_seconds", labels) == last_ok


def test_incomplete_partitions_are_not_reported_as_zero():
    collector, registry = collector_and_registry()
    collector.update(
        "spark-events", Snapshot.from_offsets(1, {0: 10, 1: 80}, {0: 14, 1: 20, 2: 100})
    )
    labels = {
        "source": "spark-events",
        "kafka_cluster": "prod",
        "topic": "events",
    }
    assert registry.get_sample_value(PREFIX + "partitions_without_checkpoint", labels) == 1
    assert registry.get_sample_value(PREFIX + "partitions_checkpoint_ahead", labels) == 1
    assert registry.get_sample_value(PREFIX + "topic_lag", labels) is None
    assert registry.get_sample_value(PREFIX + "partition_lag", {**labels, "partition": "0"}) == 4
    for partition in ("1", "2"):
        assert (
            registry.get_sample_value(PREFIX + "partition_lag", {**labels, "partition": partition})
            is None
        )
    assert b"spark_kafka_end_offset{" in generate_latest(registry)


def test_one_source_failure_does_not_clear_others():
    source = make_source()
    collector = make_collector({"ok": source, "broken": source})
    collector.update("ok", Snapshot.from_offsets(1, {0: 0}, {0: 4}))
    collector.update("broken", Snapshot.from_offsets(1, {0: 0}, {0: 10}))
    checkpoint = Mock()
    checkpoint.latest_commit.return_value = None
    admin = Mock()
    poll_source("broken", source, checkpoint, admin, 5, collector)
    assert collector.states["ok"].snapshot.partitions[0].lag == 4
    assert collector.states["broken"].snapshot is None
    admin.describe_topics.assert_not_called()


def future_with(value):
    result = Future()
    result.set_result(value)
    return result


def test_fetch_partitions_and_latest_offsets_with_configured_isolation():
    admin = Mock()
    admin.describe_topics.return_value = {
        "events": future_with(SimpleNamespace(partitions=[SimpleNamespace(id=i) for i in (0, 1)]))
    }
    admin.list_offsets.return_value = {
        TopicPartition("events", 1): future_with(SimpleNamespace(offset=42))
    }
    src = make_source(isolation_level="read_committed", partitions=[1])
    assert latest_offsets(admin, src, 5) == {1: 42}
    call = admin.list_offsets.call_args
    assert list(call.args[0]) == [TopicPartition("events", 1)]
    assert call.kwargs["isolation_level"] == IsolationLevel.READ_COMMITTED


def test_configured_partition_must_exist():
    admin = Mock()
    admin.describe_topics.return_value = {"events": future_with(SimpleNamespace(partitions=[]))}
    with pytest.raises(RuntimeError, match="configured partitions not found"):
        latest_offsets(admin, make_source(partitions=[0]), 5)
    admin.list_offsets.assert_not_called()
