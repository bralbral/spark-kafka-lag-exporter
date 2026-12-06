from pathlib import Path

import pytest
from pydantic import ValidationError

from spark_kafka_lag.checkpoint import LocalCheckpoint, make_checkpoint
from spark_kafka_lag.config import Config, KafkaConfig, SourceConfig, load_config


def test_example():
    config = load_config(Path(__file__).parents[1] / "config.example.yml")
    assert config.sources["local_orders"].topic == "orders.raw"
    assert config.kafka_clusters["dev"].security_protocol == "PLAINTEXT"


def test_env_substitution_after_yaml_load(tmp_path, monkeypatch):
    monkeypatch.setenv("PASS", 'foo: bar # "\nour-secret')
    config = tmp_path / "config.yml"
    config.write_text("""
kafka_clusters:
  dev:
    bootstrap_servers: ["host1:9092", "host2:9092"]
    security_protocol: SASL_PLAINTEXT
    sasl_mechanism: PLAIN
    sasl_username: test
    sasl_password: "${PASS}"
sources:
  orders:
    kafka: dev
    topic: orders
    checkpoint: ./state
""")
    loaded = load_config(config)
    assert loaded.kafka_clusters["dev"].sasl_password == 'foo: bar # "\nour-secret'
    assert loaded.kafka_clusters["dev"].bootstrap_servers == "host1:9092,host2:9092"
    assert make_checkpoint(loaded.sources["orders"], tmp_path, 5) == LocalCheckpoint(
        tmp_path / "state"
    )
    monkeypatch.delenv("PASS")
    with pytest.raises(ValueError, match="variable PASS is not set"):
        load_config(config)


def test_unknown_cluster():
    with pytest.raises(ValidationError, match="unknown Kafka cluster"):
        Config.model_validate(
            {
                "kafka_clusters": {"dev": {"bootstrap_servers": "localhost:9092"}},
                "sources": {"s": {"topic": "x", "kafka": "other", "checkpoint": "."}},
            }
        )


@pytest.mark.parametrize(
    "options, error",
    [
        ({"labels": {"partition": "1"}}, "reserved"),
        ({"labels": {"__private": "foo"}}, "reserved"),
        ({"partitions": [0, 0]}, "duplicate"),
        ({"partitions": []}, "at least 1"),
        ({"isolation_level": "committed"}, "isolation_level"),
        ({"checkpoint": "hdfs://nn:8020/checkpoint"}, "checkpoint must be"),
    ],
)
def test_invalid_source(options, error):
    with pytest.raises(ValidationError, match=error):
        SourceConfig.model_validate({"kafka": "dev", "topic": "test", "checkpoint": ".", **options})


def test_incomplete_sasl_reports_missing_settings_not_secret():
    with pytest.raises(ValidationError) as exc:
        KafkaConfig(
            bootstrap_servers="localhost:9092", security_protocol="SASL_SSL", sasl_password="secret"
        )
    assert "SASL requires" in str(exc.value)
    assert "secret" not in str(exc.value)
