from concurrent.futures import Future

import pytest
from pydantic import ValidationError

from spark_kafka_lag import exporter
from spark_kafka_lag.config import Config, SourceConfig


@pytest.mark.parametrize("interval", [0, -1, float("inf"), 86401])
def test_reject_invalid_poll_interval(interval):
    with pytest.raises(ValidationError, match="poll_interval_seconds"):
        SourceConfig(
            kafka="dev", topic="orders", checkpoint="/state", poll_interval_seconds=interval
        )


def test_sources_are_scheduled_independently_without_overlapping_polls(monkeypatch):
    config = Config.model_validate(
        {
            "exporter": {"poll_interval_seconds": 10},
            "kafka_clusters": {"dev": {"bootstrap_servers": "localhost:9092"}},
            "sources": {
                "default": {"kafka": "dev", "topic": "orders", "checkpoint": "/state"},
                "fast": {
                    "kafka": "dev",
                    "topic": "orders",
                    "checkpoint": "/state",
                    "poll_interval_seconds": 4,
                },
                "busy": {
                    "kafka": "dev",
                    "topic": "orders",
                    "checkpoint": "/state",
                    "poll_interval_seconds": 3,
                },
            },
        }
    )
    now = 0
    calls = []
    busy = Future()

    class Clock:
        def is_set(self):
            return now >= 19

        def wait(self, seconds):
            nonlocal now
            now += seconds
            if now >= 8 and not busy.done():
                busy.set_result(None)

    class Pool:
        def __init__(self, **kwargs):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def submit(self, _function, source, *_):
            calls.append((source, now))
            if source == "busy" and now == 0:
                return busy
            future = Future()
            future.set_result(None)
            return future

    monkeypatch.setattr(exporter, "monotonic", lambda: now)
    monkeypatch.setattr(exporter, "ThreadPoolExecutor", Pool)
    exporter.run_polls(config, dict.fromkeys(config.sources), {"dev": None}, None, Clock())
    assert [t for name, t in calls if name == "default"] == [0, 10]
    assert [t for name, t in calls if name == "fast"] == [0, 4, 8, 12, 16]
    assert [t for name, t in calls if name == "busy"] == [0, 9, 12, 15, 18]
