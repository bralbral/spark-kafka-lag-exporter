import json
import runpy
from pathlib import Path

from spark_kafka_lag.config import load_config

ROOT = Path(__file__).resolve().parents[1]


def test_demo_monitors_all_input_topics_from_pipeline_catalog(monkeypatch):
    monkeypatch.setenv("DEMO_KAFKA_BOOTSTRAP", "kafka:9092")
    monkeypatch.setenv("DEMO_KAFKA_USERNAME", "demo")
    monkeypatch.setenv("DEMO_KAFKA_PASSWORD", "demo-password")
    config = load_config(ROOT / "demo" / "exporter.yml")
    pipelines = json.loads((ROOT / "demo" / "pipelines.json").read_text())
    assert set(config.sources) == {pipeline["name"] for pipeline in pipelines}
    for name, source in config.sources.items():
        assert source.topic == f"{name}.raw"
        assert source.checkpoint == f"./checkpoints/{name}"
        assert source.partitions is None
        assert source.kafka is None
        assert (
            config.kafka_clusters[config.cluster_for(source)].security_protocol == "SASL_PLAINTEXT"
        )


def test_provisioned_dashboard_matches_generator():
    build = runpy.run_path(str(ROOT / "grafana" / "build_dashboard.py"))
    provisioned = ROOT / "grafana" / "dashboards" / "spark-kafka-lag.json"
    assert json.loads(provisioned.read_text(encoding="utf-8")) == build["dashboard"]()
