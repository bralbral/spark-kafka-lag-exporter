"""Boot an isolated copy of the Docker demo and assert its end-to-end behavior."""

import argparse
import base64
import json
import os
import subprocess
import time
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]


def fetch(url, *, headers=None):
    with urlopen(Request(url, headers=headers or {}), timeout=5) as response:
        return json.load(response)


def wait_for(check, seconds=360):
    deadline = time.monotonic() + seconds
    while True:
        try:
            check()
        except (AssertionError, OSError) as exc:
            if time.monotonic() >= deadline:
                raise RuntimeError(f"timed out: {exc}") from exc
            time.sleep(3)
        else:
            return


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--no-build", action="store_true", help="use the existing EXPORTER_IMAGE")
    args = parser.parse_args()
    project = f"spark-lag-ci-{uuid4().hex[:10]}"
    command = [
        "docker",
        "compose",
        "-p",
        project,
        "-f",
        "compose.yml",
        "-f",
        "compose.demo.yml",
        "--profile",
        "monitoring",
    ]
    user, password = "admin", "spark-lag-smoke-local"
    env = {
        **os.environ,
        "EXPORTER_BIND": "127.0.0.1",
        "EXPORTER_PORT": "0",
        "PROMETHEUS_PORT": "0",
        "GRAFANA_PORT": "0",
        "GRAFANA_USER": user,
        "GRAFANA_PASSWORD": password,
    }
    token = base64.b64encode(f"{user}:{password}".encode()).decode()
    headers = {"Authorization": f"Basic {token}"}

    def compose(*parts, capture=False, check=True, timeout=60):
        return subprocess.run(
            [*command, *parts],
            cwd=ROOT,
            env=env,
            capture_output=capture,
            text=True,
            check=check,
            timeout=timeout,
        )

    def service_url(service, port):
        host = compose("port", service, port, capture=True).stdout.strip()
        return f"http://{host}"

    catalog = json.loads((ROOT / "demo" / "pipelines.json").read_text())
    expected = {f"{pipeline['name']}.raw": pipeline["partitions"] for pipeline in catalog}
    try:
        compose("up", "-d", "--no-build" if args.no_build else "--build", timeout=600)
        exporter = service_url("exporter", "9469")
        prometheus = service_url("prometheus", "9090")
        grafana = service_url("grafana", "3000")

        def promql(base, query, *, auth=None):
            result = fetch(f"{base}/api/v1/query?{urlencode({'query': query})}", headers=auth)
            assert result["status"] == "success", result
            return result["data"]["result"]

        def verify_metrics():
            with urlopen(f"{exporter}/metrics", timeout=5) as response:
                assert b"spark_kafka_topic_lag{" in response.read(), "lag missing from exporter"
            healthy = promql(prometheus, "spark_kafka_source_up == 1")
            assert {row["metric"]["topic"] for row in healthy} == set(expected), healthy
            partitions = promql(prometheus, "count by (topic) (spark_kafka_partition_lag)")
            assert {r["metric"]["topic"]: int(r["value"][1]) for r in partitions} == expected
            topics = promql(prometheus, "spark_kafka_topic_lag")
            assert {row["metric"]["topic"] for row in topics} == set(expected), topics
            assert any(float(row["value"][1]) > 0 for row in topics), topics

        wait_for(verify_metrics)
        for pipeline in catalog:
            name = pipeline["name"]
            response = compose(
                "exec",
                "-T",
                "kafka",
                "/opt/kafka/bin/kafka-console-consumer.sh",
                "--bootstrap-server",
                "kafka:9092",
                "--consumer.config",
                "/demo/client.properties",
                "--topic",
                f"{name}.enriched",
                "--from-beginning",
                "--max-messages",
                "1",
                "--timeout-ms",
                "15000",
                capture=True,
                timeout=30,
            )
            record = json.loads(response.stdout)
            assert record["source_topic"] == f"{name}.raw", record
            assert record["kind"] == name.upper(), record
            assert isinstance(record["amount"], (int, float)), record

        def verify_grafana():
            dashboard = fetch(f"{grafana}/api/dashboards/uid/spark-kafka-lag", headers=headers)
            assert dashboard["meta"]["provisioned"] is True, dashboard["meta"]
            assert dashboard["dashboard"]["uid"] == "spark-kafka-lag"
            proxy = f"{grafana}/api/datasources/proxy/uid/spark-lag-prometheus"
            rows = promql(proxy, "spark_kafka_topic_lag", auth=headers)
            assert {row["metric"]["topic"] for row in rows} == set(expected), rows

        wait_for(verify_grafana, seconds=90)
        print(
            f"Smoke passed: {len(expected)} Kafka SASL pipelines, {sum(expected.values())} "
            "partitions, Prometheus scrape and Grafana provisioning."
        )
    except Exception:  # noqa: BLE001 - capture stack logs for any smoke failure, then re-raise
        compose("logs", "--no-color", "--tail", "50", check=False)
        raise
    finally:
        compose("down", "-v", "--remove-orphans", check=False)


if __name__ == "__main__":
    main()
