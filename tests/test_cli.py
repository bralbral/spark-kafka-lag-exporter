import sys
from unittest.mock import Mock

from spark_kafka_lag import __main__ as cli

CONFIG = """
kafka_clusters:
  dev:
    bootstrap_servers: localhost:9092
sources:
  orders:
    kafka: dev
    checkpoint: ./checkpoints/orders
    topic: orders.raw
"""


def test_config_check_does_not_connect(tmp_path, monkeypatch):
    config = tmp_path / "config.yml"
    config.write_text(CONFIG)
    monkeypatch.setattr(sys, "argv", ["spark-kafka-lag", "--config", str(config), "--check-config"])
    admin = Mock(side_effect=AssertionError("--check-config must not connect to Kafka"))
    monkeypatch.setattr(cli, "make_admin", admin)
    assert cli.main() == 0
    admin.assert_not_called()


def test_invalid_config_reports_error_without_dumping_values(tmp_path, monkeypatch, caplog):
    config = tmp_path / "config.yml"
    config.write_text(CONFIG + "bad_yaml: [secret-in-config")
    monkeypatch.setattr(sys, "argv", ["spark-kafka-lag", "--config", str(config), "--check-config"])
    assert cli.main() == 2
    assert "invalid YAML at line" in caplog.text
    assert "secret-in-config" not in caplog.text


def test_server_shuts_down_when_signalled(tmp_path, monkeypatch):
    config = tmp_path / "config.yml"
    config.write_text(CONFIG)
    monkeypatch.setattr(sys, "argv", ["spark-kafka-lag", "--config", str(config)])
    server, thread = Mock(), Mock()
    monkeypatch.setattr(cli, "start_http_server", Mock(return_value=(server, thread)))
    monkeypatch.setattr(cli, "make_admin", Mock())
    signals = {}
    monkeypatch.setattr(cli.signal, "signal", signals.__setitem__)

    def poll(config, checkpoints, admins, collector, stop):
        assert not stop.is_set()
        signals[cli.signal.SIGTERM](cli.signal.SIGTERM, None)
        assert stop.is_set()
        assert checkpoints["orders"].path == tmp_path / "checkpoints" / "orders"
        assert "dev" in admins

    monkeypatch.setattr(cli, "run_polls", poll)
    assert cli.main() == 0
    server.shutdown.assert_called_once_with()
    server.server_close.assert_called_once_with()
    thread.join.assert_called_once_with()


def test_server_bind_failure_returns_error(tmp_path, monkeypatch, caplog):
    config = tmp_path / "config.yml"
    config.write_text(CONFIG)
    monkeypatch.setattr(sys, "argv", ["spark-kafka-lag", "--config", str(config)])
    monkeypatch.setattr(cli, "make_admin", Mock())
    monkeypatch.setattr(cli, "start_http_server", Mock(side_effect=OSError("port busy")))
    assert cli.main() == 2
    assert "Cannot start exporter: port busy" in caplog.text
