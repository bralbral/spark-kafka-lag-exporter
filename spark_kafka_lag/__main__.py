import argparse
import logging
import signal
from pathlib import Path
from threading import Event
from types import FrameType

from confluent_kafka import KafkaException
from prometheus_client import CollectorRegistry, start_http_server

from .checkpoint import make_checkpoint
from .config import load_config
from .exporter import LagCollector, run_polls
from .kafka import make_admin

LOG = logging.getLogger(__name__)


def main() -> int:
    parser = argparse.ArgumentParser(description="Export Spark Structured Streaming Kafka lag.")
    parser.add_argument("--config", type=Path, default=Path("config.yml"))
    parser.add_argument("--check-config", action="store_true", help="validate YAML and exit")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        config = load_config(args.config)
    except (OSError, ValueError) as exc:
        LOG.error("%s: %s", args.config, exc)
        return 2
    if args.check_config:
        LOG.info("Config OK: %d source(s)", len(config.sources))
        return 0

    settings = config.exporter
    used_clusters = {config.cluster_for(source) for source in config.sources.values()}
    try:
        admins = {name: make_admin(config.kafka_clusters[name]) for name in sorted(used_clusters)}
        checkpoints = {
            name: make_checkpoint(source, args.config.resolve().parent, settings.s3_timeout_seconds)
            for name, source in config.sources.items()
        }
        collector = LagCollector(config)
        registry = CollectorRegistry()
        registry.register(collector)
        server, thread = start_http_server(settings.listen_port, settings.listen_host, registry)
    except (KafkaException, OSError, ValueError) as exc:
        LOG.error("Cannot start exporter: %s", exc)
        return 2

    stop = Event()

    def request_stop(_signum: int, _frame: FrameType | None) -> None:
        stop.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    LOG.info(
        "Listening on %s:%d/metrics for %d source(s)",
        settings.listen_host,
        settings.listen_port,
        len(config.sources),
    )
    try:
        run_polls(config, checkpoints, admins, collector, stop)
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
