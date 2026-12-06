import logging
from collections.abc import Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from threading import Event, Lock
from time import monotonic, time
from typing import Self

from confluent_kafka.admin import AdminClient
from prometheus_client.core import GaugeMetricFamily

from .checkpoint import Checkpoint, read_committed_offsets
from .config import BASE_LABELS, Config, SourceConfig
from .kafka import latest_offsets

LOG = logging.getLogger(__name__)


@dataclass(frozen=True)
class PartitionOffsets:
    partition: int
    end: int
    checkpoint: int | None

    @property
    def lag(self) -> int | None:
        if self.checkpoint is None or self.checkpoint > self.end:
            return None
        return self.end - self.checkpoint


@dataclass(frozen=True)
class Snapshot:
    batch_id: int
    partitions: tuple[PartitionOffsets, ...]

    @classmethod
    def from_offsets(cls, batch_id: int, committed: dict[int, int], end: dict[int, int]) -> Self:
        return cls(
            batch_id, tuple(PartitionOffsets(p, end[p], committed.get(p)) for p in sorted(end))
        )


@dataclass(frozen=True)
class SourceState:
    snapshot: Snapshot | None = None
    last_success: float | None = None


class LagCollector:
    def __init__(self, sources: dict[str, SourceConfig]) -> None:
        extra = sorted({label for source in sources.values() for label in source.labels})
        self.label_names = [*BASE_LABELS, *extra]
        self.labels = {
            name: [
                name,
                source.kafka,
                source.consumer_group or name,
                source.topic,
                *(source.labels.get(label, "") for label in extra),
            ]
            for name, source in sources.items()
        }
        self.states = {name: SourceState() for name in sources}
        self.lock = Lock()

    def update(self, name: str, snapshot: Snapshot | None) -> None:
        with self.lock:
            last_success = time() if snapshot is not None else self.states[name].last_success
            self.states[name] = SourceState(snapshot, last_success)

    def collect(self) -> Iterator[GaugeMetricFamily]:
        def gauge(suffix: str, doc: str, per_partition: bool = False) -> GaugeMetricFamily:
            label_names = [*self.label_names, "partition"] if per_partition else self.label_names
            return GaugeMetricFamily(f"spark_kafka_{suffix}", doc, labels=label_names)

        up = gauge("source_up", "Whether the last poll read the checkpoint and Kafka successfully.")
        success = gauge("last_success_timestamp_seconds", "Unix timestamp of last successful poll.")
        batch = gauge("checkpoint_batch_id", "Latest completed Spark micro-batch ID.")
        missing = gauge("partitions_without_checkpoint", "Partitions without a committed offset.")
        ahead = gauge(
            "partitions_checkpoint_ahead", "Partitions with checkpoint offset ahead of Kafka."
        )
        topic_lag = gauge("topic_lag", "Sum of lag across all monitored partitions, if known.")
        end = gauge("end_offset", "Kafka end offset (the next offset), by partition.", True)
        processed = gauge("checkpoint_offset", "Next offset after the completed Spark batch.", True)
        lag = gauge("partition_lag", "Kafka end offset minus Spark checkpoint offset.", True)

        with self.lock:
            states = self.states.copy()
        for name, state in states.items():
            labels = self.labels[name]
            snapshot = state.snapshot
            up.add_metric(labels, int(snapshot is not None))
            if state.last_success is not None:
                success.add_metric(labels, state.last_success)
            if snapshot is None:
                continue
            batch.add_metric(labels, snapshot.batch_id)
            missing_count = ahead_count = total = 0
            for row in snapshot.partitions:
                partition_labels = [*labels, str(row.partition)]
                end.add_metric(partition_labels, row.end)
                if row.checkpoint is None:
                    missing_count += 1
                    continue
                processed.add_metric(partition_labels, row.checkpoint)
                offset_lag = row.lag
                if offset_lag is None:
                    ahead_count += 1
                else:
                    lag.add_metric(partition_labels, offset_lag)
                    total += offset_lag
            missing.add_metric(labels, missing_count)
            ahead.add_metric(labels, ahead_count)
            if missing_count == ahead_count == 0:
                topic_lag.add_metric(labels, total)
        yield from (up, success, batch, missing, ahead, topic_lag, end, processed, lag)


def poll_source(
    name: str,
    source: SourceConfig,
    checkpoint: Checkpoint,
    admin: AdminClient,
    timeout: float,
    collector: LagCollector,
) -> None:
    try:
        batch_id, committed = read_committed_offsets(checkpoint, source.topic, source.source_index)
        end = latest_offsets(admin, source, timeout)
        if source.partitions is None and (absent := committed.keys() - end.keys()):
            raise RuntimeError(f"checkpoint partitions not found in Kafka: {sorted(absent)}")
        snapshot = Snapshot.from_offsets(batch_id, committed, end)
    except Exception as exc:  # noqa: BLE001 - isolate a failed poll from other sources
        collector.update(name, None)
        LOG.warning("%s: poll failed (%s): %s", name, type(exc).__name__, exc)
    else:
        collector.update(name, snapshot)


def run_polls(
    config: Config,
    checkpoints: dict[str, Checkpoint],
    admins: dict[str, AdminClient],
    collector: LagCollector,
    stop: Event,
) -> None:
    settings = config.exporter
    intervals = {
        name: source.poll_interval_seconds or settings.poll_interval_seconds
        for name, source in config.sources.items()
    }
    next_due = dict.fromkeys(config.sources, monotonic())
    futures: dict[str, Future[None]] = {}
    with ThreadPoolExecutor(max_workers=settings.max_workers, thread_name_prefix="poll") as pool:
        try:
            while not stop.is_set():
                now = monotonic()
                for name, source in config.sources.items():
                    if now < next_due[name]:
                        continue
                    next_due[name] = now + intervals[name]
                    previous = futures.get(name)
                    # Skip a tick if this source still has queued or running work.
                    if previous is not None:
                        if not previous.done():
                            continue
                        previous.result()
                    futures[name] = pool.submit(
                        poll_source,
                        name,
                        source,
                        checkpoints[name],
                        admins[source.kafka],
                        settings.kafka_timeout_seconds,
                        collector,
                    )
                stop.wait(max(0, min(next_due.values()) - monotonic()))
        finally:
            for future in futures.values():
                future.cancel()
