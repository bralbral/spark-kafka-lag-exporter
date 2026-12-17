import json
import re
from collections.abc import Iterable
from contextlib import closing
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING, Protocol
from urllib.parse import unquote, urlsplit

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError

from .config import S3Config, SourceConfig

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

BATCH_NAME = re.compile(r"0|[1-9][0-9]{0,18}")
PARTITION_NAME = re.compile(r"0|[1-9][0-9]{0,9}")
MAX_LONG = 2**63 - 1


class CheckpointError(RuntimeError):
    pass


class Checkpoint(Protocol):
    def latest_commit(self) -> int | None: ...
    def read_offsets(self, batch_id: int) -> str: ...


def latest_batch(names: Iterable[str]) -> int | None:
    return max((int(name) for name in names if BATCH_NAME.fullmatch(name)), default=None)


@dataclass
class LocalCheckpoint:
    path: Path

    def latest_commit(self) -> int | None:
        return latest_batch(
            file.name for file in (self.path / "commits").iterdir() if file.is_file()
        )

    def read_offsets(self, batch_id: int) -> str:
        return (self.path / "offsets" / str(batch_id)).read_text(encoding="utf-8")


@dataclass
class S3Checkpoint:
    bucket: str
    prefix: str
    options: S3Config
    timeout: float

    @cached_property
    def client(self) -> "S3Client":
        return boto3.Session(profile_name=self.options.profile_name).client(
            "s3",
            endpoint_url=self.options.endpoint_url,
            region_name=self.options.region_name,
            config=BotoConfig(
                connect_timeout=self.timeout,
                read_timeout=self.timeout,
                retries={"mode": "standard", "total_max_attempts": 2},
                s3={"addressing_style": self.options.addressing_style},
            ),
        )

    def key(self, path: str) -> str:
        return f"{self.prefix}/{path}" if self.prefix else path

    def latest_commit(self) -> int | None:
        prefix = self.key("commits/")
        pages = self.client.get_paginator("list_objects_v2").paginate(
            Bucket=self.bucket, Prefix=prefix, Delimiter="/"
        )
        return latest_batch(
            obj["Key"][len(prefix) :] for page in pages for obj in page.get("Contents", ())
        )

    def read_offsets(self, batch_id: int) -> str:
        key = self.key(f"offsets/{batch_id}")
        try:
            response = self.client.get_object(Bucket=self.bucket, Key=key)
        except ClientError as exc:
            if exc.response["Error"]["Code"] in {"NoSuchKey", "404", "NotFound"}:
                raise FileNotFoundError(key) from exc
            raise
        with closing(response["Body"]) as body:
            return body.read().decode("utf-8")


def make_checkpoint(source: SourceConfig, config_dir: Path, timeout: float) -> Checkpoint:
    location = source.checkpoint
    if "://" in location:
        uri = urlsplit(location)
        if uri.scheme in {"s3", "s3a"}:
            return S3Checkpoint(
                uri.netloc, unquote(uri.path).strip("/"), source.s3 or S3Config(), timeout
            )
        location = unquote(uri.path)
    return LocalCheckpoint(config_dir / Path(location).expanduser())


def parse_offsets(text: str, topic: str, source_index: int | None = None) -> dict[int, int]:
    # Split on actual log delimiters, not on Unicode characters allowed inside JSON strings.
    version, *lines = text.split("\n")
    if version.strip() != "v1":
        raise CheckpointError("unsupported Spark offsets format; expected v1")
    entries = lines[1:]  # skip the metadata line
    candidates: Iterable[tuple[int, str]]
    if source_index is None:
        candidates = enumerate(entries)
    elif source_index >= len(entries) or entries[source_index].strip() in {"", "-"}:
        raise CheckpointError(f"no offset entry at source_index={source_index}")
    else:
        candidates = [(source_index, entries[source_index])]

    offsets = None
    for index, line in candidates:
        if line.strip() in {"", "-"}:
            continue
        try:
            entry = json.loads(line)
        except ValueError as exc:
            raise CheckpointError(f"invalid offset JSON at source_index={index}") from exc
        if not isinstance(entry, dict) or not isinstance(entry.get(topic), dict):
            continue
        if offsets is not None:
            raise CheckpointError(
                f"topic {topic!r} matches multiple Spark sources; set source_index"
            )
        offsets = entry[topic]

    if offsets is None:
        location = (
            f" at source_index={source_index}" if source_index is not None else " in checkpoint"
        )
        raise CheckpointError(f"no Kafka offsets for topic {topic!r}{location}")
    result = {}
    for partition, offset in offsets.items():
        if (
            not PARTITION_NAME.fullmatch(partition)
            or int(partition) > 2**31 - 1
            or type(offset) is not int
            or not 0 <= offset <= MAX_LONG
        ):
            raise CheckpointError(f"invalid partition or offset for Kafka topic {topic!r}")
        result[int(partition)] = offset
    return result


def read_committed_offsets(
    checkpoint: Checkpoint, topic: str, source_index: int | None = None
) -> tuple[int, dict[int, int]]:
    for _ in range(2):
        try:
            batch_id = checkpoint.latest_commit()
        except FileNotFoundError:
            batch_id = None
        if batch_id is None:
            raise CheckpointError("no completed batch in checkpoint/commits")
        try:
            text = checkpoint.read_offsets(batch_id)
        except FileNotFoundError:
            # Spark may have rotated the log between listing commits and reading offsets.
            continue
        return batch_id, parse_offsets(text, topic, source_index)
    raise CheckpointError(f"missing checkpoint/offsets/{batch_id} for the latest commit")
