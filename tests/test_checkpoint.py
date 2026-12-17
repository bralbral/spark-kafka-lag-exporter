import io
from pathlib import Path
from unittest.mock import Mock

import boto3
import pytest
from botocore.exceptions import ClientError
from botocore.response import StreamingBody
from botocore.stub import Stubber

from spark_kafka_lag.checkpoint import (
    CheckpointError,
    LocalCheckpoint,
    S3Checkpoint,
    make_checkpoint,
    parse_offsets,
    read_committed_offsets,
)
from spark_kafka_lag.config import S3Config, SourceConfig


def test_latest_completed_batch_not_latest_offsets(tmp_path: Path):
    commits = tmp_path / "commits"
    offsets = tmp_path / "offsets"
    commits.mkdir()
    offsets.mkdir()
    for name in ("2", "10", ".999.crc", "999.tmp", "_temporary", "00100"):
        (commits / name).write_text("v1\n{}")
    (commits / "1000").mkdir()
    (offsets / "10").write_text('v1\n{}\n-\n{"orders":{"0":4,"2":0},"other":{"0":5}}')
    (offsets / "11").write_text('v1\n{}\n-\n{"orders":{"0":900,"2":0}}')
    assert read_committed_offsets(LocalCheckpoint(tmp_path), "orders") == (10, {0: 4, 2: 0})


def test_missing_commit_or_matching_offsets(tmp_path):
    checkpoint = LocalCheckpoint(tmp_path)
    with pytest.raises(CheckpointError, match="no completed batch"):
        read_committed_offsets(checkpoint, "x", 0)
    (tmp_path / "commits").mkdir()
    (tmp_path / "commits" / "12").touch()
    with pytest.raises(CheckpointError, match="offsets/12"):
        read_committed_offsets(checkpoint, "x", 0)


def test_retry_when_spark_rotates_log():
    class RotatingCheckpoint:
        batches = iter([3, 12])

        def latest_commit(self):
            return next(self.batches)

        def read_offsets(self, batch_id):
            if batch_id == 3:
                raise FileNotFoundError
            return 'v1\n\n{"orders":{"0":4}}'

    assert read_committed_offsets(RotatingCheckpoint(), "orders", 0) == (12, {0: 4})


@pytest.mark.parametrize(
    "text, index, error",
    [
        ('v2\n{}\n{"orders":{"0":4}}', 0, "expected v1"),
        ("v1\n{}\n-", 0, "no offset entry"),
        ('v1\n{}\n{"orders":{"0":4}}', 1, "no offset entry"),
        ("v1\n{}\n{", 0, "invalid offset JSON"),
        ('v1\n{}\n1\n{"orders":{"0":4}}', 0, "no Kafka offsets"),
        ('v1\n{}\n{"other":{"0":4}}', 0, "no Kafka offsets"),
        ('v1\n{}\n{"orders":{"0":-1}}', 0, "invalid partition or offset"),
        ('v1\n{}\n{"orders":{"0":true}}', 0, "invalid partition or offset"),
        ('v1\n{}\n{"orders":{"-2":4}}', 0, "invalid partition or offset"),
        ('v1\n{}\n{"orders":{"0":9223372036854775808}}', 0, "invalid partition or offset"),
    ],
)
def test_reject_invalid_source_offsets(text, index, error):
    with pytest.raises(CheckpointError, match=error):
        parse_offsets(text, "orders", index)


def test_auto_select_topic_ignores_other_offsets():
    text = 'v1\n{}\n{"logOffset":8}\n{"payments":{"0":22}}\n{"orders":{"0":4}}\n'
    assert parse_offsets(text, "orders") == {0: 4}
    with pytest.raises(CheckpointError, match="no Kafka offsets for topic 'unknown' in checkpoint"):
        parse_offsets(text, "unknown")


def test_duplicate_topic_requires_explicit_source_index():
    text = 'v1\n{}\n{"orders":{"0":4}}\n{"orders":{"0":9}}'
    with pytest.raises(CheckpointError, match="matches multiple Spark sources; set source_index"):
        parse_offsets(text, "orders")
    assert parse_offsets(text, "orders", 0) == {0: 4}
    assert parse_offsets(text, "orders", 1) == {0: 9}


def test_paginated_s3_checkpoint_from_s3a_uri(tmp_path):
    source = SourceConfig(kafka="dev", topic="orders", checkpoint="s3a://state/prod/orders/")
    checkpoint = make_checkpoint(source, tmp_path, 5)
    assert isinstance(checkpoint, S3Checkpoint)
    checkpoint.client = boto3.client(
        "s3", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test"
    )
    raw = b'v1\n{}\n{"orders":{"0":22}}'
    list_args = {"Bucket": "state", "Prefix": "prod/orders/commits/", "Delimiter": "/"}
    with Stubber(checkpoint.client) as stub:
        stub.add_response(
            "list_objects_v2",
            {
                "Contents": [{"Key": "prod/orders/commits/10"}],
                "IsTruncated": True,
                "NextContinuationToken": "next",
            },
            list_args,
        )
        stub.add_response(
            "list_objects_v2",
            {
                "Contents": [
                    {"Key": "prod/orders/commits/9"},
                    {"Key": "prod/orders/commits/.999.crc"},
                ],
                "IsTruncated": False,
            },
            {**list_args, "ContinuationToken": "next"},
        )
        stub.add_response(
            "get_object",
            {"Body": StreamingBody(io.BytesIO(raw), len(raw))},
            {
                "Bucket": "state",
                "Key": "prod/orders/offsets/10",
            },
        )
        assert read_committed_offsets(checkpoint, source.topic, source.source_index) == (
            10,
            {0: 22},
        )
        stub.assert_no_pending_responses()


def test_s3_missing_object():
    checkpoint = S3Checkpoint("state", "", S3Config(), 5)
    checkpoint.client = boto3.client(
        "s3", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test"
    )
    with Stubber(checkpoint.client) as stub:
        stub.add_client_error(
            "get_object",
            service_error_code="NoSuchKey",
            expected_params={
                "Bucket": "state",
                "Key": "offsets/10",
            },
        )
        with pytest.raises(FileNotFoundError):
            checkpoint.read_offsets(10)
        stub.add_client_error(
            "get_object",
            service_error_code="AccessDenied",
            expected_params={"Bucket": "state", "Key": "offsets/10"},
        )
        with pytest.raises(ClientError, match="AccessDenied"):
            checkpoint.read_offsets(10)


def test_s3_client_uses_profile_endpoint_and_timeouts(monkeypatch):
    session = Mock()
    monkeypatch.setattr(boto3, "Session", session)
    options = S3Config(
        profile_name="test-profile",
        endpoint_url="https://minio.example.net",
        region_name="eu-central-1",
        addressing_style="path",
    )
    checkpoint = S3Checkpoint("state", "orders", options, 3)
    assert checkpoint.client is checkpoint.client
    session.assert_called_once_with(profile_name="test-profile")
    client_call = session.return_value.client.call_args
    assert client_call.args == ("s3",)
    assert client_call.kwargs["endpoint_url"] == options.endpoint_url
    assert client_call.kwargs["region_name"] == "eu-central-1"
    boto_cfg = client_call.kwargs["config"]
    assert boto_cfg.connect_timeout == boto_cfg.read_timeout == 3
    assert boto_cfg.s3 == {"addressing_style": "path"}
