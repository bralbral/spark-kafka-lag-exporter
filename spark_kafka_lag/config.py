import os
import re
from pathlib import Path
from typing import Annotated, Literal, Self
from urllib.parse import urlsplit

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

BASE_LABELS = ("source", "kafka_cluster", "topic")
RESERVED_LABELS = {*BASE_LABELS, "partition", "job", "instance"}
ENV_VAR = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
LABEL_NAME = re.compile(r"[a-zA-Z_][a-zA-Z0-9_]*")
TOPIC_NAME = re.compile(r"[a-zA-Z0-9._-]{1,249}")
Text = Annotated[str, Field(min_length=1)]
Partition = Annotated[int, Field(ge=0, le=2**31 - 1)]
PollInterval = Annotated[float, Field(ge=0.1, le=86400)]


class Settings(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", hide_input_in_errors=True)


class ExporterConfig(Settings):
    listen_host: Text = "0.0.0.0"
    listen_port: int = Field(default=9469, ge=1, le=65535)
    poll_interval_seconds: PollInterval = 15
    kafka_timeout_seconds: float = Field(default=5, gt=0, le=300)
    s3_timeout_seconds: float = Field(default=5, gt=0, le=300)
    max_workers: int = Field(default=8, ge=1, le=256)


class KafkaConfig(Settings):
    bootstrap_servers: Text | list[Text]
    security_protocol: Literal["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"] = "PLAINTEXT"
    sasl_mechanism: Literal["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"] | None = None
    sasl_username: Text | None = None
    sasl_password: Text | None = Field(default=None, repr=False)
    ssl_ca_location: Text | None = None

    @field_validator("bootstrap_servers")
    @classmethod
    def validate_brokers(cls, value: str | list[str]) -> str:
        brokers = value.split(",") if isinstance(value, str) else value
        if not brokers or any(not host.strip() or "," in host for host in brokers):
            raise ValueError("bootstrap_servers must contain one or more broker addresses")
        return ",".join(host.strip() for host in brokers)

    @model_validator(mode="after")
    def validate_security(self) -> Self:
        sasl = (self.sasl_mechanism, self.sasl_username, self.sasl_password)
        if self.security_protocol.startswith("SASL_") and not all(sasl):
            raise ValueError("SASL requires sasl_mechanism, sasl_username and sasl_password")
        if not self.security_protocol.startswith("SASL_") and any(sasl):
            raise ValueError("SASL options require SASL_PLAINTEXT or SASL_SSL")
        if self.ssl_ca_location and self.security_protocol not in ("SSL", "SASL_SSL"):
            raise ValueError("ssl_ca_location requires SSL or SASL_SSL")
        return self


class S3Config(Settings):
    endpoint_url: Text | None = None
    region_name: Text | None = None
    profile_name: Text | None = None
    addressing_style: Literal["auto", "virtual", "path"] = "auto"

    @field_validator("endpoint_url")
    @classmethod
    def validate_endpoint(cls, value: str | None) -> str | None:
        if value is not None:
            uri = urlsplit(value)
            if uri.scheme not in {"http", "https"} or not uri.hostname or uri.username:
                raise ValueError("endpoint_url must be an HTTP(S) URL without credentials")
        return value


class SourceConfig(Settings):
    kafka: Text | None = None
    topic: Text
    checkpoint: Text
    source_index: int | None = Field(default=None, ge=0)
    poll_interval_seconds: PollInterval | None = None
    partitions: Annotated[list[Partition], Field(min_length=1)] | None = None
    isolation_level: Literal["read_uncommitted", "read_committed"] = "read_uncommitted"
    labels: dict[str, str] = Field(default_factory=dict)
    s3: S3Config | None = None

    @field_validator("topic")
    @classmethod
    def validate_topic(cls, value: str) -> str:
        if not TOPIC_NAME.fullmatch(value) or value in {".", ".."}:
            raise ValueError("invalid Kafka topic name")
        return value

    @field_validator("partitions")
    @classmethod
    def validate_partitions(cls, value: list[int] | None) -> list[int] | None:
        if value is not None and len(value) != len(set(value)):
            raise ValueError("duplicate partition IDs")
        return value

    @field_validator("labels")
    @classmethod
    def validate_labels(cls, value: dict[str, str]) -> dict[str, str]:
        for name in value:
            if name in RESERVED_LABELS or name.startswith("__") or not LABEL_NAME.fullmatch(name):
                raise ValueError(f"invalid or reserved Prometheus label name {name!r}")
        return value

    @model_validator(mode="after")
    def validate_checkpoint(self) -> Self:
        is_s3 = False
        if "://" in self.checkpoint:
            uri = urlsplit(self.checkpoint)
            if uri.fragment or uri.query:
                raise ValueError("checkpoint URI cannot contain a query or fragment")
            if uri.scheme in {"s3", "s3a"}:
                if not uri.netloc or uri.username is not None or ":" in uri.netloc:
                    raise ValueError("use s3://bucket/prefix or s3a://bucket/prefix")
                is_s3 = True
            elif uri.scheme != "file" or uri.netloc not in {"", "localhost"} or not uri.path:
                raise ValueError("checkpoint must be a local path or a file://, s3://, s3a:// URI")
        if self.s3 is not None and not is_s3:
            raise ValueError("s3 options require an s3:// or s3a:// checkpoint")
        return self


class Config(Settings):
    exporter: ExporterConfig = Field(default_factory=ExporterConfig)
    kafka_clusters: dict[Text, KafkaConfig] = Field(min_length=1)
    sources: dict[Text, SourceConfig] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_cluster_references(self) -> Self:
        for name, source in self.sources.items():
            if source.kafka is None and len(self.kafka_clusters) > 1:
                raise ValueError(
                    f"source {name!r} must set kafka when multiple clusters are configured"
                )
            cluster = self.cluster_for(source)
            if cluster not in self.kafka_clusters:
                raise ValueError(f"source {name!r} refers to unknown Kafka cluster {cluster!r}")
        return self

    def cluster_for(self, source: SourceConfig) -> str:
        return source.kafka if source.kafka is not None else next(iter(self.kafka_clusters))


def expand_env(value: object) -> object:
    if isinstance(value, str):

        def replace(match: re.Match[str]) -> str:
            name = match[1]
            if name not in os.environ:
                raise ValueError(f"environment variable {name} is not set")
            return os.environ[name]

        return ENV_VAR.sub(replace, value)
    if isinstance(value, dict):
        return {key: expand_env(child) for key, child in value.items()}
    if isinstance(value, list):
        return [expand_env(child) for child in value]
    return value


def load_config(path: Path) -> Config:
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        mark = getattr(exc, "problem_mark", None)
        location = f" at line {mark.line + 1}, column {mark.column + 1}" if mark else ""
        raise ValueError(f"invalid YAML{location}") from None
    return Config.model_validate(expand_env(data))
