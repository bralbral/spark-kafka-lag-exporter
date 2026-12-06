# Spark Kafka Lag Exporter

A Prometheus exporter for finding **which Kafka offsets Spark Structured Streaming has reached** and **how far it is behind** on each input topic.

A regular Kafka consumer lag tool compares the end of a partition with the offset committed by a consumer group in Kafka. Spark Structured Streaming's Kafka source tracks its progress in its own checkpoint instead. This exporter reads that checkpoint and queries Kafka for the current end offset of each partition. It does not consume messages, join a consumer group, commit offsets, or modify the checkpoint. No changes to the Spark application are required.

## How offsets and lag are measured

Kafka offsets belong to **partitions**, not to topics as a whole. For each configured input topic, the exporter:

1. Finds the latest completed micro-batch `N` in `<checkpointLocation>/commits/`.
2. Reads Spark's **next offset to read** for each partition from `<checkpointLocation>/offsets/N`. A newer offset file without a matching commit is ignored: its batch may still be running.
3. Queries Kafka for the partition's **end offset** using `ListOffsets` with `latest`. Both values describe the next position, so there is no off-by-one adjustment:

   ```text
   partition lag = Kafka end offset − Spark checkpoint offset
   ```

For example, if Spark's checkpoint says `120` and Kafka reports `150`, the partition lag is `30`. The topic lag is the sum across all monitored partitions, and is only reported when each partition has a known lag.

Lag is a distance in offsets, not an exact count of readable records. Compaction, retention, transactions, and control records can leave gaps. The exporter does not check the start of the Kafka log, so the lag can include offsets that have already expired. The checkpoint and Kafka are read separately, not as an atomic snapshot. If Spark uses `kafka.isolation.level=read_committed`, set `isolation_level: read_committed` in the exporter as well.

The exporter supports regular micro-batch checkpoints with the Spark **`v1`** offsets format ([OffsetSeqLog](https://raw.githubusercontent.com/apache/spark/v3.5.8/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/OffsetSeqLog.scala), [CommitLog](https://raw.githubusercontent.com/apache/spark/v3.5.8/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/CommitLog.scala)). Continuous Processing, `asyncProgressTrackingEnabled`, and other offset log formats are not supported. A checkpoint cannot tell the exporter whether a topic has been deleted and recreated under the same name.

## Quick start: Kafka → Spark → Kafka demo

Requires Docker Compose v2.24 or later. You do not need an existing Kafka cluster, Spark installation, or `config.yml` to run the demo:

```bash
docker compose -p spark-lag-demo -f compose.yml -f compose.demo.yml \
  --profile monitoring up -d --build
```

On the first run, Docker downloads the images and Spark downloads its Kafka connector from Maven Central. The generator writes JSON records, and Spark 3.5.8 transforms them and writes the results back to the **same broker**. Spark writes a real checkpoint for each query; the exporter mounts the checkpoint volume read-only.

| Input topic | Output topic | Partitions |
| --- | --- | ---: |
| `orders.raw` | `orders.enriched` | 3 |
| `payments.raw` | `payments.enriched` | 4 |
| `clicks.raw` | `clicks.enriched` | 6 |

- **Grafana:** [Spark · Kafka Lag](http://localhost:3000/d/spark-kafka-lag). Default local credentials: `admin` / `admin`. Set `GRAFANA_USER` and `GRAFANA_PASSWORD` before the first run to change them.
- **Prometheus:** <http://localhost:9090/query>. **Exporter:** <http://localhost:9469/metrics>. Lag appears after the first completed micro-batch.
- All Kafka clients use `SASL_PLAINTEXT` with the `PLAIN` mechanism and demo credentials `demo` / `demo-password`. The broker port is not published to the host. The plaintext connection and shared credentials are for local testing only.

The `payments` and `clicks` queries are intentionally rate-limited so lag is visible. Stop `spark` to watch lag grow, or stop `generator` to let Spark catch up. Use `start spark generator` with the same Compose project and files to resume.

To inspect transformed records:

```bash
docker compose -p spark-lag-demo -f compose.yml -f compose.demo.yml exec kafka \
  /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
  --consumer.config /demo/client.properties --topic orders.enriched \
  --from-beginning --max-messages 3 --timeout-ms 15000
```

To stop the demo:

```bash
docker compose -p spark-lag-demo -f compose.yml -f compose.demo.yml \
  --profile monitoring down
```

Add `-v` only if you want to delete the demo Kafka data, Spark checkpoints, and monitoring history.

## Run with an existing Kafka cluster and Spark application

Copy [`config.example.yml`](config.example.yml) and set the broker addresses, input topics, and corresponding Spark `checkpointLocation` paths:

```bash
cp -n config.example.yml config.yml
mkdir -p checkpoints
docker compose run --build --rm exporter --check-config
docker compose up -d --build
curl -fsS http://localhost:9469/metrics
```

The base [`compose.yml`](compose.yml) does not start Kafka or Spark. Add `--profile monitoring` to `docker compose up` if you also want Prometheus and Grafana. In that profile, Prometheus scrapes `exporter:9469` on the Compose network and stores its history in the `prometheus_data` volume. Grafana auto-loads the dashboard and data source. If you already run Prometheus, use the scrape job from [`prometheus.example.yml`](prometheus.example.yml) with an exporter address that it can reach.

### Configuration

Each entry under `sources` describes one input topic for one Spark query. A single exporter can monitor multiple queries and Kafka clusters:

```yaml
exporter:
  poll_interval_seconds: 15

kafka_clusters:
  production:
    bootstrap_servers: [kafka-1.example.net:9092, kafka-2.example.net:9092]
    security_protocol: SASL_PLAINTEXT
    sasl_mechanism: SCRAM-SHA-512
    sasl_username: "${PROD_KAFKA_USERNAME}"
    sasl_password: "${PROD_KAFKA_PASSWORD}"

sources:
  orders:
    kafka: production
    topic: orders.raw
    checkpoint: s3a://spark-checkpoints/prod/orders
    consumer_group: spark-orders
    poll_interval_seconds: 5
    labels:
      team: data
```

- **Kafka connection:** `bootstrap_servers` accepts one or more broker addresses. Supported protocols are `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, and `SASL_SSL`. SASL supports `PLAIN`, `SCRAM-SHA-256`, and `SCRAM-SHA-512`. Prefer `SASL_SSL` for production because `SASL_PLAINTEXT` does not encrypt traffic. The exporter needs Kafka `Describe` permission on the input topics, not consumer group access. Mount a custom CA if needed and use its container path in `ssl_ca_location`.
- **Checkpoint:** point to the **root** of `checkpointLocation`, not `offsets/`. Use an absolute local path, a path relative to the exporter YAML, `file:///...`, `s3://bucket/prefix`, or `s3a://bucket/prefix`. For S3, the exporter uses boto3's standard AWS credential chain and needs `s3:ListBucket` for the `commits/` prefix and `s3:GetObject` for `offsets/*`. For a compatible service such as MinIO, set `s3.endpoint_url` and, if needed, `s3.addressing_style: path`.
- **Source and partitions:** `source_index` is the zero-based position of the Kafka source in `offsets/N`, excluding the version and metadata lines. If one Spark source reads multiple topics, add a separate exporter entry per topic, with the same `source_index`. By default, all partitions of the configured topic are monitored, including newly added partitions. Set `partitions: [0, 1]` only if Spark uses an explicit partition assignment and you want to monitor that subset.
- **Labels:** `source`, `kafka_cluster`, and `topic` come from the config. `consumer_group` is a Prometheus label only and defaults to the source name; a matching Kafka group is not required. Use `labels` for extra dimensions such as `team` or `environment`.
- **Polling:** `exporter.poll_interval_seconds` defaults to `15`. Override it with `sources.<name>.poll_interval_seconds` (range: `0.1`–`86400` seconds). The first poll is queued at startup. If a poll is still queued or running when the next one is due, that tick is skipped. `max_workers` limits concurrent polls. Prometheus `scrape_interval` is separate: it controls how often Prometheus collects the latest snapshot, not how often the exporter talks to Kafka.

### Docker paths, networking, and credentials

- Compose mounts `config.yml` and the checkpoints directory **read-only**. `checkpoint: ./checkpoints/orders` resolves to `/config/checkpoints/orders` in the container. If the real checkpoint lives at `/data/spark/orders` on the host, set `CHECKPOINTS_DIR=/data/spark` in `.env`. The container runs as UID/GID `65532`; it needs read access to offset files and permission to traverse the checkpoint directories. S3-backed checkpoints do not require local checkpoint files.
- `localhost` inside the container refers to the container itself. For Kafka on the host, `host.docker.internal:9092` works only if Kafka listens on an interface reachable from Docker and its `advertised.listeners` also return reachable addresses. For Kafka in another Docker stack, join its network or use a published listener.
- Copy [`exporter.env.example`](exporter.env.example) to `exporter.env` for SASL or AWS credentials. Compose passes these variables to the exporter. `${ENV_VAR}` in the exporter YAML is expanded after parsing; a missing variable is a startup error. Keep secrets out of Git and restrict access to the env file (`chmod 600 exporter.env`).
- Ports bind to `127.0.0.1` on the host by default. Change the host ports with `EXPORTER_PORT`, `PROMETHEUS_PORT`, and `GRAFANA_PORT`; keep the container exporter on `0.0.0.0:9469`. For a remote Prometheus, use `EXPORTER_BIND` to select a host interface and restrict access with the network or a proxy: `/metrics` has no built-in authentication.
- After changing the config or `exporter.env`, run `docker compose up -d --force-recreate exporter`. This also picks up config files that an editor replaced rather than modifying in place.

### Run without Docker

Requires Python 3.11 or later and a configured `config.yml`:

```bash
python3 -m venv .venv
.venv/bin/pip install .
.venv/bin/spark-kafka-lag --config config.yml
```

## Prometheus metrics and Grafana

| Metric | Meaning |
| --- | --- |
| `spark_kafka_end_offset` | Kafka end offset by partition |
| `spark_kafka_checkpoint_offset` | Spark's next offset to read by partition, from the completed batch |
| `spark_kafka_partition_lag` | Difference between the two offsets; includes the `partition` label |
| `spark_kafka_topic_lag` | Sum of lag across all monitored partitions, when all values are known |
| `spark_kafka_checkpoint_batch_id` | Latest completed Spark micro-batch ID |
| `spark_kafka_source_up` | `1` if the last poll read Kafka and the checkpoint, `0` if it failed or no result is available yet |
| `spark_kafka_last_success_timestamp_seconds` | Unix timestamp of the last successful poll, if any |
| `spark_kafka_partitions_without_checkpoint` | Number of partitions without a Spark checkpoint offset |
| `spark_kafka_partitions_checkpoint_ahead` | Number of partitions where the Spark offset is greater than the Kafka end offset |

An unknown lag is **not** reported as zero. If there is no completed batch or a poll fails, the exporter omits lag for that source and reports `spark_kafka_source_up=0`. If only some partition offsets are missing or inconsistent, it reports lag for the known partitions but omits the topic total. A partition that is caught up reports `0`.

```promql
spark_kafka_checkpoint_offset{topic="orders.raw", partition="0"}
spark_kafka_end_offset{topic="orders.raw", partition="0"}
spark_kafka_partition_lag{topic="orders.raw"}
spark_kafka_topic_lag{kafka_cluster="production"}
spark_kafka_source_up == 0
```

Also monitor `up{job="spark-kafka-lag"}` to tell whether Prometheus can reach the exporter itself.

### Grafana dashboard

The [Spark · Kafka Lag dashboard](grafana/dashboards/spark-kafka-lag.json) includes multi-select filters for Kafka cluster, group label, topic, and Spark source. It shows the top 12 lagging sources, lag history, a sortable table of all selected sources, and a chart for the most delayed partitions.

![Grafana dashboard from the Docker Compose demo showing Kafka lag by topic and partition for orders, payments, and clicks](docs/images/grafana-dashboard.png)

To import it into another Grafana instance, use a Prometheus data source with UID `spark-lag-prometheus` or replace that UID in the JSON. To change the provisioned dashboard, edit [`grafana/build_dashboard.py`](grafana/build_dashboard.py) and run `python3 grafana/build_dashboard.py`.

## Development and tests

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev]'
pre-commit install
pre-commit run --all-files
python -m pytest -q --cov
```

The hooks check Ruff lint and formatting, strict mypy for the exporter, and JSON, YAML, TOML, and XML syntax. The pre-push hook runs the unit tests with an 85% coverage minimum. Activate the development environment before using Git so the hooks can find the tools.

```bash
python3 tests/smoke_demo.py
```

The smoke test starts an isolated Compose project on temporary local ports. It checks Spark reads and writes over Kafka SASL, lag across three topics and 13 partitions, the Prometheus scrape, and Grafana provisioning. It cleans up its own containers and volumes without stopping a running demo.

## GitHub Actions and Docker Hub

The [CI workflow](.github/workflows/ci.yml) runs checks and tests on Python 3.11–3.13, builds a `linux/amd64` image, and smoke-tests it with the full Compose stack. It publishes the **same tested image** without rebuilding, and never publishes from pull requests.

To enable publishing, create a Docker Hub repository and a token with write access. In **GitHub → Settings → Secrets and variables → Actions**, set:

| Type | Name | Value |
| --- | --- | --- |
| Variable | `DOCKERHUB_IMAGE` | Image repository without a tag, e.g. `myorg/spark-kafka-lag` |
| Variable | `DOCKERHUB_USERNAME` | Docker Hub login used to push the image |
| Secret | `DOCKERHUB_TOKEN` | Docker Hub access token with write permission |

Pushes to the default branch publish `:edge`. A stable Git tag such as `v0.1.0` publishes `:0.1.0` and `:latest`. These builds also publish a `:sha-<full-commit-sha>` tag. Pre-releases do not update `:latest`. Without `DOCKERHUB_IMAGE`, CI still builds and tests the image but does not publish it.

To use a published image with your existing `config.yml`:

```bash
export EXPORTER_IMAGE=myorg/spark-kafka-lag:0.1.0
docker compose pull exporter
docker compose up -d --no-build
```
