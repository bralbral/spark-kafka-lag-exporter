"""Regenerate the provisioned dashboard: python3 grafana/build_dashboard.py."""

import json
from pathlib import Path

DS = {"type": "prometheus", "uid": "spark-lag-prometheus"}
FILTERS = [
    ("kafka_cluster", "Kafka cluster"),
    ("consumer_group", "Consumer group"),
    ("topic", "Topic"),
    ("source", "Spark source"),
]
KEY = "kafka_cluster, consumer_group, topic, source"
SERIES = "{{kafka_cluster}} / {{topic}} / {{consumer_group}} ({{source}})"


def selector(filters=FILTERS):
    # Let the Prometheus datasource escape regexes in PromQL string literals (e.g. orders.raw).
    return "{" + ",".join(f'{name}=~"${{{name}}}"' for name, _ in filters) + "}"


def metric(name, *, at_end=False, by=KEY):
    at = " @ end()" if at_end else ""
    return f"max by ({by}) (spark_kafka_{name}{selector()}{at})"


def query(expr, ref="A", *, legend=SERIES, instant=True, format="time_series"):
    return {
        "datasource": DS,
        "editorMode": "code",
        "refId": ref,
        "expr": expr,
        "legendFormat": legend,
        "instant": instant,
        "range": not instant,
        "format": format,
    }


def panel(id, title, kind, grid, targets, **options):
    return {
        "id": id,
        "title": title,
        "type": kind,
        "datasource": DS,
        "gridPos": dict(zip(("x", "y", "w", "h"), grid, strict=True)),
        "targets": targets,
        **options,
    }


def field(unit="short", thresholds=None, **custom):
    defaults = {"unit": unit, "decimals": 0, "noValue": "—", "custom": custom}
    if thresholds:
        defaults["thresholds"] = {
            "mode": "absolute",
            "steps": [{"color": color, "value": value} for value, color in thresholds],
        }
        defaults["color"] = {"mode": "thresholds"}
    return {"defaults": defaults, "overrides": []}


def variables():
    result = []
    for index, (name, label) in enumerate(FILTERS):
        filters = selector(FILTERS[:index]) if index else ""
        definition = f"label_values(spark_kafka_source_up{filters}, {name})"
        result.append(
            {
                "name": name,
                "label": label,
                "type": "query",
                "datasource": DS,
                "query": {"query": definition, "refId": f"var-{name}"},
                "definition": definition,
                "multi": True,
                "includeAll": True,
                "allValue": ".*",
                "current": {"text": "All", "value": "$__all"},
                "refresh": 1,
                "sort": 1,
            }
        )
    return result


def dashboard():
    up = metric("source_up")
    lag = metric("topic_lag")
    partitions = metric("partition_lag", by=KEY + ", partition")
    top_partitions = metric("partition_lag", at_end=True, by=KEY + ", partition")
    panels = [
        panel(
            9,
            "Exporter up",
            "stat",
            (0, 0, 4, 4),
            [query('min(up{job="spark-kafka-lag"})', legend="")],
            description="Whether Prometheus can scrape the exporter. 0 means the scrape failed; a dash means there is no data.",
            fieldConfig=field(thresholds=[(None, "red"), (1, "green")]),
            options={
                "colorMode": "value",
                "graphMode": "none",
                "textMode": "value",
                "reduceOptions": {"calcs": ["lastNotNull"], "values": False},
            },
        )
    ]
    for index, (title, expr, hint) in enumerate(
        [
            (
                "Sources",
                f"count({up}) or vector(0)",
                "Number of monitored sources matching the filters.",
            ),
            (
                "Poll failures",
                f"count({up} == 0) or vector(0)",
                "Sources where the last Kafka or checkpoint poll failed.",
            ),
            (
                "Unknown topic lag",
                f"count({up} unless on ({KEY}) {lag}) or vector(0)",
                "Sources without a topic total because the poll failed or some partition lags are unknown.",
            ),
            (
                "Total known lag",
                f"sum({lag})",
                "Sum across sources with complete lag data. This excludes sources with unknown topic lag.",
            ),
        ]
    ):
        thresholds = (
            [(None, "green"), (1, "red")]
            if index == 1
            else [(None, "green"), (1, "orange")]
            if index == 2
            else [(None, "blue")]
        )
        panels.append(
            panel(
                1 + index,
                title,
                "stat",
                (4 + index * 5, 0, 5, 4),
                [query(expr, legend="")],
                description=hint,
                fieldConfig=field(thresholds=thresholds),
                options={
                    "colorMode": "value",
                    "graphMode": "none",
                    "textMode": "value",
                    "reduceOptions": {"calcs": ["lastNotNull"], "values": False},
                },
            )
        )

    panels.append(
        panel(
            5,
            "Top 12 sources by current lag",
            "bargauge",
            (0, 4, 10, 12),
            [query(f"sort_desc(topk(12, {lag}))")],
            fieldConfig=field(thresholds=[(None, "green"), (1000, "orange"), (10000, "red")]),
            options={
                "orientation": "horizontal",
                "displayMode": "gradient",
                "showUnfilled": True,
                "text": {"titleSize": 16, "valueSize": 24},
                "reduceOptions": {"calcs": ["lastNotNull"], "values": False},
            },
        )
    )
    panels.append(
        panel(
            6,
            "Topic lag over time · top 8 at range end",
            "timeseries",
            (10, 4, 14, 12),
            [
                query(
                    f"{lag} and on ({KEY}) topk(8, {metric('topic_lag', at_end=True)})",
                    instant=False,
                )
            ],
            fieldConfig=field(lineWidth=2, fillOpacity=12, showPoints="never", spanNulls=False),
            options={
                "legend": {"displayMode": "table", "placement": "bottom", "calcs": ["lastNotNull"]},
                "tooltip": {"mode": "multi", "sort": "desc"},
            },
        )
    )

    table_fields = [
        ("kafka_cluster", "Kafka cluster"),
        ("topic", "Topic"),
        ("consumer_group", "Consumer group"),
        ("source", "Spark source"),
        ("Value #B", "Lag"),
        ("Value #A", "Poll status"),
        ("Value #C", "Missing offsets"),
        ("Value #D", "Checkpoint ahead"),
        ("Value #E", "Poll age (s)"),
    ]
    table_config = field(unit="none")  # Keep exact counts in the table; charts use compact units.
    table_config["overrides"] = [
        {
            "matcher": {"id": "byName", "options": "Poll status"},
            "properties": [
                {
                    "id": "mappings",
                    "value": [
                        {
                            "type": "value",
                            "options": {
                                "0": {"text": "Failed", "color": "red"},
                                "1": {"text": "OK", "color": "green"},
                            },
                        }
                    ],
                },
                {"id": "custom.cellOptions", "value": {"type": "color-text"}},
            ],
        }
    ]
    panels.append(
        panel(
            7,
            "All selected sources",
            "table",
            (0, 16, 24, 11),
            [
                query(expr, ref, format="table")
                for ref, expr in (
                    ("A", up),
                    ("B", lag),
                    ("C", metric("partitions_without_checkpoint")),
                    ("D", metric("partitions_checkpoint_ahead")),
                    ("E", f"time() - {metric('last_success_timestamp_seconds')}"),
                )
            ],
            description=(
                "A dash means lag is unknown, not zero. Poll age is the time since the last successful poll. "
                "Use the column headers to sort or filter the table."
            ),
            transformations=[
                {"id": "merge", "options": {}},
                {
                    "id": "organize",
                    "options": {
                        "excludeByName": {"Time": True},
                        "indexByName": {name: i for i, (name, _) in enumerate(table_fields)},
                        "renameByName": dict(table_fields),
                    },
                },
            ],
            fieldConfig=table_config,
            options={
                "showHeader": True,
                "enablePagination": True,
                "cellHeight": "sm",
                "sortBy": [{"displayName": "Lag", "desc": True}],
            },
        )
    )
    panels[-1]["fieldConfig"]["defaults"]["custom"] = {"filterable": True}
    panels.append(
        panel(
            8,
            "Partition lag over time · top 24 at range end",
            "timeseries",
            (0, 27, 24, 12),
            [
                query(
                    f"{partitions} and on ({KEY}, partition) topk(24, {top_partitions})",
                    legend=SERIES + " / p{{partition}}",
                    instant=False,
                )
            ],
            description="Filter by topic or Spark source to focus on its partitions.",
            fieldConfig=field(lineWidth=2, showPoints="never", spanNulls=False),
            options={
                "legend": {"displayMode": "table", "placement": "bottom", "calcs": ["lastNotNull"]},
                "tooltip": {"mode": "multi", "sort": "desc"},
            },
        )
    )
    return {
        "uid": "spark-kafka-lag",
        "title": "Spark · Kafka Lag",
        "schemaVersion": 39,
        "version": 2,
        "editable": True,
        "refresh": "10s",
        "tags": ["spark", "kafka", "lag"],
        "description": "Kafka end offset minus the Spark offset from the latest completed micro-batch.",
        "time": {"from": "now-30m", "to": "now"},
        "templating": {"list": variables()},
        "panels": panels,
    }


if __name__ == "__main__":
    path = Path(__file__).with_name("dashboards") / "spark-kafka-lag.json"
    path.parent.mkdir(exist_ok=True)
    path.write_text(json.dumps(dashboard(), ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
