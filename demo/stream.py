"""Spark Structured Streaming demo: <name>.raw -> <name>.enriched on one Kafka broker."""

import json
import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PIPELINES = json.loads(Path(__file__).with_name("pipelines.json").read_text())
SCHEMA = "id STRING, kind STRING, amount_cents LONG, created_at_ms LONG"


def kafka_options():
    # JSON string escaping also quotes/escapes JAAS string literals for the demo credentials.
    username = json.dumps(os.environ["DEMO_KAFKA_USERNAME"])
    password = json.dumps(os.environ["DEMO_KAFKA_PASSWORD"])
    return {
        "kafka.bootstrap.servers": os.environ["DEMO_KAFKA_BOOTSTRAP"],
        "kafka.security.protocol": "SASL_PLAINTEXT",
        "kafka.sasl.mechanism": "PLAIN",
        "kafka.sasl.jaas.config": (
            "org.apache.kafka.common.security.plain.PlainLoginModule required "
            f"username={username} password={password};"
        ),
    }


def main():
    spark = SparkSession.builder.appName("spark-kafka-lag-demo").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    options = kafka_options()
    try:
        for item in PIPELINES:
            name = item["name"]
            records = (
                spark.readStream.format("kafka")
                .options(**options)
                .option("subscribe", f"{name}.raw")
                .option("startingOffsets", "earliest")
                .option("maxOffsetsPerTrigger", item["max_offsets_per_trigger"])
                .load()
            )
            events = records.select(
                "key",
                "topic",
                "partition",
                "offset",
                F.from_json(F.col("value").cast("string"), SCHEMA).alias("event"),
            )
            enriched = events.where(F.col("event.id").isNotNull()).select(
                F.col("key"),
                F.to_json(
                    F.struct(
                        F.col("event.id").alias("id"),
                        F.upper(F.col("event.kind")).alias("kind"),
                        (F.col("event.amount_cents") / 100).alias("amount"),
                        F.col("event.created_at_ms").alias("created_at_ms"),
                        F.col("topic").alias("source_topic"),
                        F.col("partition").alias("source_partition"),
                        F.col("offset").alias("source_offset"),
                    )
                ).alias("value"),
            )
            (
                enriched.writeStream.format("kafka")
                .options(**options)
                .option("topic", f"{name}.enriched")
                .option("checkpointLocation", f"/checkpoints/{name}")
                .queryName(name)
                .trigger(processingTime="5 seconds")
                .start()
            )
        spark.streams.awaitAnyTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
