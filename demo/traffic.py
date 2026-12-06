"""Create demo topics and generate sample records (only for the local Compose lab)."""

import argparse
import json
import os
import random
import signal
import time
from pathlib import Path
from uuid import uuid4

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

PIPELINES = json.loads(Path(__file__).with_name("pipelines.json").read_text())


def kafka_config():
    return {
        "bootstrap.servers": os.environ["DEMO_KAFKA_BOOTSTRAP"],
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanism": "PLAIN",
        "sasl.username": os.environ["DEMO_KAFKA_USERNAME"],
        "sasl.password": os.environ["DEMO_KAFKA_PASSWORD"],
    }


def initialize():
    os.chown("/checkpoints", 185, 0)  # Spark runs as UID 185; exporter reads as UID 65532.
    os.chmod("/checkpoints", 0o755)
    admin = AdminClient(kafka_config())
    deadline = time.monotonic() + 60
    while True:
        try:
            admin.list_topics(timeout=3)
        except KafkaException:
            if time.monotonic() >= deadline:
                raise
            time.sleep(1)
        else:
            break
    topics = [
        NewTopic(f"{item['name']}.{suffix}", item["partitions"], 1)
        for item in PIPELINES
        for suffix in ("raw", "enriched")
    ]
    for future in admin.create_topics(topics, request_timeout=15).values():
        try:
            future.result(timeout=16)
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    print("Demo topics and checkpoint volume ready", flush=True)


def produce():
    producer = Producer({**kafka_config(), "message.timeout.ms": 10000})
    stopped = False
    random_values = random.Random(1234)  # no cryptographic randomness needed

    def stop(_signal, _frame):
        nonlocal stopped
        stopped = True

    def delivered(error, _message):
        if error is not None:
            print(f"Kafka delivery failed: {error}", flush=True)

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    print("Generating demo traffic; stop the generator to let Spark catch up", flush=True)
    while not stopped:
        start = time.monotonic()
        for item in PIPELINES:
            for i in range(item["events_per_second"]):
                name = item["name"]
                event_id = uuid4().hex
                payload = {
                    "id": event_id,
                    "kind": name,
                    "amount_cents": random_values.randint(1, 100_000),
                    "created_at_ms": int(time.time() * 1000),
                }
                # Keep most traffic balanced, with a hot partition on the clicks pipeline.
                partition = i % item["partitions"]
                if name == "clicks" and i >= item["partitions"] and random_values.random() < 0.35:
                    partition = 0
                producer.produce(
                    f"{name}.raw",
                    key=event_id,
                    value=json.dumps(payload),
                    partition=partition,
                    on_delivery=delivered,
                )
                producer.poll(0)
        producer.poll(max(0, 1 - (time.monotonic() - start)))
        # poll() may return early after a delivery callback; preserve the target batch rate.
        time.sleep(max(0, 1 - (time.monotonic() - start)))
    producer.flush(timeout=5)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("init", "produce"))
    if parser.parse_args().action == "init":
        initialize()
    else:
        produce()
