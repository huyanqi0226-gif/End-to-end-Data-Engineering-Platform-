"""
Kafka utilities for the REST API.
Handles consuming latest messages and publishing readings.
"""

import json
import os
import time

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = "sensor-events"


def get_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=3,
    )


def get_latest_reading(sensor_type: str) -> dict | None:
    """Fetch the latest reading for a given sensor type from Kafka."""
    consumer = None
    try:
        consumer = KafkaConsumer(
            TOPIC_NAME,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            key_deserializer=lambda k: k.decode("utf-8") if k else None,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            consumer_timeout_ms=10000,
        )

        latest = None
        latest_ts = 0
        # Scan messages until we've seen all or timeout
        for _ in range(3):
            records = consumer.poll(timeout_ms=3000, max_records=500)
            if not records:
                break
            for msgs in records.values():
                for msg in msgs:
                    if msg.key == sensor_type:
                        ts = msg.value.get("timestamp", 0)
                        if ts > latest_ts:
                            latest_ts = ts
                            latest = msg.value
        return latest
    except Exception:
        return None
    finally:
        if consumer:
            consumer.close()


def publish_reading(data: dict) -> bool:
    """Publish a reading to the Kafka topic. Returns True on success."""
    try:
        producer = get_producer()
        key = data.get("sensor", "unknown")
        future = producer.send(TOPIC_NAME, key=key, value=data)
        future.get(timeout=10)
        producer.flush(timeout=10)
        producer.close(timeout=5)
        return True
    except KafkaError:
        return False
    except Exception:
        return False
