#!/usr/bin/env python3
"""
Kafka consumer for AeroSense sensor-events topic.
Consumes messages and prints summary statistics.
"""

import json
import os
import signal
import sys
from collections import defaultdict

from kafka import KafkaConsumer

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = "sensor-events"

running = True


def signal_handler(sig, frame):
    global running
    running = False
    print("\nShutting down consumer...")


signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)


def main():
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="exam-consumer-group",
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    stats = defaultdict(lambda: {"count": 0, "sum": 0.0, "min": float("inf"), "max": float("-inf"), "anomalies": 0})

    print(f"Consuming from {TOPIC_NAME}...")

    try:
        for msg in consumer:
            if not running:
                break

            data = msg.value
            sensor = data.get("sensor", "unknown")
            value = data.get("value", 0)
            anomaly = data.get("anomaly", False)

            s = stats[sensor]
            s["count"] += 1
            s["sum"] += value
            s["min"] = min(s["min"], value)
            s["max"] = max(s["max"], value)
            if anomaly:
                s["anomalies"] += 1

            print(
                f"[{sensor}] partition={msg.partition} offset={msg.offset} "
                f"value={value}{' ANOMALY' if anomaly else ''}"
            )

    except KeyboardInterrupt:
        pass
    finally:
        print("\n--- Consumer Statistics ---")
        for sensor, s in stats.items():
            if s["count"] > 0:
                avg = s["sum"] / s["count"]
                print(f"{sensor}: count={s['count']} avg={avg:.2f} "
                      f"min={s['min']:.2f} max={s['max']:.2f} "
                      f"anomalies={s['anomalies']} ({s['anomalies']/s['count']*100:.1f}%)")
        consumer.close()
        print("Consumer closed.")


if __name__ == "__main__":
    main()
