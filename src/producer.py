#!/usr/bin/env python3
"""
AeroSense IoT Sensor Producer
Generates realistic sensor events and publishes to Kafka topic sensor-events.
"""

import argparse
import json
import random
import signal
import sys
import time
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import KafkaError

# --- Configuration ---
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME = "sensor-events"

SENSOR_CONFIG = {
    "temperature": {"unit": "C", "min": 15.0, "max": 45.0},
    "humidity": {"unit": "%", "min": 30.0, "max": 95.0},
    "pressure": {"unit": "hPa", "min": 980.0, "max": 1040.0},
}

# Anomaly thresholds (same as Spark pipeline for consistency)
ANOMALY_THRESHOLDS = {
    "temperature": {"max": 35.0},
    "humidity": {"max": 90.0},
    "pressure": {"min": 990.0, "max_threshold": 1030.0},
}

running = True


def signal_handler(sig, frame):
    global running
    running = False
    print("\nShutting down producer...")


signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)


def is_anomaly(sensor_type: str, value: float) -> bool:
    thresholds = ANOMALY_THRESHOLDS.get(sensor_type, {})
    if sensor_type == "pressure":
        return value < thresholds["min"] or value > thresholds["max_threshold"]
    elif "max" in thresholds:
        return value > thresholds["max"]
    return False


def generate_value(sensor_type: str, anomaly_forced: bool = False) -> float:
    cfg = SENSOR_CONFIG[sensor_type]
    if anomaly_forced:
        if sensor_type == "pressure":
            if random.random() < 0.5:
                return round(random.uniform(950.0, 989.99), 2)
            else:
                return round(random.uniform(1030.01, 1060.0), 2)
        else:
            return round(random.uniform(cfg["max"] + 0.01, cfg["max"] + 10.0), 2)
    else:
        return round(random.uniform(cfg["min"], cfg["max"]), 2)


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
        linger_ms=5,
        batch_size=16384,
        compression_type="gzip",
    )


def main():
    parser = argparse.ArgumentParser(description="AeroSense IoT Sensor Producer")
    parser.add_argument("--count", type=int, default=100, help="Number of events to produce")
    parser.add_argument("--rate", type=int, default=10, help="Events per second (0 = no limit)")
    parser.add_argument("--source", type=str, default="site-A-rack-12", help="Source identifier")
    args = parser.parse_args()

    producer = create_producer()
    sensor_types = list(SENSOR_CONFIG.keys())
    produced = 0
    anomalies_count = 0
    anomaly_target = max(int(args.count * 0.10), 1)

    print(f"Starting producer: count={args.count}, rate={args.rate}/s, source={args.source}")
    print(f"Bootstrap: {KAFKA_BOOTSTRAP_SERVERS}, Topic: {TOPIC_NAME}")

    try:
        while running and produced < args.count:
            sensor_type = random.choice(sensor_types)

            # Ensure at least 10% anomalies
            remaining = args.count - produced
            need_anomalies = anomaly_target - anomalies_count
            force_anomaly = need_anomalies > 0 and (need_anomalies >= remaining or random.random() < 0.10)
            if force_anomaly and need_anomalies <= 0:
                force_anomaly = False

            value = generate_value(sensor_type, anomaly_forced=force_anomaly)
            anomaly_flag = is_anomaly(sensor_type, value)

            message = {
                "sensor": sensor_type,
                "value": value,
                "unit": SENSOR_CONFIG[sensor_type]["unit"],
                "timestamp": int(time.time() * 1000),
                "source": args.source,
                "anomaly": anomaly_flag,
            }

            future = producer.send(TOPIC_NAME, key=sensor_type, value=message)
            record_metadata = future.get(timeout=10)
            produced += 1
            if anomaly_flag:
                anomalies_count += 1

            print(
                f"[{produced}/{args.count}] partition={record_metadata.partition} "
                f"offset={record_metadata.offset} key={sensor_type} "
                f"value={value}{' ANOMALY' if anomaly_flag else ''}"
            )

            if args.rate > 0:
                time.sleep(1.0 / args.rate)

    except KafkaError as e:
        print(f"Kafka error: {e}", file=sys.stderr)
        sys.exit(1)
    except Exception as e:
        print(f"Unexpected error: {e}", file=sys.stderr)
        sys.exit(1)
    finally:
        print(f"\nFlushing producer... ({produced} messages sent, {anomalies_count} anomalies)")
        producer.flush(timeout=30)
        producer.close(timeout=10)
        print("Producer closed.")


if __name__ == "__main__":
    main()
