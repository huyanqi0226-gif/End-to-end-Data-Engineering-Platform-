#!/usr/bin/env python3
"""
Hybrid pipeline: reads from Kafka via kafka-python-ng, processes with PySpark,
and writes to the three-zone data lake.  Designed to work on Windows.
"""

import json
import os
import sys
import time

from kafka import KafkaConsumer

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = "sensor-events"
LAKE_ROOT = os.environ.get("LAKE_ROOT", "/tmp/datalake")
MAX_MESSAGES = int(os.environ.get("MAX_MESSAGES", "500"))


def read_from_kafka(max_msgs: int = 500) -> list[dict]:
    """Read messages from Kafka using kafka-python-ng."""
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=10000,
    )

    messages = []
    print(f"Reading up to {max_msgs} messages from Kafka topic '{TOPIC_NAME}'...")

    for msg in consumer:
        data = msg.value
        data["_kafka_partition"] = msg.partition
        data["_kafka_offset"] = msg.offset
        data["_kafka_timestamp"] = msg.timestamp
        messages.append(data)
        if len(messages) >= max_msgs:
            break

    consumer.close()
    print(f"Read {len(messages)} messages from Kafka.")
    return messages


def process_with_spark(messages: list[dict]):
    """Process messages with PySpark and write to data lake."""
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = (
        SparkSession.builder.appName("AeroSenseHybridPipeline")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.hadoop.home.dir", os.environ.get("HADOOP_HOME", "/c/hadoop"))
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Create DataFrame from messages
    clean = []
    for m in messages:
        clean.append(
            {
                "sensor": m.get("sensor", "unknown"),
                "value": float(m.get("value", 0)),
                "unit": m.get("unit", ""),
                "timestamp": int(m.get("timestamp", 0)),
                "source": m.get("source", "unknown"),
                "anomaly": bool(m.get("anomaly", False)),
            }
        )

    df = spark.createDataFrame(clean)
    total = df.count()
    print(f"Created DataFrame with {total} rows")

    # Event time
    df = df.withColumn("event_time", F.to_timestamp(F.col("timestamp") / 1000.0))
    df = df.withColumn("kafka_ingestion_ts", F.current_timestamp())

    # Anomaly detection (independent of producer's flag)
    df = df.withColumn(
        "is_anomaly",
        F.when(F.col("sensor") == "temperature", F.col("value") > 35.0)
        .when(F.col("sensor") == "humidity", F.col("value") > 90.0)
        .when(F.col("sensor") == "pressure", (F.col("value") < 990.0) | (F.col("value") > 1030.0))
        .otherwise(False),
    )

    anomaly_count = df.filter(F.col("is_anomaly") == True).count()
    print(f"Spark-detected anomalies: {anomaly_count}")

    # --- Raw Zone ---
    raw_path = os.path.join(LAKE_ROOT, "raw", "source=kafka", "topic=sensor-events")
    raw_out = (
        df.withColumn("year", F.date_format("kafka_ingestion_ts", "yyyy"))
        .withColumn("month", F.date_format("kafka_ingestion_ts", "MM"))
        .withColumn("day", F.date_format("kafka_ingestion_ts", "dd"))
        .withColumn("hour", F.date_format("kafka_ingestion_ts", "HH"))
        .selectExpr("to_json(struct(*)) as value", "year", "month", "day", "hour")
    )
    raw_out.write.mode("overwrite").partitionBy("year", "month", "day", "hour").json(raw_path)
    raw_count = spark.read.json(raw_path).count()
    print(f"Raw zone:       {raw_path} ({raw_count} records)")

    # --- Curated Zone ---
    curated_path = os.path.join(LAKE_ROOT, "curated", "domain=iot")
    curated_out = (
        df.withColumn("year", F.date_format("event_time", "yyyy"))
        .withColumn("month", F.date_format("event_time", "MM"))
        .withColumn("day", F.date_format("event_time", "dd"))
    )
    curated_out.write.mode("overwrite").partitionBy("sensor", "year", "month", "day").parquet(curated_path)
    curated_count = spark.read.parquet(curated_path).count()
    print(f"Curated zone:   {curated_path} ({curated_count} records)")

    # --- Consumption Zone ---
    consumption_path = os.path.join(LAKE_ROOT, "consumption", "use_case=sensor_averages")
    windowed = (
        df.groupBy(F.window("event_time", "5 minutes"), F.col("sensor"))
        .agg(
            F.mean("value").alias("mean_value"),
            F.min("value").alias("min_value"),
            F.max("value").alias("max_value"),
            F.count("value").alias("observation_count"),
            F.sum(F.col("is_anomaly").cast("int")).alias("anomaly_count"),
        )
        .select(
            F.col("sensor").alias("sensor_type"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.round("mean_value", 2).alias("mean_value"),
            F.round("min_value", 2).alias("min_value"),
            F.round("max_value", 2).alias("max_value"),
            F.col("observation_count"),
            F.col("anomaly_count"),
        )
        .withColumn("year", F.date_format("window_start", "yyyy"))
        .withColumn("month", F.date_format("window_start", "MM"))
    )
    windowed.write.mode("overwrite").partitionBy("sensor_type", "year", "month").parquet(consumption_path)
    cons_count = spark.read.parquet(consumption_path).count()
    print(f"Consumption:    {consumption_path} ({cons_count} windows)")

    # --- Print sample from each zone ---
    print("\n=== Curated Zone Sample (5 rows) ===")
    spark.read.parquet(curated_path).select(
        "sensor", "value", "unit", "event_time", "is_anomaly"
    ).show(5, truncate=False)

    print("\n=== Consumption Zone Sample ===")
    spark.read.parquet(consumption_path).select(
        "sensor_type", "window_start", "mean_value", "observation_count", "anomaly_count"
    ).show(10, truncate=False)

    spark.stop()
    print("\nPipeline completed successfully!")
    return True


def main():
    print("=" * 60)
    print("  AeroSense Hybrid Pipeline (Kafka -> PySpark -> Data Lake)")
    print("=" * 60)

    # Step 1: Read from Kafka
    messages = read_from_kafka(MAX_MESSAGES)
    if not messages:
        print("ERROR: No messages found in Kafka. Run producer.py first.")
        sys.exit(1)

    # Step 2: Process with PySpark and write to data lake
    success = process_with_spark(messages)

    if success:
        print(f"\nData lake populated at: {LAKE_ROOT}")
        print("Run analytics: spark-submit src/analytics.py")
        print("Or start API:   python src/api/app.py")


if __name__ == "__main__":
    main()
