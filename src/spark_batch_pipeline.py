#!/usr/bin/env python3
"""
Batch-mode Spark pipeline for Windows testing.
Reads from Kafka in batch, processes, and writes to the data lake.
This avoids streaming-specific issues on Windows.
"""

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = "sensor-events"
LAKE_ROOT = os.environ.get("LAKE_ROOT", "/tmp/datalake")


def create_spark():
    import os

    # Windows + Docker Desktop workaround: force driver to bind to 127.0.0.1
    os.environ.setdefault("HADOOP_HOME", "c:/hadoop")
    os.environ.setdefault("SPARK_LOCAL_HOSTNAME", "127.0.0.1")

    return (
        SparkSession.builder.appName("AeroSenseBatchPipeline")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.extraJavaOptions", "-Djava.library.path=c:/hadoop/bin")
        .config("spark.executor.extraJavaOptions", "-Djava.library.path=c:/hadoop/bin")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .master("local[*]")
        .getOrCreate()
    )


def main():
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    schema = StructType(
        [
            StructField("sensor", StringType(), True),
            StructField("value", DoubleType(), True),
            StructField("unit", StringType(), True),
            StructField("timestamp", LongType(), True),
            StructField("source", StringType(), True),
            StructField("anomaly", BooleanType(), True),
        ]
    )

    print(f"Reading from Kafka: {KAFKA_BOOTSTRAP}, topic={TOPIC_NAME}")

    # Batch read from Kafka
    raw_kafka = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC_NAME)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )

    if raw_kafka.rdd.isEmpty():
        print("No messages in Kafka topic. Run producer.py first.")
        spark.stop()
        return

    # Parse JSON
    parsed = (
        raw_kafka.select(
            F.from_json(F.col("value").cast("string"), schema).alias("payload"),
            F.col("timestamp").alias("kafka_ingestion_ts"),
        )
        .select("payload.*", "kafka_ingestion_ts")
        .filter(F.col("sensor").isNotNull())
    )

    total = parsed.count()
    print(f"Parsed {total} messages from Kafka")

    # Event time
    parsed = parsed.withColumn("event_time", F.to_timestamp(F.col("timestamp") / 1000.0))

    # Anomaly detection (independent)
    enriched = parsed.withColumn(
        "is_anomaly",
        F.when(F.col("sensor") == "temperature", F.col("value") > 35.0)
        .when(F.col("sensor") == "humidity", F.col("value") > 90.0)
        .when(F.col("sensor") == "pressure", (F.col("value") < 990.0) | (F.col("value") > 1030.0))
        .otherwise(False),
    )

    anomaly_count = enriched.filter(F.col("is_anomaly") == True).count()
    print(f"Detected {anomaly_count} anomalies (Spark-computed)")

    # --- Write Raw Zone (JSON) ---
    raw_path = os.path.join(LAKE_ROOT, "raw", "source=kafka", "topic=sensor-events")
    raw_out = parsed.withColumn("year", F.date_format(F.col("kafka_ingestion_ts"), "yyyy")).withColumn(
        "month", F.date_format(F.col("kafka_ingestion_ts"), "MM")
    ).withColumn("day", F.date_format(F.col("kafka_ingestion_ts"), "dd")).withColumn(
        "hour", F.date_format(F.col("kafka_ingestion_ts"), "HH")
    ).selectExpr(
        "to_json(struct(*)) as value", "year", "month", "day", "hour"
    )

    raw_out.write.mode("overwrite").partitionBy("year", "month", "day", "hour").json(raw_path)
    print(f"Raw zone written: {raw_path}")

    # --- Write Curated Zone (Parquet + Snappy) ---
    curated_path = os.path.join(LAKE_ROOT, "curated", "domain=iot")
    curated_out = enriched.withColumn("year", F.date_format("event_time", "yyyy")).withColumn(
        "month", F.date_format("event_time", "MM")
    ).withColumn("day", F.date_format("event_time", "dd"))

    curated_out.write.mode("overwrite").partitionBy("sensor", "year", "month", "day").parquet(curated_path)
    print(f"Curated zone written: {curated_path}")

    # --- Write Consumption Zone (Windowed Aggregates) ---
    consumption_path = os.path.join(LAKE_ROOT, "consumption", "use_case=sensor_averages")
    windowed = (
        enriched.groupBy(
            F.window("event_time", "5 minutes"),
            F.col("sensor"),
        )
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
    print(f"Consumption zone written: {consumption_path}")

    # --- Print Summary ---
    print("\n=== Pipeline Summary ===")
    print(f"Total messages processed: {total}")
    print(f"Anomalies detected:       {anomaly_count}")
    print(f"Raw zone:                 {raw_path}")
    print(f"Curated zone:             {curated_path}")
    print(f"Consumption zone:         {consumption_path}")

    spark.stop()
    print("\nPipeline completed successfully.")


if __name__ == "__main__":
    main()
