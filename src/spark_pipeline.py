#!/usr/bin/env python3
"""
Spark Structured Streaming pipeline for AeroSense IoT sensor data.
Consumes from Kafka, processes, and writes to the three-zone data lake.
"""

import os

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

# --- Configuration ---
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = "sensor-events"
LAKE_ROOT = os.environ.get("LAKE_ROOT", "/tmp/datalake")

# Checkpoint directories (one per sink)
CHECKPOINT_RAW = os.path.join(LAKE_ROOT, "checkpoints", "raw")
CHECKPOINT_CURATED = os.path.join(LAKE_ROOT, "checkpoints", "curated")
CHECKPOINT_CONSUMPTION = os.path.join(LAKE_ROOT, "checkpoints", "consumption")


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("AeroSenseSensorPipeline")
        .config("spark.sql.streaming.schemaInference", "false")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .config("spark.driver.extraJavaOptions", "-Dfile.encoding=UTF-8")
        .config("spark.executor.extraJavaOptions", "-Dfile.encoding=UTF-8")
        .config("spark.sql.streaming.stopActiveRunOnRestart", "true")
        .config("spark.hadoop.hadoop.home.dir", os.environ.get("HADOOP_HOME", "/tmp/hadoop"))
        .getOrCreate()
    )


def get_sensor_schema() -> StructType:
    return StructType(
        [
            StructField("sensor", StringType(), True),
            StructField("value", DoubleType(), True),
            StructField("unit", StringType(), True),
            StructField("timestamp", LongType(), True),
            StructField("source", StringType(), True),
            StructField("anomaly", BooleanType(), True),
        ]
    )


def read_kafka_stream(spark: SparkSession):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC_NAME)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )


def parse_and_validate(kafka_df, schema: StructType):
    """Parse JSON payloads with explicit schema. Reject invalid records."""
    parsed = (
        kafka_df.select(
            F.from_json(F.col("value").cast("string"), schema).alias("payload"),
            F.col("timestamp").alias("kafka_ingestion_ts"),
        )
        .select("payload.*", "kafka_ingestion_ts")
    )

    # Filter null payloads (invalid JSON)
    valid = parsed.filter(F.col("sensor").isNotNull())

    # Add event_time column from timestamp (epoch ms)
    valid = valid.withColumn("event_time", F.to_timestamp(F.col("timestamp") / 1000.0))

    return valid


def detect_anomalies(df):
    """Compute is_anomaly independently of producer's self-declared flag."""
    return df.withColumn(
        "is_anomaly",
        F.when(F.col("sensor") == "temperature", F.col("value") > 35.0)
        .when(F.col("sensor") == "humidity", F.col("value") > 90.0)
        .when(F.col("sensor") == "pressure", (F.col("value") < 990.0) | (F.col("value") > 1030.0))
        .otherwise(False),
    )


def filter_outliers(df):
    """Filter values outside physical plausibility ranges."""
    return df.filter(
        (
            (F.col("sensor") == "temperature")
            & (F.col("value") >= -50.0)
            & (F.col("value") <= 100.0)
        )
        | ((F.col("sensor") == "humidity") & (F.col("value") >= 0.0) & (F.col("value") <= 100.0))
        | (
            (F.col("sensor") == "pressure")
            & (F.col("value") >= 500.0)
            & (F.col("value") <= 1100.0)
        )
    )


def write_raw_zone(df):
    """Raw zone: JSON, partitioned by ingestion year/month/day/hour."""
    return (
        df.withColumn("year", F.date_format(F.col("kafka_ingestion_ts"), "yyyy"))
        .withColumn("month", F.date_format(F.col("kafka_ingestion_ts"), "MM"))
        .withColumn("day", F.date_format(F.col("kafka_ingestion_ts"), "dd"))
        .withColumn("hour", F.date_format(F.col("kafka_ingestion_ts"), "HH"))
        .selectExpr("to_json(struct(*)) as value", "year", "month", "day", "hour")
        .writeStream.format("json")
        .option("path", os.path.join(LAKE_ROOT, "raw", "source=kafka", "topic=sensor-events"))
        .option("checkpointLocation", CHECKPOINT_RAW)
        .partitionBy("year", "month", "day", "hour")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
    )


def write_curated_zone(df):
    """Curated zone: Parquet (Snappy), partitioned by sensor_type/year/month/day on event_time."""
    curated = df.withColumn("year", F.date_format(F.col("event_time"), "yyyy")).withColumn(
        "month", F.date_format(F.col("event_time"), "MM")
    ).withColumn("day", F.date_format(F.col("event_time"), "dd"))

    return (
        curated.writeStream.format("parquet")
        .option("path", os.path.join(LAKE_ROOT, "curated", "domain=iot"))
        .option("checkpointLocation", CHECKPOINT_CURATED)
        .option("compression", "snappy")
        .partitionBy("sensor", "year", "month", "day")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
    )


def write_consumption_zone(df):
    """Consumption zone: 5-minute windowed aggregates, partitioned by sensor_type."""
    # Apply 2-minute watermark
    watermarked = df.withWatermark("event_time", "2 minutes")

    aggregates = (
        watermarked.groupBy(
            F.window(F.col("event_time"), "5 minutes"),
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

    return (
        aggregates.writeStream.format("parquet")
        .option("path", os.path.join(LAKE_ROOT, "consumption", "use_case=sensor_averages"))
        .option("checkpointLocation", CHECKPOINT_CONSUMPTION)
        .option("compression", "snappy")
        .partitionBy("sensor_type", "year", "month")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
    )


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print(f"Kafka bootstrap: {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Topic: {TOPIC_NAME}")
    print(f"Data lake root: {LAKE_ROOT}")

    # Read from Kafka
    kafka_stream = read_kafka_stream(spark)

    # Parse and validate
    schema = get_sensor_schema()
    parsed_df = parse_and_validate(kafka_stream, schema)

    # Filter outliers
    validated_df = filter_outliers(parsed_df)

    # Detect anomalies (independent of producer flag)
    enriched_df = detect_anomalies(validated_df)

    # Triple write to data lake
    raw_query = write_raw_zone(parsed_df)
    curated_query = write_curated_zone(enriched_df)
    consumption_query = write_consumption_zone(enriched_df)

    print("Streaming queries started. Waiting for data...")
    print(f"  Raw zone:       {os.path.join(LAKE_ROOT, 'raw')}")
    print(f"  Curated zone:   {os.path.join(LAKE_ROOT, 'curated')}")
    print(f"  Consumption:    {os.path.join(LAKE_ROOT, 'consumption')}")

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
