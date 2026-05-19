#!/usr/bin/env python3
"""
Analytical queries on the AeroSense data lake using Spark SQL.
Demonstrates partition pruning and writes results to outputs/analytics/.
"""

import os
import time

from pyspark.sql import SparkSession, functions as F

LAKE_ROOT = os.environ.get("LAKE_ROOT", "/tmp/datalake")
OUTPUT_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "outputs", "analytics")
os.makedirs(OUTPUT_DIR, exist_ok=True)

CURATED_PATH = os.path.join(LAKE_ROOT, "curated", "domain=iot")
CONSUMPTION_PATH = os.path.join(LAKE_ROOT, "consumption", "use_case=sensor_averages")


def create_spark():
    import os

    # Windows + Docker Desktop workaround: force driver to bind to 127.0.0.1
    os.environ.setdefault("HADOOP_HOME", "c:/hadoop")
    os.environ.setdefault("SPARK_LOCAL_HOSTNAME", "127.0.0.1")

    return (
        SparkSession.builder.appName("AeroSenseAnalytics")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.extraJavaOptions", "-Djava.library.path=c:/hadoop/bin")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )


def query1_top_anomaly_hours(spark):
    """Top 5 hours with the highest number of anomalies, all sensors combined."""
    print("\n=== Q1: Top 5 hours with highest anomalies ===")
    df = spark.read.parquet(CURATED_PATH)
    t0 = time.time()
    result = (
        df.withColumn("hour", F.date_format(F.col("event_time"), "yyyy-MM-dd HH:00"))
        .groupBy("hour")
        .agg(F.sum(F.col("is_anomaly").cast("int")).alias("total_anomalies"))
        .orderBy(F.desc("total_anomalies"))
        .limit(5)
    )
    result.show(truncate=False)
    elapsed = time.time() - t0
    print(f"Execution time: {elapsed:.2f}s")
    output_path = os.path.join(OUTPUT_DIR, "q1_top_anomaly_hours.csv")
    result.toPandas().to_csv(output_path, index=False)
    print(f"Saved to {output_path}")
    return result


def query2_global_stats(spark):
    """Per sensor type: global mean, min, max, stddev, anomaly rate %."""
    print("\n=== Q2: Global sensor statistics ===")
    df = spark.read.parquet(CURATED_PATH)
    t0 = time.time()
    stats = df.groupBy("sensor").agg(
        F.round(F.mean("value"), 2).alias("mean_value"),
        F.round(F.min("value"), 2).alias("min_value"),
        F.round(F.max("value"), 2).alias("max_value"),
        F.round(F.stddev("value"), 2).alias("stddev_value"),
        F.count("value").alias("total_count"),
        F.sum(F.col("is_anomaly").cast("int")).alias("anomaly_count"),
    )
    result = stats.withColumn(
        "anomaly_rate_pct",
        F.round(F.col("anomaly_count") / F.col("total_count") * 100, 2),
    ).orderBy("sensor")
    result.show(truncate=False)
    elapsed = time.time() - t0
    print(f"Execution time: {elapsed:.2f}s")
    output_path = os.path.join(OUTPUT_DIR, "q2_global_stats.csv")
    result.toPandas().to_csv(output_path, index=False)
    print(f"Saved to {output_path}")
    return result


def query3_daily_temperature_evolution(spark):
    """Daily evolution of mean and anomaly count for temperature sensor."""
    print("\n=== Q3: Daily temperature evolution ===")
    df = spark.read.parquet(CURATED_PATH)
    t0 = time.time()
    temp_df = df.filter(F.col("sensor") == "temperature")
    result = (
        temp_df.withColumn("day", F.date_format(F.col("event_time"), "yyyy-MM-dd"))
        .groupBy("day")
        .agg(
            F.round(F.mean("value"), 2).alias("mean_temp"),
            F.sum(F.col("is_anomaly").cast("int")).alias("anomaly_count"),
            F.count("value").alias("observation_count"),
        )
        .orderBy("day")
    )
    result.show(50, truncate=False)
    elapsed = time.time() - t0
    print(f"Execution time: {elapsed:.2f}s")
    output_path = os.path.join(OUTPUT_DIR, "q3_daily_temperature.csv")
    result.toPandas().to_csv(output_path, index=False)
    print(f"Saved to {output_path}")
    return result


def query4_partition_pruning(spark):
    """Demonstrate partition pruning with a count query."""
    print("\n=== Q4: Partition pruning demonstration ===")

    # Without partition filter — full scan
    t0 = time.time()
    df_all = spark.read.parquet(CURATED_PATH)
    count_all = df_all.filter(F.col("sensor") == "temperature").count()
    time_no_filter = time.time() - t0

    # With partition filter — partition pruning
    t0 = time.time()
    df_filtered = spark.read.parquet(CURATED_PATH).filter(
        (F.col("sensor") == "temperature") & (F.col("year") == "2026")
    )
    count_filtered = df_filtered.count()
    time_with_filter = time.time() - t0

    speedup = time_no_filter / time_with_filter if time_with_filter > 0 else float("inf")

    print(f"Count (no partition filter):   {count_all}  time={time_no_filter:.3f}s")
    print(f"Count (with partition filter): {count_filtered}  time={time_with_filter:.3f}s")
    print(f"Speedup factor: {speedup:.1f}x")

    result = spark.createDataFrame(
        [
            (count_all, time_no_filter, "no_filter"),
            (count_filtered, time_with_filter, "with_filter"),
        ],
        ["count", "time_seconds", "filter_type"],
    )
    output_path = os.path.join(OUTPUT_DIR, "q4_partition_pruning.csv")
    result.toPandas().to_csv(output_path, index=False)
    print(f"Saved to {output_path}")
    return result


def main():
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    print(f"Curated path: {CURATED_PATH}")
    print(f"Output directory: {OUTPUT_DIR}")

    # Run all queries
    query1_top_anomaly_hours(spark)
    query2_global_stats(spark)
    query3_daily_temperature_evolution(spark)
    query4_partition_pruning(spark)

    print("\nAnalytics complete.")
    spark.stop()


if __name__ == "__main__":
    main()
