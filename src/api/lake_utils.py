"""
Data lake utilities for the REST API.
Reads from the curated and consumption zones.
Falls back to Kafka when Spark is unavailable.
"""

import json
import os

from kafka import KafkaConsumer

LAKE_ROOT = os.environ.get("LAKE_ROOT", "/tmp/datalake")
CURATED_PATH = os.path.join(LAKE_ROOT, "curated", "domain=iot")
CONSUMPTION_PATH = os.path.join(LAKE_ROOT, "consumption", "use_case=sensor_averages")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = "sensor-events"

_SPARK_AVAILABLE = None


def _spark_available():
    """Check if PySpark is available by checking for existing data lake files."""
    global _SPARK_AVAILABLE
    if _SPARK_AVAILABLE is not None:
        return _SPARK_AVAILABLE
    # Check if curated zone has Parquet files
    if os.path.isdir(CURATED_PATH):
        import glob
        if glob.glob(os.path.join(CURATED_PATH, "**", "*.parquet"), recursive=True):
            _SPARK_AVAILABLE = True
            return True
    _SPARK_AVAILABLE = False
    return False


def _read_parquet_or_empty(path: str):
    """Try to read Parquet with Spark, return empty list if Spark unavailable."""
    from pyspark.sql import SparkSession, functions as F

    spark = None
    try:
        spark = (
            SparkSession.builder.appName("AeroSenseAPI")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.hadoop.home.dir", os.environ.get("HADOOP_HOME", "/c/hadoop"))
            .master("local[*]")
            .getOrCreate()
        )
        return spark.read.parquet(path)
    except Exception:
        return None
    # Note: spark.stop() is called by the caller


def get_daily_stats(sensor_type: str, days: int = 7) -> list[dict]:
    """Get daily stats for a sensor type from the curated zone."""
    if not _spark_available():
        return []

    from pyspark.sql import functions as F

    spark = None
    try:
        spark = (
            SparkSession.builder.appName("AeroSenseAPI")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.hadoop.home.dir", os.environ.get("HADOOP_HOME", "/c/hadoop"))
            .master("local[*]")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")
        df = spark.read.parquet(CURATED_PATH).filter(F.col("sensor") == sensor_type)

        if df.rdd.isEmpty():
            return []

        stats = (
            df.withColumn("day", F.date_format(F.col("event_time"), "yyyy-MM-dd"))
            .groupBy("day")
            .agg(
                F.round(F.mean("value"), 2).alias("mean_value"),
                F.round(F.min("value"), 2).alias("min_value"),
                F.round(F.max("value"), 2).alias("max_value"),
                F.count("value").alias("observation_count"),
                F.sum(F.col("is_anomaly").cast("int")).alias("anomaly_count"),
            )
            .orderBy(F.desc("day"))
            .limit(days)
        )

        return [row.asDict() for row in stats.collect()]
    except Exception:
        return []
    finally:
        if spark:
            spark.stop()


def get_recent_anomalies(sensor_type: str | None, limit: int = 20) -> list[dict]:
    """Get recent anomalies from curated zone, or Kafka fallback."""
    if _spark_available():
        return _get_anomalies_from_spark(sensor_type, limit)
    else:
        return _get_anomalies_from_kafka(sensor_type, limit)


def _get_anomalies_from_spark(sensor_type: str | None, limit: int = 20) -> list[dict]:
    """Get recent anomalies using Spark from the curated zone."""
    from pyspark.sql import functions as F

    spark = None
    try:
        spark = (
            SparkSession.builder.appName("AeroSenseAPI")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.hadoop.home.dir", os.environ.get("HADOOP_HOME", "/c/hadoop"))
            .master("local[*]")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")
        df = spark.read.parquet(CURATED_PATH).filter(F.col("is_anomaly") == True)

        if sensor_type:
            df = df.filter(F.col("sensor") == sensor_type)

        if df.rdd.isEmpty():
            return []

        result = (
            df.select("sensor", "value", "unit", "timestamp", "source", "event_time")
            .orderBy(F.desc("event_time"))
            .limit(limit)
        )

        return [row.asDict() for row in result.collect()]
    except Exception:
        return []
    finally:
        if spark:
            spark.stop()


def _get_anomalies_from_kafka(sensor_type: str | None, limit: int = 20) -> list[dict]:
    """Fallback: scan recent Kafka messages for anomalies."""
    anomalies = []
    try:
        consumer = KafkaConsumer(
            TOPIC_NAME,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            key_deserializer=lambda k: k.decode("utf-8") if k else None,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            consumer_timeout_ms=8000,
        )

        # Scan messages from end, collecting anomalies
        all_msgs = []
        deadline = __import__("time").time() + 8
        while __import__("time").time() < deadline and len(all_msgs) < 1000:
            records = consumer.poll(timeout_ms=2000, max_records=500)
            for tp, msgs in records.items():
                for msg in msgs:
                    all_msgs.append(msg.value)
            if len(all_msgs) >= 1000:
                break
        consumer.close()

        # Filter anomalies, optionally by sensor type
        for msg in reversed(all_msgs):
            is_anom = msg.get("anomaly", False)
            if not is_anom:
                # Also check with our own rule
                sensor = msg.get("sensor", "")
                value = msg.get("value", 0)
                if sensor == "temperature" and value > 35:
                    is_anom = True
                elif sensor == "humidity" and value > 90:
                    is_anom = True
                elif sensor == "pressure" and (value < 990 or value > 1030):
                    is_anom = True

            if is_anom and (sensor_type is None or msg.get("sensor") == sensor_type):
                anomalies.append(
                    {
                        "sensor": msg.get("sensor"),
                        "value": msg.get("value"),
                        "unit": msg.get("unit"),
                        "timestamp": msg.get("timestamp"),
                        "source": msg.get("source"),
                    }
                )
                if len(anomalies) >= limit:
                    break

    except Exception:
        pass

    return anomalies
