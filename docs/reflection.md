# Reflection Questions

## 1. Pipeline Crash Between Raw and Curated Zones

**Impact**: Data would be present in the raw zone (JSON files written first) but missing from the curated zone. This creates an inconsistency: the raw zone contains the event, but downstream consumers (API analytics, dashboards) reading from curated would not see it. Since the consumption zone depends on curated data, aggregates would also miss these events.

**Checkpoint strategy**: Spark Structured Streaming checkpoints track which offsets have been consumed from Kafka. After a crash, the pipeline resumes from the last committed checkpoint offset, re-processing any messages that were not fully written to all three sinks. This ensures at-least-once delivery. However, there's a risk of duplicates in the raw zone if a message was committed to raw but not to curated before the crash. To mitigate this, the raw zone should either use `delta` format with `merge` or have a deduplication process.

## 2. Scaling to 50,000 msg/s — Bottlenecks and Fixes

**First bottleneck: Network I/O and serialization**. At 50k msg/s, JSON serialization overhead becomes significant.

**Second bottleneck: Single partition per sensor type**. With 3 partitions for sensor-events, each sensor type maps to one partition, limiting parallelism.

**Fixes**:
1. Increase topic partitions to 12-24 to spread load across more Spark tasks
2. Use Avro or Protobuf instead of JSON for smaller message size
3. Increase `spark.sql.shuffle.partitions` and tune batch sizes
4. Use multiple producer instances behind a load balancer
5. Add a pooling layer (e.g., Redis) to buffer writes to the data lake
6. Switch from local filesystem to HDFS or S3 for higher write throughput

## 3. Kafka vs Parquet Data Lake as Source of Truth

**Kafka advantages**: Real-time access, exactly-once semantics via transactions, immutable event log, replay capability via offset reset. Excellent for operational use cases needing millisecond latency.

**Kafka drawbacks**: Retention-based deletion (data expires), expensive for historical queries (no columnar storage), full scan required for aggregates, no schema evolution support.

**Parquet advantages**: Columnar storage = fast analytical queries, efficient compression, Hive partitioning enables pruning, schema evolution via merge, cheap long-term storage. Ideal for BI and machine learning.

**When to prefer each**: Use Kafka for real-time operational dashboards (last 24h data) and alerting. Use Parquet for historical analysis, regulatory retention, and data science. The two-tier approach (Kafka + lake) gives the best of both.

## 4. Aberrant Sensor for 2 Hours — Detection and Isolation

**Detection**: The anomaly detection rules (temperature > 35, humidity > 90, pressure outliers) would flag all readings from the broken sensor as `is_anomaly = true`. In the consumption zone, the 5-minute window anomaly count would spike, making the issue visible in analytics query 1 (top anomaly hours).

**Isolation without deletion**:
1. Add an `anomaly_severity` column or a `data_quality` flag
2. Write anomalous records to a separate `quarantine` partition in the curated zone
3. Use a metadata table to track sensor health status (e.g., `sensor_status` with `under_investigation` flag)
4. Downstream queries can then filter `WHERE data_quality != 'quarantined'` instead of deleting
5. If the sensor is confirmed broken, mark all its readings from the 2-hour window with `source_status: faulty` in the curated zone

## 5. Adding a New Sensor Type (CO2)

**Files to modify**:

1. `src/producer.py`:
   - Add `"co2": {"unit": "ppm", "min": 350.0, "max": 2000.0}` to `SENSOR_CONFIG`
   - Add `"co2": {"max": 1500.0}` to `ANOMALY_THRESHOLDS`
   - Append `"co2"` to `ALLOWED_SENSOR_TYPES` with unit `"ppm"`

2. `src/spark_pipeline.py`:
   - Add CO2 outlier range filter (e.g., 300-5000 ppm physical plausibility)
   - Add CO2 anomaly rule: `when sensor == "co2", value > 1500`
   - No schema change needed (sensor field is a string)

3. `src/api/app.py`:
   - Add `"co2"` to `ALLOWED_SENSOR_TYPES`
   - Add `"co2": "ppm"` to `ALLOWED_UNITS`

4. `src/api/lake_utils.py`: No changes (generic by sensor type string)

5. `docs/`: Update architecture.md to mention the new sensor type
