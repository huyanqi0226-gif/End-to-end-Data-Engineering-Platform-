# Analytical Queries Documentation

## Query 1: Top 5 Hours with Highest Anomalies

Identifies the hours with the most anomalies across all sensor types. Uses the curated zone Parquet data with `is_anomaly` column. Results help identify time periods where sensor readings were most abnormal, which could indicate equipment malfunction or environmental issues.

## Query 2: Global Sensor Statistics

Computes per-sensor-type aggregates: mean, min, max, standard deviation, and anomaly rate as a percentage. This gives an overview of sensor behavior across the entire dataset and reveals which sensor types are most prone to anomalous readings.

## Query 3: Daily Temperature Evolution

Tracks the daily mean temperature and anomaly count over time. This trend analysis helps identify gradual drifts or sudden changes in temperature patterns that might not trigger individual anomaly detection but indicate systemic issues.

## Query 4: Partition Pruning Demonstration

Compares execution time of the same count query with and without partition filters:

- **Without filter**: Full table scan across all Parquet files
- **With filter (sensor + year)**: Spark reads only matching partition directories

The speedup factor quantifies the benefit of Hive-style partitioning. On a dataset with multiple sensor types and dates, the partition-pruned query can be 5-50x faster depending on data distribution.

### Why partition pruning matters

Parquet files in the data lake are organized by `sensor/year/month/day`. When a query filters on `sensor` or `year`, Spark's query optimizer reads only the relevant partitions, skipping the rest. This reduces I/O and speeds up queries significantly, especially as the data lake grows over months and years.
