# Architecture Document

## Pipeline Diagram

```
+-------------------------+
| Python Generator        |  producer.py --count N --rate R --source S
| (producer.py)           |
+-----------+-------------+
            |
            v
+-------------------------+     +----------------------+
| Kafka Cluster (3 br.)   |     | Kafka UI             |
| topic: sensor-events    |<--->| http://localhost:8080|
| 3 partitions, RF=3      |     +----------------------+
+-----------+-------------+
            |
   +--------+--------+
   |                  |
   v                  v
+-----------------------+     +----------------------+
| Spark Structured Str.  |     | REST API (Flask)     |
| - parse JSON schema    |     | GET /health          |
| - filter outliers       |     | GET /sensors         |
| - anomaly detection     |     | GET /latest          |
| - 5-min window agg     |     | GET /stats           |
| - triple lake write    |     | GET /anomalies        |
+-----------+-----------+     | POST /readings        |
            |                 +----------+-----------+
            v                            |
+-----------------------+                |
| Data Lake (/tmp/datalake)|<-------------+
| raw/                   |  Spark SQL reads
| curated/               |
| consumption/           |
+-----------------------+
```

## Component Description

### Kafka Cluster
- 3 brokers in KRaft mode (no ZooKeeper)
- Topic `sensor-events`: 3 partitions, RF=3, min.insync.replicas=2
- Key-based partitioning on `sensor` field ensures ordering per sensor type

### Python Producer
- Generates realistic temperature (15-45°C), humidity (30-95%), pressure (980-1040 hPa)
- Uses `acks=all`, `retries=5`, `max_in_flight_requests_per_connection=1`
- ~10% of messages flagged as anomalies

### Spark Structured Streaming
- Reads from Kafka in streaming mode
- Parses JSON with explicit schema, rejects invalid records
- Independent anomaly detection (temperature>35, humidity>90, pressure<990 or >1030)
- 5-minute tumbling windows with 2-minute watermark
- Triple write: raw (JSON), curated (Parquet/Snappy), consumption (aggregated Parquet)

### Data Lake
- Three zones: raw, curated, consumption
- Hive-style partitioning throughout
- Separate checkpoint directories per sink

### REST API
- Flask application exposing 6 endpoints
- Consistent JSON response format
- Strict input validation (400 vs 422)
- Global error handlers for 404/405/500
