# AeroSense IoT Data Platform

End-to-end data engineering platform for ingesting, processing, storing, and serving IoT sensor telemetry data (temperature, humidity, atmospheric pressure).

**Stack**: Apache Kafka → PySpark Structured Streaming → Data Lake (raw/curated/consumption) → Flask REST API

## Architecture

```
Producer (Python) ──→ Kafka (3 brokers, KRaft) ──→ Spark Streaming ──→ Data Lake
                                                         │
                                                   REST API (Flask)
```

- **Kafka** ingests sensor events from the Python producer (3 partitions, RF=3, min.isr=2)
- **PySpark** reads from Kafka, detects anomalies, runs 5-minute windowed aggregations, writes to a three-zone data lake
- **Flask API** serves latest readings, statistics, and anomaly listings via REST endpoints

## Prerequisites

- Docker 20.10+ with Docker Compose v2
- Python 3.9+
- Java 11+ (for PySpark)
- 8 GB RAM recommended

## Quick Start

### 0. Windows setup (skip on Linux / macOS)

On Windows with Docker Desktop, PySpark needs explicit host binding and Hadoop native libraries:

```bash
# 1. Create Hadoop bin directory and download native libraries
mkdir -p /c/hadoop/bin
curl -L "https://raw.githubusercontent.com/steveloughran/winutils/master/hadoop-3.0.0/bin/winutils.exe" -o /c/hadoop/bin/winutils.exe
curl -L "https://raw.githubusercontent.com/steveloughran/winutils/master/hadoop-3.0.0/bin/hadoop.dll" -o /c/hadoop/bin/hadoop.dll

# 2. Set these environment variables before running any PySpark command:
export HADOOP_HOME="c:/hadoop"
export SPARK_LOCAL_HOSTNAME="127.0.0.1"
export PATH="c:/hadoop/bin:$PATH"
```

> **Why this is needed:** Docker Desktop modifies the Windows hosts file so the machine hostname resolves to `kubernetes.docker.internal`. PySpark uses the system hostname for worker-to-driver communication, causing `Python worker failed to connect back` errors. Setting `SPARK_LOCAL_HOSTNAME=127.0.0.1` and `spark.driver.host=127.0.0.1` forces Spark to bind to the loopback interface. The DLLs provide Hadoop filesystem operations on Windows.

### 1. Install dependencies

```bash
pip install -r requirements.txt
```

### 2. Start Kafka cluster

```bash
docker compose up -d
```

Wait 30–60 seconds for all containers to be healthy, then create the topic:

```bash
docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 \
  --create --topic sensor-events \
  --partitions 3 --replication-factor 3 \
  --config min.insync.replicas=2
```

### 3. Generate sensor data

```bash
python src/producer.py --count 200 --rate 10 --source site-A-rack-12
```

### 4. Run the Spark pipeline

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  src/spark_pipeline.py
```

Let it process for a few minutes, then stop with Ctrl+C.

Alternatively, use the batch pipeline (reads all available Kafka messages at once):

```bash
# Windows: set HADOOP_HOME / SPARK_LOCAL_HOSTNAME / PATH first (see step 0)
python src/spark_batch_pipeline.py
```

> The batch pipeline automatically includes the Kafka connector JAR via `spark.jars.packages` and applies Windows compatibility configs internally.

### 5. Run analytics

```bash
# Windows: set HADOOP_HOME / SPARK_LOCAL_HOSTNAME / PATH first (see step 0)
python src/analytics.py
```

Results are written to `outputs/analytics/`.

### 6. Start the API

```bash
# Windows: set HADOOP_HOME / SPARK_LOCAL_HOSTNAME / PATH first (see step 0)
python src/api/app.py
```

### 7. Test the endpoints

```bash
bash tests/test_curl_commands.sh
```

Or manually:

```bash
# Health check
curl http://localhost:5000/api/v1/health

# List sensors
curl http://localhost:5000/api/v1/sensors

# Latest temperature reading
curl http://localhost:5000/api/v1/sensors/temperature/latest

# Humidity stats (last 7 days)
curl "http://localhost:5000/api/v1/sensors/humidity/stats?days=7"

# Pressure anomalies
curl "http://localhost:5000/api/v1/anomalies?sensor=pressure&limit=10"

# Post a reading
curl -X POST http://localhost:5000/api/v1/readings \
  -H "Content-Type: application/json" \
  -d '{"sensor":"temperature","value":25.0,"unit":"C","timestamp":1716120000000,"source":"test","anomaly":false}'
```

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/api/v1/health` | Health check |
| GET | `/api/v1/sensors` | List available sensor types |
| GET | `/api/v1/sensors/<type>/latest` | Latest reading for a sensor |
| GET | `/api/v1/sensors/<type>/stats?days=N` | Daily stats (1–90 days) |
| GET | `/api/v1/anomalies?sensor=<type>&limit=N` | List recent anomalies |
| POST | `/api/v1/readings` | Publish a new reading |

## Data Lake Layout

```
/tmp/datalake/
├── raw/source=kafka/topic=sensor-events/
│   └── year=YYYY/month=MM/day=DD/hour=HH/
├── curated/domain=iot/
│   └── sensor={temperature|humidity|pressure}/year=YYYY/month=MM/day=DD/
└── consumption/use_case=sensor_averages/
    └── sensor_type={temperature|humidity|pressure}/year=YYYY/month=MM/
```

## Project Structure

```
├── README.md
├── docker-compose.yml          # 3-broker Kafka KRaft cluster + Kafka UI
├── requirements.txt
├── src/
│   ├── producer.py             # Sensor event generator → Kafka
│   ├── consumer.py             # Kafka consumer (verification)
│   ├── spark_pipeline.py       # Spark Structured Streaming job
│   ├── spark_batch_pipeline.py # Batch-mode pipeline
│   ├── run_pipeline_hybrid.py  # Hybrid kafka-python + PySpark pipeline
│   ├── analytics.py            # Spark SQL analytical queries
│   └── api/
│       ├── app.py              # Flask REST API
│       ├── kafka_utils.py      # Kafka producer/consumer helpers
│       └── lake_utils.py       # Data lake read utilities
├── tests/
│   └── test_curl_commands.sh   # API test script
├── docs/                       # Exam documentation
└── outputs/                    # Generated results
```

## Notes

- **Windows users:** Follow step 0 before running any PySpark command (pipeline, analytics, or API with stats). The fix requires `winutils.exe` + `hadoop.dll` in `c:/hadoop/bin/` and the environment variables `HADOOP_HOME`, `SPARK_LOCAL_HOSTNAME`, and `PATH` set as described.
- **Stats endpoint** (`/api/v1/sensors/<type>/stats`) depends on the data lake populated by steps 4–5. All other API endpoints read directly from Kafka and work regardless of whether the pipeline has run.
- **Kafka UI**: Available at http://localhost:8080 after `docker compose up`.
