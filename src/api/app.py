"""
Flask REST API for the AeroSense IoT Data Platform.
"""

import json
import os
import sys
import time
import traceback

from flask import Flask, jsonify, request

# Add parent src dir to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

app = Flask(__name__)

ALLOWED_SENSOR_TYPES = {"temperature", "humidity", "pressure"}
ALLOWED_UNITS = {"temperature": "C", "humidity": "%", "pressure": "hPa"}
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = "sensor-events"
LAKE_ROOT = os.environ.get("LAKE_ROOT", "/tmp/datalake")


# --- Global error handlers ---
@app.errorhandler(404)
def not_found(e):
    return jsonify({"success": False, "error": "Resource not found", "code": 404}), 404


@app.errorhandler(405)
def method_not_allowed(e):
    return jsonify({"success": False, "error": "Method not allowed", "code": 405}), 405


@app.errorhandler(500)
def internal_error(e):
    print(f"[500 ERROR] {e}", file=sys.stderr)
    traceback.print_exc(file=sys.stderr)
    return jsonify({"success": False, "error": "Internal server error", "code": 500}), 500


def make_response(data, status=200, success=True, error=None):
    body = {"success": success, "data": data if data is not None else {}}
    if error:
        body["error"] = error
    return jsonify(body), status


# --- Kafka helpers (inlined to avoid import issues) ---

def _get_kafka_producer():
    from kafka import KafkaProducer
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all", retries=3,
    )


def _get_latest_reading(sensor_type: str):
    """Fetch latest reading for a sensor type from Kafka."""
    from kafka import KafkaConsumer
    consumer = None
    try:
        consumer = KafkaConsumer(
            TOPIC_NAME,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            key_deserializer=lambda k: k.decode("utf-8") if k else None,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            consumer_timeout_ms=10000,
        )
        latest = None
        latest_ts = 0
        for _ in range(3):
            records = consumer.poll(timeout_ms=3000, max_records=500)
            if not records:
                break
            for msgs in records.values():
                for msg in msgs:
                    if msg.key == sensor_type:
                        ts = msg.value.get("timestamp", 0)
                        if ts > latest_ts:
                            latest_ts = ts
                            latest = msg.value
        return latest
    except Exception as e:
        print(f"[latest_reading ERROR] {e}", file=sys.stderr)
        return None
    finally:
        if consumer:
            consumer.close()


def _publish_reading(data: dict) -> bool:
    """Publish a reading to Kafka."""
    from kafka.errors import KafkaError
    producer = None
    try:
        producer = _get_kafka_producer()
        key = data.get("sensor", "unknown")
        future = producer.send(TOPIC_NAME, key=key, value=data)
        future.get(timeout=10)
        producer.flush(timeout=10)
        return True
    except Exception as e:
        print(f"[publish ERROR] {e}", file=sys.stderr)
        return False
    finally:
        if producer:
            producer.close()


def _get_anomalies_from_kafka(sensor_type, limit=20):
    """Get recent anomalies by scanning Kafka (no Spark dependency)."""
    from kafka import KafkaConsumer
    consumer = None
    try:
        consumer = KafkaConsumer(
            TOPIC_NAME,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            key_deserializer=lambda k: k.decode("utf-8") if k else None,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            consumer_timeout_ms=10000,
        )
        all_msgs = []
        for _ in range(3):
            records = consumer.poll(timeout_ms=3000, max_records=500)
            for msgs in records.values():
                for msg in msgs:
                    all_msgs.append(msg.value)
            if len(all_msgs) >= 1000:
                break

        anomalies = []
        for msg in reversed(all_msgs):
            s = msg.get("sensor", "")
            v = msg.get("value", 0)
            is_anom = msg.get("anomaly", False)
            if s == "temperature" and v > 35:
                is_anom = True
            elif s == "humidity" and v > 90:
                is_anom = True
            elif s == "pressure" and (v < 990 or v > 1030):
                is_anom = True

            if is_anom and (sensor_type is None or s == sensor_type):
                anomalies.append({
                    "sensor": s, "value": v, "unit": msg.get("unit", ""),
                    "timestamp": msg.get("timestamp"), "source": msg.get("source", ""),
                })
                if len(anomalies) >= limit:
                    break
        return anomalies
    except Exception as e:
        print(f"[anomalies_kafka ERROR] {e}", file=sys.stderr)
        return []
    finally:
        if consumer:
            consumer.close()


# --- Endpoints ---

@app.route("/api/v1/health", methods=["GET"])
def health_check():
    return make_response({"status": "healthy", "service": "AeroSense IoT Platform"})


@app.route("/api/v1/sensors", methods=["GET"])
def list_sensors():
    return make_response([
        {"type": "temperature", "unit": "C", "range": "15-45"},
        {"type": "humidity", "unit": "%", "range": "30-95"},
        {"type": "pressure", "unit": "hPa", "range": "980-1040"},
    ])


@app.route("/api/v1/sensors/<sensor_type>/latest", methods=["GET"])
def latest_reading(sensor_type: str):
    if sensor_type not in ALLOWED_SENSOR_TYPES:
        return make_response(None, 404, False, f"Unknown sensor type: {sensor_type}")

    reading = _get_latest_reading(sensor_type)
    if reading is None:
        return make_response(None, 404, False, f"No recent reading found for {sensor_type}")

    return make_response(reading)


@app.route("/api/v1/sensors/<sensor_type>/stats", methods=["GET"])
def sensor_stats(sensor_type: str):
    if sensor_type not in ALLOWED_SENSOR_TYPES:
        return make_response(None, 400, False, f"Invalid sensor type: {sensor_type}")

    days_str = request.args.get("days", "7")
    try:
        days = int(days_str)
    except ValueError:
        return make_response(None, 400, False, "'days' must be an integer")

    if days < 1 or days > 90:
        return make_response(None, 422, False, "'days' must be between 1 and 90")

    # Check if data lake exists, if not return clear message
    curated_path = os.path.join(LAKE_ROOT, "curated", "domain=iot")
    if not os.path.isdir(curated_path) or not any(
        f.endswith(".parquet") for f in os.listdir(curated_path) if os.path.isdir(curated_path)
    ):
        return make_response(None, 404, False,
                             f"No data lake available. Run spark_pipeline.py first.")

    # Try to use Spark if data lake exists
    try:
        from api.lake_utils import get_daily_stats as _spark_stats
        stats = _spark_stats(sensor_type, days)
        if stats:
            return make_response({"sensor_type": sensor_type, "days": days, "daily_stats": stats})
    except Exception:
        pass

    return make_response(None, 404, False,
                         f"No data found for {sensor_type} in the last {days} days")


@app.route("/api/v1/anomalies", methods=["GET"])
def list_anomalies():
    sensor_type = request.args.get("sensor", None)
    if sensor_type and sensor_type not in ALLOWED_SENSOR_TYPES:
        return make_response(None, 400, False, f"Invalid sensor type: {sensor_type}")

    limit_str = request.args.get("limit", "20")
    try:
        limit = int(limit_str)
    except ValueError:
        return make_response(None, 400, False, "'limit' must be an integer")

    if limit < 1 or limit > 100:
        return make_response(None, 422, False, "'limit' must be between 1 and 100")

    # Use Kafka fallback directly (no Spark dependency)
    anomalies = _get_anomalies_from_kafka(sensor_type, limit)
    return make_response({"anomalies": anomalies, "count": len(anomalies)})


@app.route("/api/v1/readings", methods=["POST"])
def post_reading():
    try:
        data = request.get_json(force=True)
    except Exception:
        return make_response(None, 400, False, "Invalid JSON payload")

    if not data:
        return make_response(None, 400, False, "Request body must not be empty")

    required = ["sensor", "value", "unit", "timestamp", "source"]
    missing = [f for f in required if f not in data]
    if missing:
        return make_response(None, 422, False, f"Missing required fields: {missing}")

    sensor = data["sensor"]
    if sensor not in ALLOWED_SENSOR_TYPES:
        return make_response(None, 422, False, f"Invalid sensor type: {sensor}")

    if not isinstance(data["value"], (int, float)):
        return make_response(None, 422, False, "'value' must be numeric")

    if data["unit"] != ALLOWED_UNITS[sensor]:
        return make_response(None, 422, False, f"Invalid unit '{data['unit']}' for sensor type {sensor}")

    if not isinstance(data["timestamp"], int):
        return make_response(None, 422, False, "'timestamp' must be an integer (epoch ms)")

    if not isinstance(data["source"], str):
        return make_response(None, 422, False, "'source' must be a string")

    if "anomaly" not in data:
        data["anomaly"] = False

    ok = _publish_reading(data)
    if not ok:
        return make_response(None, 500, False, "Failed to publish reading to Kafka")

    return make_response({"message": "Reading published", "reading": data}, status=201)


if __name__ == "__main__":
    port = int(os.environ.get("API_PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=False)
