#!/bin/bash
# Test curl commands for the AeroSense REST API

BASE="http://localhost:5000"

echo "=== Health Check ==="
curl -s "$BASE/api/v1/health" | python3 -m json.tool

echo -e "\n=== List Sensors ==="
curl -s "$BASE/api/v1/sensors" | python3 -m json.tool

echo -e "\n=== Latest Temperature Reading ==="
curl -s "$BASE/api/v1/sensors/temperature/latest" | python3 -m json.tool

echo -e "\n=== Temperature Stats (7 days) ==="
curl -s "$BASE/api/v1/sensors/temperature/stats?days=7" | python3 -m json.tool

echo -e "\n=== Recent Anomalies ==="
curl -s "$BASE/api/v1/anomalies?sensor=temperature&limit=5" | python3 -m json.tool

echo -e "\n=== POST Reading ==="
curl -s -X POST "$BASE/api/v1/readings" \
  -H "Content-Type: application/json" \
  -d '{"sensor":"temperature","value":27.5,"unit":"C","timestamp":1737543600000,"source":"test-curl","anomaly":false}' | python3 -m json.tool

echo -e "\n=== POST Reading (Invalid - 422) ==="
curl -s -X POST "$BASE/api/v1/readings" \
  -H "Content-Type: application/json" \
  -d '{"sensor":"unknown","value":100,"unit":"X"}' | python3 -m json.tool

echo -e "\n=== 404 Test ==="
curl -s "$BASE/api/v1/sensors/unknown/latest" | python3 -m json.tool

echo -e "\n=== Stats with invalid days (422) ==="
curl -s "$BASE/api/v1/sensors/temperature/stats?days=100" | python3 -m json.tool

echo -e "\nAll tests completed."
