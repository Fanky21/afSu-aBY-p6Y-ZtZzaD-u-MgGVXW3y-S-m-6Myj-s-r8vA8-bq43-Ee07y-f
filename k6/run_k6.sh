#!/bin/bash
# Helper script to run K6 load tests
# Usage: ./run_k6.sh

# Configuration
TARGET_URL=${TARGET_URL:-"http://localhost:8080"}
DUPLICATE_RATE=${DUPLICATE_RATE:-"0.35"}

echo "==================================="
echo "K6 Load Test for Pub-Sub Aggregator"
echo "==================================="
echo "Target URL: $TARGET_URL"
echo "Duplicate Rate: $DUPLICATE_RATE"
echo ""

# Check if k6 is installed
if ! command -v k6 &> /dev/null; then
    echo "K6 is not installed. Install it with:"
    echo "  choco install k6  (Windows)"
    echo "  brew install k6   (macOS)"
    echo "  apt install k6    (Linux)"
    exit 1
fi

# Check if aggregator is running
echo "Checking aggregator health..."
HEALTH_RESPONSE=$(curl -s -o /dev/null -w "%{http_code}" $TARGET_URL/health)
if [ "$HEALTH_RESPONSE" != "200" ]; then
    echo "Aggregator is not healthy (status: $HEALTH_RESPONSE)"
    echo "Make sure to run: docker compose up -d"
    exit 1
fi
echo "Aggregator is healthy!"
echo ""

# Run K6
echo "Starting K6 load test..."
k6 run \
    --env TARGET_URL=$TARGET_URL \
    --env DUPLICATE_RATE=$DUPLICATE_RATE \
    k6/stress_test.js

echo ""
echo "Load test completed!"
