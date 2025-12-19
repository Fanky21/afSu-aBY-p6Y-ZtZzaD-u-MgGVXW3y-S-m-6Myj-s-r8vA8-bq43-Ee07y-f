# K6 Load Testing

This directory contains K6 load testing scripts for the Pub-Sub Log Aggregator.

## Prerequisites

Install K6:

```bash
# Windows (Chocolatey)
choco install k6

# macOS
brew install k6

# Linux
apt install k6
# or
snap install k6
```

## Running Tests

```bash
# Make sure aggregator is running
docker compose up -d

# Run K6 test
k6 run k6/stress_test.js

# With custom configuration
k6 run k6/stress_test.js --env TARGET_URL=http://localhost:8080 --env DUPLICATE_RATE=0.40

# Run with more VUs
k6 run k6/stress_test.js --vus 100 --duration 2m
```

## Output

The test will output:
- Request duration statistics
- Success/failure rates
- Duplicate detection accuracy
- Custom metrics (events_sent, publish_duration)

## Thresholds

- 95th percentile response time < 500ms
- Success rate > 99%
