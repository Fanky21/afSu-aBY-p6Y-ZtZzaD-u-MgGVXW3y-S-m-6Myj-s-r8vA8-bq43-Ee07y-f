/**
 * K6 Load Testing Script for Pub-Sub Log Aggregator
 * 
 * Usage:
 *   k6 run k6/stress_test.js
 *   k6 run k6/stress_test.js --env TARGET_URL=http://localhost:8080
 * 
 * See: https://k6.io/docs/
 */

import http from 'k6/http';
import { check, sleep } from 'k6';
import { Rate, Counter, Trend } from 'k6/metrics';
import { randomString, randomIntBetween } from 'https://jslib.k6.io/k6-utils/1.2.0/index.js';

// Custom metrics
const duplicateRate = new Rate('duplicate_rate');
const publishSuccess = new Rate('publish_success');
const eventCounter = new Counter('events_sent');
const publishDuration = new Trend('publish_duration');

// Configuration
const TARGET_URL = __ENV.TARGET_URL || 'http://localhost:8080';
const DUPLICATE_RATE = parseFloat(__ENV.DUPLICATE_RATE) || 0.35;

// Options
export const options = {
    scenarios: {
        // Ramp up to 50 VUs over 30 seconds, maintain for 1 minute
        load_test: {
            executor: 'ramping-vus',
            startVUs: 1,
            stages: [
                { duration: '30s', target: 50 },   // Ramp up
                { duration: '1m', target: 50 },    // Steady state
                { duration: '30s', target: 0 },    // Ramp down
            ],
        },
    },
    thresholds: {
        http_req_duration: ['p(95)<500'],  // 95% of requests should be under 500ms
        'publish_success': ['rate>0.99'],   // 99% success rate
    },
};

// Topics for event generation
const TOPICS = [
    'system.auth',
    'system.audit',
    'app.orders',
    'app.payments',
    'app.users',
    'infra.metrics',
];

// Event ID cache for generating duplicates
const eventIdCache = [];

/**
 * Generate a unique event ID
 */
function generateEventId() {
    const timestamp = new Date().toISOString().replace(/[-:T.Z]/g, '').slice(0, 14);
    const unique = randomString(8);
    return `evt-${timestamp}-${unique}`;
}

/**
 * Generate a random event, potentially a duplicate
 */
function generateEvent() {
    let eventId;
    let isDuplicate = false;

    // Decide if this should be a duplicate
    if (eventIdCache.length > 0 && Math.random() < DUPLICATE_RATE) {
        // Pick a random existing event ID
        eventId = eventIdCache[randomIntBetween(0, eventIdCache.length - 1)];
        isDuplicate = true;
    } else {
        // Generate new unique ID
        eventId = generateEventId();
        eventIdCache.push(eventId);

        // Keep cache manageable
        if (eventIdCache.length > 1000) {
            eventIdCache.shift();
        }
    }

    return {
        event: {
            topic: TOPICS[randomIntBetween(0, TOPICS.length - 1)],
            event_id: eventId,
            timestamp: new Date().toISOString(),
            source: `k6-worker-${__VU}`,
            payload: {
                request_id: randomString(8),
                value: randomIntBetween(1, 1000),
                is_duplicate: isDuplicate,
            },
        },
        isDuplicate: isDuplicate,
    };
}

/**
 * Main test function - publishes events
 */
export default function () {
    const { event, isDuplicate } = generateEvent();

    const startTime = new Date().getTime();

    const response = http.post(
        `${TARGET_URL}/publish`,
        JSON.stringify(event),
        {
            headers: {
                'Content-Type': 'application/json',
            },
        }
    );

    const duration = new Date().getTime() - startTime;
    publishDuration.add(duration);

    // Check response
    const success = check(response, {
        'status is 200': (r) => r.status === 200,
        'response has success field': (r) => JSON.parse(r.body).success !== undefined,
    });

    publishSuccess.add(success);
    eventCounter.add(1);

    // Track duplicate detection
    if (success && response.status === 200) {
        const body = JSON.parse(response.body);
        if (isDuplicate && body.duplicates > 0) {
            duplicateRate.add(1);  // Duplicate correctly detected
        } else if (!isDuplicate && body.processed > 0) {
            duplicateRate.add(0);  // Unique correctly processed
        }
    }

    // Small delay between requests
    sleep(0.01);
}

/**
 * Setup function - check if aggregator is healthy
 */
export function setup() {
    const healthRes = http.get(`${TARGET_URL}/health`);

    if (healthRes.status !== 200) {
        throw new Error(`Aggregator not healthy: ${healthRes.status}`);
    }

    console.log('Aggregator is healthy, starting load test...');
    console.log(`Target URL: ${TARGET_URL}`);
    console.log(`Duplicate Rate: ${DUPLICATE_RATE * 100}%`);

    // Get initial stats
    const statsRes = http.get(`${TARGET_URL}/stats`);
    if (statsRes.status === 200) {
        const stats = JSON.parse(statsRes.body);
        console.log(`Initial stats: received=${stats.received}, unique=${stats.unique_processed}`);
    }

    return { startTime: new Date().toISOString() };
}

/**
 * Teardown function - print final results
 */
export function teardown(data) {
    console.log('Load test completed!');
    console.log(`Started at: ${data.startTime}`);
    console.log(`Ended at: ${new Date().toISOString()}`);

    // Get final stats
    const statsRes = http.get(`${TARGET_URL}/stats`);
    if (statsRes.status === 200) {
        const stats = JSON.parse(statsRes.body);
        console.log('Final Aggregator Stats:');
        console.log(`  Received: ${stats.received}`);
        console.log(`  Unique Processed: ${stats.unique_processed}`);
        console.log(`  Duplicates Dropped: ${stats.duplicate_dropped}`);
        console.log(`  Active Topics: ${stats.topics.length}`);
    }
}
