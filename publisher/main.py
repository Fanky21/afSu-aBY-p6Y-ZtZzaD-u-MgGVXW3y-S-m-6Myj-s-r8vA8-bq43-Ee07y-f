"""
Publisher Service - Event Generator/Simulator

This service generates log events and publishes them to the aggregator.
It supports configurable duplicate rate to test idempotent processing.
"""
import asyncio
import httpx
import os
import random
import uuid
import logging
import sys
from datetime import datetime, timezone
from typing import List, Dict, Any

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger(__name__)

# Configuration from environment
TARGET_URL = os.getenv("TARGET_URL", "http://aggregator:8080/publish")
EVENT_COUNT = int(os.getenv("EVENT_COUNT", "1000"))
DUPLICATE_RATE = float(os.getenv("DUPLICATE_RATE", "0.35"))  # 35% duplicates
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "50"))
DELAY_MS = int(os.getenv("DELAY_MS", "10"))

# Topic categories for realistic log simulation
TOPICS = [
    "system.auth",
    "system.audit",
    "app.orders",
    "app.payments",
    "app.users",
    "infra.metrics",
    "infra.alerts",
    "security.events"
]

# Event sources
SOURCES = [
    "service-a",
    "service-b",
    "service-c",
    "gateway",
    "worker-1",
    "worker-2"
]

# Log levels
LOG_LEVELS = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]


def generate_event_id() -> str:
    """Generate a unique, collision-resistant event ID."""
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    unique_part = uuid.uuid4().hex[:12]
    return f"evt-{timestamp}-{unique_part}"


def generate_event(event_id: str = None) -> Dict[str, Any]:
    """Generate a random log event."""
    if event_id is None:
        event_id = generate_event_id()
    
    topic = random.choice(TOPICS)
    source = random.choice(SOURCES)
    level = random.choice(LOG_LEVELS)
    
    # Generate realistic payload based on topic
    payload = {
        "level": level,
        "message": f"Log message from {source} [{level}]",
        "data": {
            "request_id": uuid.uuid4().hex[:8],
            "duration_ms": random.randint(1, 5000),
            "user_id": f"user-{random.randint(1, 1000)}",
            "action": random.choice(["create", "read", "update", "delete", "login", "logout"]),
            "success": random.choice([True, True, True, False])  # 75% success rate
        }
    }
    
    return {
        "topic": topic,
        "event_id": event_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": source,
        "payload": payload
    }


def generate_events_with_duplicates(count: int, duplicate_rate: float) -> List[Dict[str, Any]]:
    """
    Generate a list of events with specified duplicate rate.
    
    Args:
        count: Total number of events to generate
        duplicate_rate: Fraction of events that should be duplicates (0.0 to 1.0)
    
    Returns:
        List of events where some are duplicates of earlier events
    """
    events = []
    original_events = []
    
    # Calculate how many should be unique vs duplicates
    unique_count = int(count * (1 - duplicate_rate))
    duplicate_count = count - unique_count
    
    logger.info(f"Generating {unique_count} unique events and {duplicate_count} duplicates")
    
    # Generate unique events first
    for _ in range(unique_count):
        event = generate_event()
        events.append(event)
        original_events.append(event)
    
    # Generate duplicates by copying random existing events
    for _ in range(duplicate_count):
        if original_events:
            # Pick a random original event to duplicate
            original = random.choice(original_events)
            # Create exact duplicate (same event_id, topic)
            duplicate = {
                "topic": original["topic"],
                "event_id": original["event_id"],
                "timestamp": datetime.now(timezone.utc).isoformat(),  # New timestamp
                "source": original["source"],
                "payload": original["payload"]
            }
            events.append(duplicate)
    
    # Shuffle to mix duplicates with originals
    random.shuffle(events)
    
    return events


async def publish_single(client: httpx.AsyncClient, event: Dict[str, Any]) -> Dict[str, Any]:
    """Publish a single event to the aggregator."""
    try:
        response = await client.post(TARGET_URL, json=event, timeout=30.0)
        response.raise_for_status()
        return {"success": True, "event_id": event["event_id"], "response": response.json()}
    except Exception as e:
        logger.error(f"Failed to publish event {event['event_id']}: {e}")
        return {"success": False, "event_id": event["event_id"], "error": str(e)}


async def publish_batch(client: httpx.AsyncClient, events: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Publish a batch of events to the aggregator."""
    try:
        batch_url = TARGET_URL.replace("/publish", "/publish/batch")
        response = await client.post(batch_url, json={"events": events}, timeout=60.0)
        response.raise_for_status()
        return {"success": True, "count": len(events), "response": response.json()}
    except Exception as e:
        logger.error(f"Failed to publish batch of {len(events)} events: {e}")
        return {"success": False, "count": len(events), "error": str(e)}


async def wait_for_aggregator(url: str, max_retries: int = 30, delay: float = 2.0):
    """Wait for aggregator service to be ready."""
    health_url = url.replace("/publish", "/health")
    
    async with httpx.AsyncClient() as client:
        for attempt in range(max_retries):
            try:
                response = await client.get(health_url, timeout=5.0)
                if response.status_code == 200:
                    logger.info("Aggregator is ready!")
                    return True
            except Exception as e:
                logger.info(f"Waiting for aggregator... (attempt {attempt + 1}/{max_retries})")
            
            await asyncio.sleep(delay)
    
    logger.error("Aggregator did not become ready in time")
    return False


async def run_publisher():
    """Main publisher loop."""
    logger.info("=" * 50)
    logger.info("Publisher Service Starting")
    logger.info(f"Target URL: {TARGET_URL}")
    logger.info(f"Event Count: {EVENT_COUNT}")
    logger.info(f"Duplicate Rate: {DUPLICATE_RATE * 100:.0f}%")
    logger.info(f"Batch Size: {BATCH_SIZE}")
    logger.info("=" * 50)
    
    # Wait for aggregator to be ready
    if not await wait_for_aggregator(TARGET_URL):
        logger.error("Cannot reach aggregator, exiting")
        return
    
    # Generate events with duplicates
    events = generate_events_with_duplicates(EVENT_COUNT, DUPLICATE_RATE)
    
    logger.info(f"Generated {len(events)} events, starting publication...")
    
    # Statistics
    stats = {
        "sent": 0,
        "success": 0,
        "failed": 0,
        "start_time": datetime.now(timezone.utc)
    }
    
    async with httpx.AsyncClient() as client:
        # Send events in batches
        for i in range(0, len(events), BATCH_SIZE):
            batch = events[i:i + BATCH_SIZE]
            
            # Send batch
            result = await publish_batch(client, batch)
            stats["sent"] += len(batch)
            
            if result["success"]:
                stats["success"] += len(batch)
                resp = result.get("response", {})
                logger.info(
                    f"Batch {i // BATCH_SIZE + 1}: "
                    f"sent={len(batch)}, "
                    f"processed={resp.get('processed', 0)}, "
                    f"duplicates={resp.get('duplicates', 0)}"
                )
            else:
                stats["failed"] += len(batch)
                logger.error(f"Batch {i // BATCH_SIZE + 1} failed: {result.get('error')}")
            
            # Small delay between batches
            if DELAY_MS > 0:
                await asyncio.sleep(DELAY_MS / 1000.0)
    
    # Calculate duration
    duration = (datetime.now(timezone.utc) - stats["start_time"]).total_seconds()
    
    # Print summary
    logger.info("=" * 50)
    logger.info("Publication Complete!")
    logger.info(f"Total Sent: {stats['sent']}")
    logger.info(f"Successful: {stats['success']}")
    logger.info(f"Failed: {stats['failed']}")
    logger.info(f"Duration: {duration:.2f}s")
    logger.info(f"Throughput: {stats['sent'] / duration:.2f} events/sec")
    logger.info("=" * 50)
    
    # Fetch final stats from aggregator
    try:
        async with httpx.AsyncClient() as client:
            stats_url = TARGET_URL.replace("/publish", "/stats")
            response = await client.get(stats_url, timeout=10.0)
            if response.status_code == 200:
                agg_stats = response.json()
                logger.info("Aggregator Statistics:")
                logger.info(f"  Received: {agg_stats.get('received', 0)}")
                logger.info(f"  Unique Processed: {agg_stats.get('unique_processed', 0)}")
                logger.info(f"  Duplicates Dropped: {agg_stats.get('duplicate_dropped', 0)}")
                logger.info(f"  Topics: {agg_stats.get('topics', [])}")
    except Exception as e:
        logger.error(f"Failed to fetch aggregator stats: {e}")


if __name__ == "__main__":
    asyncio.run(run_publisher())
