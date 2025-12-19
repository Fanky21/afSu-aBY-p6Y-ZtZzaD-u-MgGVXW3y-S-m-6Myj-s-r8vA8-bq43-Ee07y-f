"""
Redis broker integration for pub/sub messaging.
"""
import asyncio
import json
import logging
from typing import Optional, Callable, Any
import redis.asyncio as redis

from .config import get_settings

logger = logging.getLogger(__name__)

# Global Redis connection
_redis: Optional[redis.Redis] = None


async def init_broker() -> redis.Redis:
    """Initialize Redis connection."""
    global _redis
    settings = get_settings()
    
    logger.info(f"Connecting to Redis broker: {settings.redis_url}")
    
    _redis = redis.from_url(
        settings.redis_url,
        encoding="utf-8",
        decode_responses=True
    )
    
    # Test connection
    await _redis.ping()
    logger.info("Redis broker connected successfully")
    
    return _redis


async def close_broker():
    """Close Redis connection."""
    global _redis
    if _redis:
        await _redis.close()
        logger.info("Redis broker connection closed")
        _redis = None


def get_broker() -> redis.Redis:
    """Get Redis connection."""
    if _redis is None:
        raise RuntimeError("Redis broker not initialized. Call init_broker() first.")
    return _redis


async def check_broker_health() -> bool:
    """Check if Redis broker is healthy."""
    try:
        broker = get_broker()
        await broker.ping()
        return True
    except Exception as e:
        logger.error(f"Broker health check failed: {e}")
        return False


# ============= Pub/Sub Operations =============

EVENTS_CHANNEL = "events:incoming"
EVENTS_QUEUE = "events:queue"


async def publish_to_queue(event_data: dict) -> bool:
    """
    Publish event to Redis queue for processing.
    Uses LPUSH for reliable queue semantics.
    """
    try:
        broker = get_broker()
        await broker.lpush(EVENTS_QUEUE, json.dumps(event_data))
        logger.debug(f"Published event to queue: {event_data.get('event_id', 'unknown')}")
        return True
    except Exception as e:
        logger.error(f"Failed to publish to queue: {e}")
        return False


async def consume_from_queue(timeout: int = 5) -> Optional[dict]:
    """
    Consume event from Redis queue.
    Uses BRPOP for blocking read with timeout.
    """
    try:
        broker = get_broker()
        result = await broker.brpop(EVENTS_QUEUE, timeout=timeout)
        if result:
            _, data = result
            return json.loads(data)
        return None
    except Exception as e:
        logger.error(f"Failed to consume from queue: {e}")
        return None


async def get_queue_length() -> int:
    """Get current queue length."""
    try:
        broker = get_broker()
        return await broker.llen(EVENTS_QUEUE)
    except Exception:
        return 0


# ============= Worker Loop =============

async def start_worker_loop(
    process_callback: Callable[[dict], Any],
    worker_id: str,
    stop_event: Optional[asyncio.Event] = None
):
    """
    Start a worker loop that consumes events from queue.
    
    Args:
        process_callback: Async function to process each event
        worker_id: Identifier for this worker
        stop_event: Event to signal worker shutdown
    """
    logger.info(f"Worker {worker_id} starting...")
    
    while True:
        if stop_event and stop_event.is_set():
            logger.info(f"Worker {worker_id} stopping...")
            break
        
        try:
            event_data = await consume_from_queue(timeout=2)
            if event_data:
                await process_callback(event_data)
        except asyncio.CancelledError:
            logger.info(f"Worker {worker_id} cancelled")
            break
        except Exception as e:
            logger.error(f"Worker {worker_id} error: {e}")
            await asyncio.sleep(1)  # Backoff on error
