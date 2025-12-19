"""
Database connection and operations using asyncpg.
"""
import asyncpg
import logging
from typing import Optional, List, Dict, Any
from contextlib import asynccontextmanager
from datetime import datetime

from .config import get_settings

logger = logging.getLogger(__name__)

# Global connection pool
_pool: Optional[asyncpg.Pool] = None


async def init_db() -> asyncpg.Pool:
    """Initialize database connection pool."""
    global _pool
    settings = get_settings()
    
    logger.info(f"Connecting to database: {settings.database_url.split('@')[1] if '@' in settings.database_url else 'hidden'}")
    
    _pool = await asyncpg.create_pool(
        settings.database_url,
        min_size=settings.db_pool_min_size,
        max_size=settings.db_pool_max_size,
        command_timeout=60,
    )
    
    logger.info("Database connection pool created successfully")
    return _pool


async def close_db():
    """Close database connection pool."""
    global _pool
    if _pool:
        await _pool.close()
        logger.info("Database connection pool closed")
        _pool = None


def get_pool() -> asyncpg.Pool:
    """Get the database connection pool."""
    if _pool is None:
        raise RuntimeError("Database pool not initialized. Call init_db() first.")
    return _pool


@asynccontextmanager
async def get_connection():
    """Get a database connection from the pool."""
    pool = get_pool()
    async with pool.acquire() as conn:
        yield conn


@asynccontextmanager
async def get_transaction():
    """Get a database connection with a transaction."""
    pool = get_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            yield conn


async def check_db_health() -> bool:
    """Check if database is healthy."""
    try:
        pool = get_pool()
        async with pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
        return True
    except Exception as e:
        logger.error(f"Database health check failed: {e}")
        return False


# ============= Event Operations =============

async def insert_event(
    conn: asyncpg.Connection,
    topic: str,
    event_id: str,
    timestamp: datetime,
    source: str,
    payload: Dict[str, Any]
) -> Optional[int]:
    """
    Insert a new event with deduplication using ON CONFLICT.
    
    Returns:
        Event ID if inserted, None if duplicate
    """
    import json
    
    result = await conn.fetchrow("""
        INSERT INTO events (topic, event_id, timestamp, source, payload)
        VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (topic, event_id) DO NOTHING
        RETURNING id
    """, topic, event_id, timestamp, source, json.dumps(payload))
    
    return result['id'] if result else None


async def mark_event_processed(
    conn: asyncpg.Connection,
    topic: str,
    event_id: str,
    worker_id: str
) -> bool:
    """
    Mark an event as processed in the deduplication table.
    Uses unique constraint to prevent double-processing.
    
    Returns:
        True if newly processed, False if already processed (duplicate)
    """
    result = await conn.fetchrow("""
        INSERT INTO processed_events (topic, event_id, worker_id)
        VALUES ($1, $2, $3)
        ON CONFLICT (topic, event_id) DO NOTHING
        RETURNING id
    """, topic, event_id, worker_id)
    
    return result is not None


async def get_events(
    topic: Optional[str] = None,
    limit: int = 100,
    offset: int = 0
) -> List[Dict[str, Any]]:
    """Get events with optional topic filter."""
    import json
    
    async with get_connection() as conn:
        if topic:
            rows = await conn.fetch("""
                SELECT id, topic, event_id, timestamp, source, payload, created_at
                FROM events
                WHERE topic = $1
                ORDER BY timestamp DESC
                LIMIT $2 OFFSET $3
            """, topic, limit, offset)
        else:
            rows = await conn.fetch("""
                SELECT id, topic, event_id, timestamp, source, payload, created_at
                FROM events
                ORDER BY timestamp DESC
                LIMIT $1 OFFSET $2
            """, limit, offset)
        
        return [
            {
                'id': row['id'],
                'topic': row['topic'],
                'event_id': row['event_id'],
                'timestamp': row['timestamp'],
                'source': row['source'],
                'payload': json.loads(row['payload']) if isinstance(row['payload'], str) else row['payload'],
                'created_at': row['created_at']
            }
            for row in rows
        ]


async def get_event_count(topic: Optional[str] = None) -> int:
    """Get total count of events."""
    async with get_connection() as conn:
        if topic:
            return await conn.fetchval(
                "SELECT COUNT(*) FROM events WHERE topic = $1", topic
            )
        return await conn.fetchval("SELECT COUNT(*) FROM events")


async def get_topics() -> List[str]:
    """Get list of unique topics."""
    async with get_connection() as conn:
        rows = await conn.fetch(
            "SELECT DISTINCT topic FROM events ORDER BY topic"
        )
        return [row['topic'] for row in rows]


# ============= Stats Operations =============

async def update_stats(
    conn: asyncpg.Connection,
    received: int = 0,
    unique_processed: int = 0,
    duplicate_dropped: int = 0
):
    """
    Update statistics atomically using SQL increment.
    This prevents lost updates under concurrent access.
    """
    await conn.execute("""
        UPDATE stats
        SET received = received + $1,
            unique_processed = unique_processed + $2,
            duplicate_dropped = duplicate_dropped + $3
        WHERE id = 1
    """, received, unique_processed, duplicate_dropped)


async def get_stats() -> Dict[str, Any]:
    """Get current statistics."""
    async with get_connection() as conn:
        row = await conn.fetchrow(
            "SELECT received, unique_processed, duplicate_dropped, started_at FROM stats WHERE id = 1"
        )
        
        if row:
            return {
                'received': row['received'],
                'unique_processed': row['unique_processed'],
                'duplicate_dropped': row['duplicate_dropped'],
                'started_at': row['started_at']
            }
        
        return {
            'received': 0,
            'unique_processed': 0,
            'duplicate_dropped': 0,
            'started_at': datetime.utcnow()
        }


# ============= Audit Log Operations =============

async def log_audit(
    conn: asyncpg.Connection,
    action: str,
    topic: Optional[str] = None,
    event_id: Optional[str] = None,
    worker_id: Optional[str] = None,
    details: Optional[Dict[str, Any]] = None
):
    """Log an audit entry."""
    import json
    
    await conn.execute("""
        INSERT INTO audit_log (action, topic, event_id, worker_id, details)
        VALUES ($1, $2, $3, $4, $5)
    """, action, topic, event_id, worker_id, json.dumps(details) if details else None)
