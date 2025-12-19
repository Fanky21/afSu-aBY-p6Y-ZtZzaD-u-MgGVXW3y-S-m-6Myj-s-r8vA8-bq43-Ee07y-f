"""
Idempotent consumer with deduplication and transaction support.
"""
import asyncio
import logging
import json
import uuid
from datetime import datetime
from typing import Optional, Dict, Any, List

from .database import (
    get_pool, get_transaction, insert_event, mark_event_processed,
    update_stats, log_audit
)
from .models import Event

logger = logging.getLogger(__name__)


class IdempotentConsumer:
    """
    Consumer that processes events exactly once using deduplication.
    
    Key features:
    - Unique constraint on (topic, event_id) prevents double-processing
    - Transaction ensures atomicity of insert + dedup + stats update
    - Multiple workers can run concurrently without race conditions
    """
    
    def __init__(self, worker_id: Optional[str] = None):
        self.worker_id = worker_id or f"worker-{uuid.uuid4().hex[:8]}"
        self.processed_count = 0
        self.duplicate_count = 0
        logger.info(f"Initialized IdempotentConsumer with worker_id: {self.worker_id}")
    
    async def process_event(self, event: Event) -> Dict[str, Any]:
        """
        Process a single event with idempotency guarantee.
        
        Uses transaction to ensure:
        1. Check if event was already processed (via unique constraint)
        2. Insert event into events table
        3. Update statistics atomically
        4. Log audit entry
        
        Returns:
            Dict with processing result (processed/duplicate/error)
        """
        pool = get_pool()
        
        async with pool.acquire() as conn:
            async with conn.transaction():
                # Try to mark event as processed (deduplication check)
                # Uses INSERT ... ON CONFLICT DO NOTHING with unique constraint
                is_new = await mark_event_processed(
                    conn,
                    event.topic,
                    event.event_id,
                    self.worker_id
                )
                
                if is_new:
                    # Event is new - process it
                    event_db_id = await insert_event(
                        conn,
                        event.topic,
                        event.event_id,
                        event.timestamp,
                        event.source,
                        event.payload
                    )
                    
                    # Update stats atomically (received + unique)
                    await update_stats(conn, received=1, unique_processed=1)
                    
                    # Audit log
                    await log_audit(
                        conn,
                        action="EVENT_PROCESSED",
                        topic=event.topic,
                        event_id=event.event_id,
                        worker_id=self.worker_id,
                        details={"db_id": event_db_id}
                    )
                    
                    self.processed_count += 1
                    logger.debug(f"[{self.worker_id}] Processed event: {event.topic}/{event.event_id}")
                    
                    return {
                        "status": "processed",
                        "event_id": event.event_id,
                        "topic": event.topic,
                        "db_id": event_db_id
                    }
                else:
                    # Event is duplicate - skip processing
                    await update_stats(conn, received=1, duplicate_dropped=1)
                    
                    # Audit log for duplicate
                    await log_audit(
                        conn,
                        action="DUPLICATE_DROPPED",
                        topic=event.topic,
                        event_id=event.event_id,
                        worker_id=self.worker_id
                    )
                    
                    self.duplicate_count += 1
                    logger.debug(f"[{self.worker_id}] Duplicate dropped: {event.topic}/{event.event_id}")
                    
                    return {
                        "status": "duplicate",
                        "event_id": event.event_id,
                        "topic": event.topic
                    }
    
    async def process_batch(self, events: List[Event]) -> Dict[str, Any]:
        """
        Process a batch of events.
        
        Each event is processed individually within its own transaction
        to ensure partial success is possible (some events may be duplicates).
        
        For atomic batch (all-or-nothing), use process_batch_atomic().
        """
        results = {
            "processed": 0,
            "duplicates": 0,
            "errors": 0,
            "details": []
        }
        
        for event in events:
            try:
                result = await self.process_event(event)
                if result["status"] == "processed":
                    results["processed"] += 1
                else:
                    results["duplicates"] += 1
                results["details"].append(result)
            except Exception as e:
                logger.error(f"Error processing event {event.event_id}: {e}")
                results["errors"] += 1
                results["details"].append({
                    "status": "error",
                    "event_id": event.event_id,
                    "error": str(e)
                })
        
        return results
    
    async def process_batch_atomic(self, events: List[Event]) -> Dict[str, Any]:
        """
        Process a batch of events atomically (all-or-nothing).
        
        If any event fails validation or processing, the entire batch is rolled back.
        Duplicates within the batch are handled gracefully.
        """
        pool = get_pool()
        results = {
            "processed": 0,
            "duplicates": 0,
            "errors": [],
            "success": True
        }
        
        async with pool.acquire() as conn:
            async with conn.transaction():
                for event in events:
                    try:
                        is_new = await mark_event_processed(
                            conn,
                            event.topic,
                            event.event_id,
                            self.worker_id
                        )
                        
                        if is_new:
                            await insert_event(
                                conn,
                                event.topic,
                                event.event_id,
                                event.timestamp,
                                event.source,
                                event.payload
                            )
                            await update_stats(conn, received=1, unique_processed=1)
                            results["processed"] += 1
                            self.processed_count += 1
                        else:
                            await update_stats(conn, received=1, duplicate_dropped=1)
                            results["duplicates"] += 1
                            self.duplicate_count += 1
                    except Exception as e:
                        logger.error(f"Batch atomic error on {event.event_id}: {e}")
                        results["errors"].append(f"{event.event_id}: {str(e)}")
                        results["success"] = False
                        raise  # Rollback entire transaction
        
        return results
    
    def get_stats(self) -> Dict[str, Any]:
        """Get worker-specific statistics."""
        return {
            "worker_id": self.worker_id,
            "processed_count": self.processed_count,
            "duplicate_count": self.duplicate_count
        }


# Global consumer instance (can be replaced with worker pool)
_consumers: Dict[str, IdempotentConsumer] = {}


def get_consumer(worker_id: Optional[str] = None) -> IdempotentConsumer:
    """Get or create a consumer instance."""
    if worker_id is None:
        worker_id = f"worker-{uuid.uuid4().hex[:8]}"
    
    if worker_id not in _consumers:
        _consumers[worker_id] = IdempotentConsumer(worker_id)
    
    return _consumers[worker_id]


def get_all_consumers() -> List[IdempotentConsumer]:
    """Get all active consumers."""
    return list(_consumers.values())
