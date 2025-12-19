"""
Pub-Sub Log Aggregator - Main FastAPI Application

This is the main entry point for the aggregator service.
It provides REST API endpoints for publishing and querying events
with idempotent processing and deduplication.
"""
import asyncio
import logging
import sys
from datetime import datetime, timezone
from typing import Optional, List
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from .config import get_settings
from .models import (
    Event, BatchPublishRequest, PublishResponse,
    EventResponse, EventListResponse, StatsResponse, HealthResponse
)
from .database import (
    init_db, close_db, check_db_health,
    get_events, get_event_count, get_topics, get_stats
)
from .broker import init_broker, close_broker, check_broker_health, publish_to_queue
from .consumer import get_consumer, get_all_consumers, IdempotentConsumer

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger(__name__)

settings = get_settings()

# Application start time for uptime calculation
app_start_time: Optional[datetime] = None

# Background workers
background_workers: List[asyncio.Task] = []
stop_event = asyncio.Event()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan manager - handles startup and shutdown."""
    global app_start_time
    
    # Startup
    logger.info("=" * 50)
    logger.info(f"Starting {settings.app_name} v{settings.app_version}")
    logger.info("=" * 50)
    
    try:
        # Initialize database
        await init_db()
        logger.info("Database initialized")
        
        # Initialize broker
        await init_broker()
        logger.info("Broker initialized")
        
        app_start_time = datetime.now(timezone.utc)
        logger.info(f"Application started at {app_start_time.isoformat()}")
        
    except Exception as e:
        logger.error(f"Startup failed: {e}")
        raise
    
    yield  # Application runs here
    
    # Shutdown
    logger.info("Shutting down...")
    stop_event.set()
    
    # Cancel background workers
    for worker in background_workers:
        worker.cancel()
        try:
            await worker
        except asyncio.CancelledError:
            pass
    
    await close_broker()
    await close_db()
    logger.info("Shutdown complete")


# Create FastAPI app
app = FastAPI(
    title=settings.app_name,
    version=settings.app_version,
    description="Distributed Pub-Sub Log Aggregator with Idempotent Consumer and Deduplication",
    lifespan=lifespan
)

# CORS middleware (for local development)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ============= Health Endpoints =============

@app.get("/health", response_model=HealthResponse, tags=["Health"])
async def health_check():
    """
    Health check endpoint for liveness/readiness probes.
    Returns status of database and broker connections.
    """
    db_healthy = await check_db_health()
    broker_healthy = await check_broker_health()
    
    status = "healthy" if (db_healthy and broker_healthy) else "degraded"
    
    return HealthResponse(
        status=status,
        database="connected" if db_healthy else "disconnected",
        broker="connected" if broker_healthy else "disconnected",
        timestamp=datetime.now(timezone.utc)
    )


@app.get("/", tags=["Health"])
async def root():
    """Root endpoint - basic info."""
    return {
        "service": settings.app_name,
        "version": settings.app_version,
        "status": "running",
        "endpoints": {
            "publish": "POST /publish",
            "events": "GET /events",
            "stats": "GET /stats",
            "health": "GET /health"
        }
    }


# ============= Publish Endpoints =============

@app.post("/publish", response_model=PublishResponse, tags=["Events"])
async def publish_event(event: Event):
    """
    Publish a single event for processing.
    
    The event will be processed idempotently - if an event with the same
    (topic, event_id) was already processed, it will be marked as duplicate.
    
    **Idempotency**: Safe to retry. Duplicate events are detected and dropped.
    
    **Transaction**: Processing is atomic - either fully processed or not at all.
    """
    logger.info(f"Received event: topic={event.topic}, event_id={event.event_id}")
    
    try:
        consumer = get_consumer()
        result = await consumer.process_event(event)
        
        is_duplicate = result["status"] == "duplicate"
        
        return PublishResponse(
            success=True,
            message="Event processed" if not is_duplicate else "Duplicate event dropped",
            received=1,
            processed=0 if is_duplicate else 1,
            duplicates=1 if is_duplicate else 0
        )
    except Exception as e:
        logger.error(f"Error processing event: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/publish/batch", response_model=PublishResponse, tags=["Events"])
async def publish_batch(request: BatchPublishRequest):
    """
    Publish a batch of events for processing.
    
    Each event is processed individually with idempotency guarantee.
    Partial success is allowed - some events may be duplicates or fail.
    
    **Idempotency**: Each event in the batch is checked independently.
    
    **Transaction**: Each event is processed in its own transaction.
    """
    logger.info(f"Received batch of {len(request.events)} events")
    
    try:
        consumer = get_consumer()
        result = await consumer.process_batch(request.events)
        
        return PublishResponse(
            success=result["errors"] == 0,
            message=f"Batch processed: {result['processed']} new, {result['duplicates']} duplicates",
            received=len(request.events),
            processed=result["processed"],
            duplicates=result["duplicates"],
            errors=[d.get("error", "") for d in result["details"] if d.get("status") == "error"]
        )
    except Exception as e:
        logger.error(f"Error processing batch: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/publish/batch/atomic", response_model=PublishResponse, tags=["Events"])
async def publish_batch_atomic(request: BatchPublishRequest):
    """
    Publish a batch of events atomically (all-or-nothing).
    
    If any event fails (except for duplicates), the entire batch is rolled back.
    Use this for transactional consistency when all events must succeed together.
    
    **Idempotency**: Duplicates within the batch are handled gracefully.
    
    **Transaction**: All events are processed in a single transaction.
    """
    logger.info(f"Received atomic batch of {len(request.events)} events")
    
    try:
        consumer = get_consumer()
        result = await consumer.process_batch_atomic(request.events)
        
        return PublishResponse(
            success=result["success"],
            message="Batch committed atomically" if result["success"] else "Batch rolled back",
            received=len(request.events),
            processed=result["processed"],
            duplicates=result["duplicates"],
            errors=result["errors"]
        )
    except Exception as e:
        logger.error(f"Atomic batch failed (rolled back): {e}")
        raise HTTPException(
            status_code=400,
            detail=f"Batch rolled back due to error: {str(e)}"
        )


# ============= Query Endpoints =============

@app.get("/events", response_model=EventListResponse, tags=["Events"])
async def list_events(
    topic: Optional[str] = Query(None, description="Filter by topic"),
    limit: int = Query(100, ge=1, le=1000, description="Maximum events to return"),
    offset: int = Query(0, ge=0, description="Offset for pagination")
):
    """
    List processed events with optional topic filter.
    
    Returns only unique events that have been successfully processed.
    Duplicates are not included in the results.
    """
    try:
        events = await get_events(topic=topic, limit=limit, offset=offset)
        total = await get_event_count(topic=topic)
        
        return EventListResponse(
            events=[EventResponse(**e) for e in events],
            total=total,
            topic=topic
        )
    except Exception as e:
        logger.error(f"Error listing events: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/stats", response_model=StatsResponse, tags=["Statistics"])
async def get_statistics():
    """
    Get aggregator statistics.
    
    Returns:
    - received: Total events received (including duplicates)
    - unique_processed: Events successfully processed (unique)
    - duplicate_dropped: Duplicate events that were dropped
    - topics: List of unique topics
    - uptime_seconds: Service uptime
    - workers: Number of active worker instances
    """
    try:
        stats = await get_stats()
        topics = await get_topics()
        consumers = get_all_consumers()
        
        uptime = 0.0
        if app_start_time:
            uptime = (datetime.now(timezone.utc) - app_start_time).total_seconds()
        
        return StatsResponse(
            received=stats["received"],
            unique_processed=stats["unique_processed"],
            duplicate_dropped=stats["duplicate_dropped"],
            topics=topics,
            uptime_seconds=uptime,
            started_at=stats["started_at"],
            workers=len(consumers) if consumers else 1
        )
    except Exception as e:
        logger.error(f"Error getting stats: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/topics", tags=["Events"])
async def list_topics():
    """List all unique topics that have events."""
    try:
        topics = await get_topics()
        return {"topics": topics, "count": len(topics)}
    except Exception as e:
        logger.error(f"Error listing topics: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# ============= Error Handlers =============

@app.exception_handler(Exception)
async def global_exception_handler(request, exc):
    """Global exception handler for unhandled errors."""
    logger.error(f"Unhandled error: {exc}")
    return JSONResponse(
        status_code=500,
        content={"detail": "Internal server error", "error": str(exc)}
    )
