"""
Pydantic models for event schema validation and API responses.
"""
from datetime import datetime
from typing import Any, Dict, List, Optional
from pydantic import BaseModel, Field, field_validator
import uuid


class EventPayload(BaseModel):
    """Flexible payload for event data."""
    class Config:
        extra = "allow"


class Event(BaseModel):
    """
    Event model representing a log event in the Pub-Sub system.
    
    Attributes:
        topic: Category/channel for the event
        event_id: Unique identifier (collision-resistant)
        timestamp: ISO8601 timestamp when event occurred
        source: Origin service/component
        payload: Arbitrary JSON data
    """
    topic: str = Field(..., min_length=1, max_length=255, description="Event topic/channel")
    event_id: str = Field(..., min_length=1, max_length=255, description="Unique event identifier")
    timestamp: datetime = Field(..., description="Event timestamp in ISO8601 format")
    source: str = Field(..., min_length=1, max_length=255, description="Event source/origin")
    payload: Dict[str, Any] = Field(default_factory=dict, description="Event payload data")

    @field_validator('event_id')
    @classmethod
    def validate_event_id(cls, v: str) -> str:
        """Ensure event_id is not empty and trimmed."""
        v = v.strip()
        if not v:
            raise ValueError("event_id cannot be empty")
        return v

    @field_validator('topic')
    @classmethod
    def validate_topic(cls, v: str) -> str:
        """Ensure topic is valid."""
        v = v.strip()
        if not v:
            raise ValueError("topic cannot be empty")
        # Allow alphanumeric, dots, dashes, underscores
        import re
        if not re.match(r'^[\w\.\-]+$', v):
            raise ValueError("topic must contain only alphanumeric characters, dots, dashes, or underscores")
        return v


class BatchPublishRequest(BaseModel):
    """Request model for batch event publishing."""
    events: List[Event] = Field(..., min_length=1, max_length=1000, description="List of events to publish")


class PublishResponse(BaseModel):
    """Response model for publish endpoints."""
    success: bool
    message: str
    received: int = 0
    processed: int = 0
    duplicates: int = 0
    errors: List[str] = Field(default_factory=list)


class EventResponse(BaseModel):
    """Response model for single event."""
    id: int
    topic: str
    event_id: str
    timestamp: datetime
    source: str
    payload: Dict[str, Any]
    created_at: datetime


class EventListResponse(BaseModel):
    """Response model for event list."""
    events: List[EventResponse]
    total: int
    topic: Optional[str] = None


class StatsResponse(BaseModel):
    """Response model for statistics endpoint."""
    received: int
    unique_processed: int
    duplicate_dropped: int
    topics: List[str]
    uptime_seconds: float
    started_at: datetime
    workers: int


class HealthResponse(BaseModel):
    """Response model for health check."""
    status: str
    database: str
    broker: str
    timestamp: datetime
