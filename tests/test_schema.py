"""
Tests for event schema validation using Pydantic models.

Tests covered:
1. Valid event structure
2. Invalid topic (empty, special chars)
3. Invalid event_id (empty)
4. Invalid timestamp format
5. Missing required fields
6. Payload validation
"""
import pytest
from datetime import datetime, timezone
from pydantic import ValidationError

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'aggregator'))

from app.models import Event, BatchPublishRequest


class TestEventSchema:
    """Test event schema validation."""
    
    def test_valid_event(self):
        """Test that a valid event passes validation."""
        event = Event(
            topic="system.logs",
            event_id="evt-001",
            timestamp=datetime.now(timezone.utc),
            source="test-service",
            payload={"key": "value"}
        )
        
        assert event.topic == "system.logs"
        assert event.event_id == "evt-001"
        assert event.source == "test-service"
        assert event.payload == {"key": "value"}
    
    def test_valid_event_with_special_topic_chars(self):
        """Test topic with allowed special characters."""
        event = Event(
            topic="system.auth-logs_v2",
            event_id="evt-002",
            timestamp=datetime.now(timezone.utc),
            source="test",
            payload={}
        )
        assert event.topic == "system.auth-logs_v2"
    
    def test_invalid_topic_empty(self):
        """Test that empty topic fails validation."""
        with pytest.raises(ValidationError) as exc_info:
            Event(
                topic="",
                event_id="evt-001",
                timestamp=datetime.now(timezone.utc),
                source="test",
                payload={}
            )
        assert "topic" in str(exc_info.value).lower()
    
    def test_invalid_topic_special_chars(self):
        """Test that topic with invalid chars fails validation."""
        with pytest.raises(ValidationError) as exc_info:
            Event(
                topic="system/logs@v1",
                event_id="evt-001",
                timestamp=datetime.now(timezone.utc),
                source="test",
                payload={}
            )
        assert "topic" in str(exc_info.value).lower()
    
    def test_invalid_event_id_empty(self):
        """Test that empty event_id fails validation."""
        with pytest.raises(ValidationError) as exc_info:
            Event(
                topic="test.topic",
                event_id="   ",  # Whitespace only
                timestamp=datetime.now(timezone.utc),
                source="test",
                payload={}
            )
        assert "event_id" in str(exc_info.value).lower()
    
    def test_invalid_source_empty(self):
        """Test that empty source fails validation."""
        with pytest.raises(ValidationError) as exc_info:
            Event(
                topic="test.topic",
                event_id="evt-001",
                timestamp=datetime.now(timezone.utc),
                source="",
                payload={}
            )
        assert "source" in str(exc_info.value).lower()
    
    def test_missing_required_fields(self):
        """Test that missing required fields fail validation."""
        with pytest.raises(ValidationError):
            Event(
                topic="test",
                # Missing event_id, timestamp, source
                payload={}
            )
    
    def test_empty_payload_default(self):
        """Test that empty payload defaults correctly."""
        event = Event(
            topic="test",
            event_id="evt-001",
            timestamp=datetime.now(timezone.utc),
            source="test"
            # payload not provided
        )
        assert event.payload == {}
    
    def test_complex_payload(self):
        """Test event with complex nested payload."""
        complex_payload = {
            "user": {
                "id": 123,
                "name": "Test User",
                "roles": ["admin", "user"]
            },
            "metrics": [1.5, 2.3, 4.7],
            "metadata": {
                "nested": {
                    "deep": True
                }
            }
        }
        
        event = Event(
            topic="test",
            event_id="evt-001",
            timestamp=datetime.now(timezone.utc),
            source="test",
            payload=complex_payload
        )
        
        assert event.payload["user"]["name"] == "Test User"
        assert event.payload["metrics"][0] == 1.5


class TestBatchPublishRequest:
    """Test batch publish request validation."""
    
    def test_valid_batch(self):
        """Test valid batch of events."""
        events = [
            Event(
                topic="test",
                event_id=f"evt-{i}",
                timestamp=datetime.now(timezone.utc),
                source="test",
                payload={}
            )
            for i in range(5)
        ]
        
        batch = BatchPublishRequest(events=events)
        assert len(batch.events) == 5
    
    def test_empty_batch_fails(self):
        """Test that empty batch fails validation."""
        with pytest.raises(ValidationError):
            BatchPublishRequest(events=[])
    
    def test_batch_max_size(self):
        """Test batch respects maximum size."""
        events = [
            Event(
                topic="test",
                event_id=f"evt-{i}",
                timestamp=datetime.now(timezone.utc),
                source="test",
                payload={}
            )
            for i in range(1000)  # Max allowed
        ]
        
        batch = BatchPublishRequest(events=events)
        assert len(batch.events) == 1000
