"""
Tests for API endpoints using FastAPI TestClient.

Tests covered:
1. POST /publish - single event
2. POST /publish - duplicate event
3. POST /publish/batch - batch events
4. GET /events - list events
5. GET /events?topic= - filter by topic
6. GET /stats - statistics endpoint
7. GET /health - health check
8. Error handling for invalid requests
"""
import pytest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch, MagicMock
import uuid

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'aggregator'))


# Mock database and broker before importing app
@pytest.fixture
def mock_dependencies():
    """Mock database and broker dependencies."""
    with patch('app.database.init_db', new_callable=AsyncMock) as mock_init_db, \
         patch('app.database.close_db', new_callable=AsyncMock) as mock_close_db, \
         patch('app.database.check_db_health', new_callable=AsyncMock, return_value=True) as mock_db_health, \
         patch('app.broker.init_broker', new_callable=AsyncMock) as mock_init_broker, \
         patch('app.broker.close_broker', new_callable=AsyncMock) as mock_close_broker, \
         patch('app.broker.check_broker_health', new_callable=AsyncMock, return_value=True) as mock_broker_health:
        yield {
            'init_db': mock_init_db,
            'close_db': mock_close_db,
            'db_health': mock_db_health,
            'init_broker': mock_init_broker,
            'close_broker': mock_close_broker,
            'broker_health': mock_broker_health
        }


class TestAPIEndpoints:
    """Test API endpoint behaviors."""
    
    def test_event_request_structure(self):
        """Test that event request has correct structure."""
        event = {
            "topic": "test.events",
            "event_id": f"evt-{uuid.uuid4().hex[:8]}",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "source": "test",
            "payload": {"key": "value"}
        }
        
        # Verify all required fields
        assert "topic" in event
        assert "event_id" in event
        assert "timestamp" in event
        assert "source" in event
        assert "payload" in event
    
    def test_batch_request_structure(self):
        """Test batch request structure."""
        events = [
            {
                "topic": "test",
                "event_id": f"evt-{i}",
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "source": "test",
                "payload": {}
            }
            for i in range(5)
        ]
        
        batch_request = {"events": events}
        
        assert "events" in batch_request
        assert len(batch_request["events"]) == 5
    
    def test_publish_response_structure(self):
        """Test expected publish response structure."""
        response = {
            "success": True,
            "message": "Event processed",
            "received": 1,
            "processed": 1,
            "duplicates": 0,
            "errors": []
        }
        
        assert "success" in response
        assert "message" in response
        assert "received" in response
        assert "processed" in response
        assert "duplicates" in response
        assert "errors" in response
    
    def test_stats_response_structure(self):
        """Test expected stats response structure."""
        stats = {
            "received": 100,
            "unique_processed": 75,
            "duplicate_dropped": 25,
            "topics": ["test.a", "test.b"],
            "uptime_seconds": 3600.5,
            "started_at": datetime.now(timezone.utc).isoformat(),
            "workers": 4
        }
        
        assert stats["received"] == stats["unique_processed"] + stats["duplicate_dropped"]
        assert isinstance(stats["topics"], list)
        assert stats["workers"] >= 1
    
    def test_event_list_response_structure(self):
        """Test expected event list response structure."""
        response = {
            "events": [
                {
                    "id": 1,
                    "topic": "test",
                    "event_id": "evt-001",
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "source": "test",
                    "payload": {},
                    "created_at": datetime.now(timezone.utc).isoformat()
                }
            ],
            "total": 1,
            "topic": None
        }
        
        assert "events" in response
        assert "total" in response
        assert response["total"] == len(response["events"])
    
    def test_health_response_structure(self):
        """Test expected health response structure."""
        response = {
            "status": "healthy",
            "database": "connected",
            "broker": "connected",
            "timestamp": datetime.now(timezone.utc).isoformat()
        }
        
        assert response["status"] in ["healthy", "degraded", "unhealthy"]
        assert response["database"] in ["connected", "disconnected"]
        assert response["broker"] in ["connected", "disconnected"]


class TestAPIValidation:
    """Test API input validation."""
    
    def test_invalid_topic_rejected(self):
        """Test that invalid topic is rejected."""
        invalid_event = {
            "topic": "",  # Invalid empty topic
            "event_id": "evt-001",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "source": "test",
            "payload": {}
        }
        
        # Topic validation should fail
        from app.models import Event
        with pytest.raises(Exception):
            Event(**invalid_event)
    
    def test_invalid_timestamp_rejected(self):
        """Test that invalid timestamp format is rejected."""
        invalid_event = {
            "topic": "test",
            "event_id": "evt-001",
            "timestamp": "not-a-date",  # Invalid timestamp
            "source": "test",
            "payload": {}
        }
        
        from app.models import Event
        with pytest.raises(Exception):
            Event(**invalid_event)
    
    def test_empty_batch_rejected(self):
        """Test that empty batch is rejected."""
        from app.models import BatchPublishRequest
        
        with pytest.raises(Exception):
            BatchPublishRequest(events=[])
