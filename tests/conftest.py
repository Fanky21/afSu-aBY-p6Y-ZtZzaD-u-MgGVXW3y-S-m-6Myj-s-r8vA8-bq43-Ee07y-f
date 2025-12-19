"""
Test configuration and fixtures for pytest.
"""
import pytest
import asyncio
import os
import sys

# Add aggregator app to path for testing
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'aggregator'))

# Set test environment
os.environ['DATABASE_URL'] = 'postgresql://user:pass@localhost:5432/logdb'
os.environ['REDIS_URL'] = 'redis://localhost:6379'


@pytest.fixture(scope="session")
def event_loop():
    """Create an instance of the default event loop for each test case."""
    loop = asyncio.get_event_loop_policy().new_event_loop()
    yield loop
    loop.close()


@pytest.fixture
def sample_event():
    """Generate a sample event for testing."""
    from datetime import datetime, timezone
    import uuid
    
    return {
        "topic": "test.events",
        "event_id": f"test-{uuid.uuid4().hex[:8]}",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": "test-service",
        "payload": {"message": "Test event", "value": 42}
    }


@pytest.fixture
def sample_events():
    """Generate multiple sample events for batch testing."""
    from datetime import datetime, timezone
    import uuid
    
    events = []
    for i in range(10):
        events.append({
            "topic": f"test.topic{i % 3}",
            "event_id": f"batch-{uuid.uuid4().hex[:8]}",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "source": f"test-service-{i % 2}",
            "payload": {"index": i, "message": f"Test event {i}"}
        })
    return events


@pytest.fixture
def duplicate_events():
    """Generate events with duplicates for dedup testing."""
    from datetime import datetime, timezone
    
    base_event_id = "dup-test-001"
    events = []
    
    # Original event
    events.append({
        "topic": "test.dedup",
        "event_id": base_event_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": "test-service",
        "payload": {"version": 1}
    })
    
    # Duplicate events (same topic + event_id)
    for i in range(4):
        events.append({
            "topic": "test.dedup",
            "event_id": base_event_id,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "source": "test-service",
            "payload": {"version": i + 2}  # Different payload, same ID
        })
    
    return events
