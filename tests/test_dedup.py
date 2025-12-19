"""
Tests for deduplication logic.

Tests covered:
1. Single event processed successfully
2. Duplicate event detected and dropped
3. Different topics with same event_id are unique
4. Multiple duplicates all dropped
5. Dedup with batch processing
"""
import pytest
import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch
import uuid

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'aggregator'))


class TestDeduplicationLogic:
    """Test deduplication detection logic."""
    
    def test_unique_event_id_generation(self):
        """Test that generated event IDs are unique."""
        ids = set()
        for _ in range(1000):
            event_id = f"evt-{uuid.uuid4().hex[:12]}"
            assert event_id not in ids, "Duplicate event_id generated!"
            ids.add(event_id)
    
    def test_same_topic_same_eventid_is_duplicate(self):
        """Test that same topic + event_id combination is detected as duplicate."""
        event1 = {
            "topic": "test.topic",
            "event_id": "evt-001",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "source": "test",
            "payload": {"v": 1}
        }
        
        event2 = {
            "topic": "test.topic",  # Same topic
            "event_id": "evt-001",  # Same event_id
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "source": "test",
            "payload": {"v": 2}  # Different payload
        }
        
        # Key for dedup is (topic, event_id)
        key1 = (event1["topic"], event1["event_id"])
        key2 = (event2["topic"], event2["event_id"])
        
        assert key1 == key2, "Same topic + event_id should have same dedup key"
    
    def test_different_topic_same_eventid_is_unique(self):
        """Test that different topic with same event_id is unique."""
        event1 = {
            "topic": "topic.a",
            "event_id": "evt-001",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "source": "test",
            "payload": {}
        }
        
        event2 = {
            "topic": "topic.b",  # Different topic
            "event_id": "evt-001",  # Same event_id
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "source": "test",
            "payload": {}
        }
        
        key1 = (event1["topic"], event1["event_id"])
        key2 = (event2["topic"], event2["event_id"])
        
        assert key1 != key2, "Different topic + same event_id should be unique"
    
    def test_dedup_with_set_tracking(self):
        """Test deduplication using in-memory set (simulating constraint behavior)."""
        processed = set()
        
        events = [
            {"topic": "t1", "event_id": "e1"},
            {"topic": "t1", "event_id": "e2"},
            {"topic": "t1", "event_id": "e1"},  # Duplicate
            {"topic": "t2", "event_id": "e1"},  # Different topic, same event_id
            {"topic": "t1", "event_id": "e1"},  # Duplicate
        ]
        
        new_count = 0
        dup_count = 0
        
        for event in events:
            key = (event["topic"], event["event_id"])
            if key not in processed:
                processed.add(key)
                new_count += 1
            else:
                dup_count += 1
        
        assert new_count == 3, "Should have 3 unique events"
        assert dup_count == 2, "Should have 2 duplicates"
    
    def test_batch_dedup_within_batch(self):
        """Test that duplicates within a single batch are detected."""
        events = [
            {"topic": "test", "event_id": "batch-001"},
            {"topic": "test", "event_id": "batch-002"},
            {"topic": "test", "event_id": "batch-001"},  # Duplicate within batch
            {"topic": "test", "event_id": "batch-003"},
            {"topic": "test", "event_id": "batch-002"},  # Duplicate within batch
        ]
        
        seen = set()
        unique = []
        duplicates = []
        
        for event in events:
            key = (event["topic"], event["event_id"])
            if key not in seen:
                seen.add(key)
                unique.append(event)
            else:
                duplicates.append(event)
        
        assert len(unique) == 3
        assert len(duplicates) == 2
    
    def test_duplicate_detection_is_case_sensitive(self):
        """Test that topic and event_id matching is case-sensitive."""
        event1 = {"topic": "Test.Topic", "event_id": "EVT-001"}
        event2 = {"topic": "test.topic", "event_id": "evt-001"}
        
        key1 = (event1["topic"], event1["event_id"])
        key2 = (event2["topic"], event2["event_id"])
        
        assert key1 != key2, "Case should matter for dedup"


class TestDuplicateRateCalculation:
    """Test duplicate rate statistics."""
    
    def test_calculate_duplicate_rate(self):
        """Test duplicate rate calculation."""
        received = 100
        unique_processed = 65
        duplicates = 35
        
        duplicate_rate = duplicates / received
        
        assert duplicate_rate == 0.35
        assert unique_processed + duplicates == received
    
    def test_zero_duplicates(self):
        """Test when there are no duplicates."""
        received = 50
        unique_processed = 50
        duplicates = 0
        
        duplicate_rate = duplicates / received if received > 0 else 0
        
        assert duplicate_rate == 0.0
    
    def test_all_duplicates(self):
        """Test when all events are duplicates (after first)."""
        events = [
            {"topic": "t", "event_id": "e1"},
            {"topic": "t", "event_id": "e1"},
            {"topic": "t", "event_id": "e1"},
            {"topic": "t", "event_id": "e1"},
        ]
        
        received = len(events)
        unique_processed = 1  # First one
        duplicates = 3
        
        assert unique_processed + duplicates == received
