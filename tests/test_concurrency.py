"""
Tests for concurrent processing and race condition prevention.

Tests covered:
1. Multiple workers processing same event
2. Concurrent batch processing
3. Race condition on stats update
4. Atomic upsert behavior
5. Transaction isolation
"""
import pytest
import asyncio
from datetime import datetime, timezone
import uuid
from unittest.mock import AsyncMock, patch, MagicMock
from concurrent.futures import ThreadPoolExecutor

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'aggregator'))


class TestConcurrentProcessing:
    """Test concurrent event processing behavior."""
    
    def test_concurrent_duplicate_detection_simulation(self):
        """
        Simulate concurrent workers attempting to process the same event.
        Only one should succeed due to unique constraint.
        """
        import threading
        
        processed = set()
        lock = threading.Lock()
        results = {"success": 0, "duplicate": 0}
        
        def try_process(topic, event_id, worker_id):
            """Simulate atomic insert with unique constraint."""
            key = (topic, event_id)
            
            # Simulate database unique constraint behavior
            with lock:
                if key not in processed:
                    processed.add(key)
                    results["success"] += 1
                    return True
                else:
                    results["duplicate"] += 1
                    return False
        
        # Multiple workers trying to process same event
        workers = 10
        topic = "test.concurrent"
        event_id = "concurrent-001"
        
        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = [
                executor.submit(try_process, topic, event_id, f"worker-{i}")
                for i in range(workers)
            ]
            for f in futures:
                f.result()
        
        assert results["success"] == 1, "Only one worker should succeed"
        assert results["duplicate"] == workers - 1, "Others should detect duplicate"
    
    def test_concurrent_different_events(self):
        """Test that different events can be processed concurrently."""
        import threading
        
        processed = set()
        lock = threading.Lock()
        success_count = 0
        
        def try_process(topic, event_id):
            nonlocal success_count
            key = (topic, event_id)
            
            with lock:
                if key not in processed:
                    processed.add(key)
                    success_count += 1
                    return True
                return False
        
        events = [(f"topic-{i}", f"event-{i}") for i in range(100)]
        
        with ThreadPoolExecutor(max_workers=10) as executor:
            list(executor.map(lambda e: try_process(*e), events))
        
        assert success_count == 100, "All unique events should be processed"
    
    def test_stats_atomic_increment_simulation(self):
        """
        Simulate atomic stats increment under concurrent updates.
        Uses lock to simulate database atomic UPDATE.
        """
        import threading
        
        class AtomicCounter:
            def __init__(self):
                self.value = 0
                self.lock = threading.Lock()
            
            def increment(self, amount=1):
                """Atomic increment (simulates UPDATE SET count = count + 1)."""
                with self.lock:
                    self.value += amount
                    return self.value
        
        counter = AtomicCounter()
        workers = 50
        increments_per_worker = 100
        
        def do_increments():
            for _ in range(increments_per_worker):
                counter.increment()
        
        with ThreadPoolExecutor(max_workers=workers) as executor:
            list(executor.map(lambda _: do_increments(), range(workers)))
        
        expected = workers * increments_per_worker
        assert counter.value == expected, f"Expected {expected}, got {counter.value}"
    
    def test_race_condition_without_locking(self):
        """
        Demonstrate race condition when not using proper synchronization.
        This test shows WHY we need atomic operations.
        """
        import threading
        
        class UnsafeCounter:
            def __init__(self):
                self.value = 0
            
            def increment_unsafe(self):
                """Non-atomic read-modify-write (demonstrates race condition)."""
                current = self.value  # Read
                # Context switch could happen here
                self.value = current + 1  # Write
        
        counter = UnsafeCounter()
        workers = 50
        increments_per_worker = 1000
        
        def do_increments():
            for _ in range(increments_per_worker):
                counter.increment_unsafe()
        
        threads = [
            threading.Thread(target=do_increments)
            for _ in range(workers)
        ]
        
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        
        expected = workers * increments_per_worker
        # With race conditions, final value is likely less than expected
        # This demonstrates why atomic operations are necessary
        # (We don't assert equality because the race condition is intentional)
        print(f"Unsafe counter: expected {expected}, got {counter.value}")


class TestTransactionIsolation:
    """Test transaction isolation behavior."""
    
    def test_read_committed_simulation(self):
        """
        Simulate READ COMMITTED isolation level behavior.
        Changes are only visible after commit.
        """
        data = {}
        uncommitted = {}
        
        # Transaction 1 starts and inserts (not committed)
        uncommitted["tx1"] = {"key": "value1"}
        
        # Transaction 2 reads - should not see uncommitted data
        visible_to_tx2 = data.copy()
        assert "key" not in visible_to_tx2, "Uncommitted data should not be visible"
        
        # Transaction 1 commits
        data.update(uncommitted.pop("tx1"))
        
        # Now Transaction 2 can see the data
        visible_after_commit = data.copy()
        assert "key" in visible_after_commit, "Committed data should be visible"
    
    def test_unique_constraint_prevents_double_insert(self):
        """
        Simulate unique constraint behavior preventing double inserts.
        This is the core mechanism for idempotent processing.
        """
        table = {}  # Simulates table with unique constraint on (topic, event_id)
        
        def insert_with_conflict(topic, event_id, payload):
            """INSERT ... ON CONFLICT DO NOTHING pattern."""
            key = (topic, event_id)
            if key not in table:
                table[key] = payload
                return True  # Inserted
            return False  # Conflict - not inserted
        
        # First insert succeeds
        result1 = insert_with_conflict("t", "e1", {"v": 1})
        assert result1 is True
        
        # Second insert with same key fails (ON CONFLICT DO NOTHING)
        result2 = insert_with_conflict("t", "e1", {"v": 2})
        assert result2 is False
        
        # Original payload preserved
        assert table[("t", "e1")] == {"v": 1}


class TestWorkerPool:
    """Test worker pool behavior for concurrent processing."""
    
    def test_worker_id_assignment(self):
        """Test that each worker gets a unique ID."""
        worker_ids = set()
        
        for i in range(10):
            worker_id = f"worker-{uuid.uuid4().hex[:8]}"
            assert worker_id not in worker_ids, "Worker ID collision!"
            worker_ids.add(worker_id)
    
    @pytest.mark.asyncio
    async def test_async_concurrent_processing(self):
        """Test asyncio-based concurrent processing."""
        processed = set()
        results = []
        
        async def process_event(topic, event_id):
            key = (topic, event_id)
            if key not in processed:
                processed.add(key)
                await asyncio.sleep(0.01)  # Simulate DB operation
                return {"status": "processed", "key": key}
            return {"status": "duplicate", "key": key}
        
        # Create 20 concurrent tasks, some with duplicate keys
        tasks = []
        for i in range(20):
            topic = f"topic-{i % 5}"
            event_id = f"event-{i % 10}"  # Will create duplicates
            tasks.append(process_event(topic, event_id))
        
        results = await asyncio.gather(*tasks)
        
        processed_count = sum(1 for r in results if r["status"] == "processed")
        duplicate_count = sum(1 for r in results if r["status"] == "duplicate")
        
        # With 20 tasks and partial overlap, we should have some of both
        assert processed_count > 0
        assert duplicate_count > 0
        assert processed_count + duplicate_count == 20
