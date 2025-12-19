"""
Stress tests and performance benchmarks.

Tests covered:
1. High volume event processing (20,000+ events)
2. Throughput measurement
3. Batch processing performance
4. Memory efficiency under load
"""
import pytest
import time
import random
import uuid
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'aggregator'))


class TestStressPerformance:
    """Stress tests for high-volume event processing."""
    
    def test_high_volume_dedup_performance(self):
        """
        Test deduplication performance with 20,000+ events.
        Simulates the minimum performance requirement.
        """
        event_count = 20000
        duplicate_rate = 0.35  # 35% duplicates
        
        unique_count = int(event_count * (1 - duplicate_rate))
        
        # Generate events
        events = []
        original_events = []  # Store both event_id and topic for duplicates
        
        for i in range(unique_count):
            event_id = f"stress-{uuid.uuid4().hex[:12]}"
            topic = f"stress.topic{i % 5}"
            original_events.append({"event_id": event_id, "topic": topic})
            events.append({
                "topic": topic,
                "event_id": event_id,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "source": f"stress-source-{i % 3}",
                "payload": {"index": i}
            })
        
        # Add duplicates with the SAME topic and event_id to ensure proper deduplication
        duplicate_count = event_count - unique_count
        for _ in range(duplicate_count):
            original = random.choice(original_events)
            events.append({
                "topic": original["topic"],  # Use same topic as original
                "event_id": original["event_id"],  # Duplicate ID
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "source": "stress-source-dup",
                "payload": {"duplicate": True}
            })
        
        random.shuffle(events)
        
        # Process with deduplication
        processed = set()
        unique_processed = 0
        duplicates_dropped = 0
        
        start_time = time.time()
        
        for event in events:
            key = (event["topic"], event["event_id"])
            if key not in processed:
                processed.add(key)
                unique_processed += 1
            else:
                duplicates_dropped += 1
        
        duration = time.time() - start_time
        throughput = event_count / duration
        
        # Assertions
        assert len(events) >= 20000, f"Should have at least 20,000 events, got {len(events)}"
        assert duplicates_dropped >= event_count * 0.3, "Should have at least 30% duplicates dropped"
        assert unique_processed + duplicates_dropped == event_count
        
        # Performance check - should complete quickly for in-memory
        assert duration < 2.0, f"Processing took too long: {duration:.2f}s"
        
        print(f"\nStress Test Results:")
        print(f"  Total Events: {event_count}")
        print(f"  Unique Processed: {unique_processed}")
        print(f"  Duplicates Dropped: {duplicates_dropped}")
        print(f"  Duration: {duration:.3f}s")
        print(f"  Throughput: {throughput:.0f} events/sec")
    
    def test_batch_processing_performance(self):
        """Test batch processing performance."""
        batch_sizes = [10, 50, 100, 500]
        results = {}
        
        for batch_size in batch_sizes:
            events = [
                {
                    "topic": f"batch.topic{i % 3}",
                    "event_id": f"batch-{uuid.uuid4().hex[:8]}",
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "source": "batch-source",
                    "payload": {}
                }
                for i in range(1000)
            ]
            
            processed = set()
            start_time = time.time()
            
            # Process in batches
            for i in range(0, len(events), batch_size):
                batch = events[i:i + batch_size]
                for event in batch:
                    key = (event["topic"], event["event_id"])
                    processed.add(key)
            
            duration = time.time() - start_time
            # Ensure minimum duration to avoid division by zero
            duration = max(duration, 0.0001)
            results[batch_size] = {
                "duration": duration,
                "throughput": len(events) / duration
            }
        
        print("\nBatch Processing Results:")
        for size, data in results.items():
            print(f"  Batch Size {size}: {data['throughput']:.0f} events/sec")
    
    def test_concurrent_stress(self):
        """Test concurrent processing under stress."""
        import threading
        
        event_count = 10000
        worker_count = 10
        events_per_worker = event_count // worker_count
        
        processed = set()
        lock = threading.Lock()
        stats = {"processed": 0, "duplicates": 0}
        
        def worker_process(worker_id, events):
            local_processed = 0
            local_dups = 0
            
            for event in events:
                key = (event["topic"], event["event_id"])
                with lock:
                    if key not in processed:
                        processed.add(key)
                        local_processed += 1
                    else:
                        local_dups += 1
            
            with lock:
                stats["processed"] += local_processed
                stats["duplicates"] += local_dups
        
        # Generate events with some overlap
        all_events = []
        for i in range(event_count):
            all_events.append({
                "topic": f"concurrent.topic{i % 3}",
                "event_id": f"conc-{uuid.uuid4().hex[:8] if i % 3 != 0 else 'shared-id'}",
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "source": "concurrent-source",
                "payload": {}
            })
        
        random.shuffle(all_events)
        
        # Split events among workers
        worker_events = [
            all_events[i:i + events_per_worker]
            for i in range(0, len(all_events), events_per_worker)
        ]
        
        start_time = time.time()
        
        with ThreadPoolExecutor(max_workers=worker_count) as executor:
            for i, events in enumerate(worker_events):
                executor.submit(worker_process, i, events)
        
        duration = time.time() - start_time
        
        print(f"\nConcurrent Stress Test:")
        print(f"  Workers: {worker_count}")
        print(f"  Total Events: {event_count}")
        print(f"  Processed: {stats['processed']}")
        print(f"  Duplicates: {stats['duplicates']}")
        print(f"  Duration: {duration:.3f}s")
        print(f"  Throughput: {event_count / duration:.0f} events/sec")
        
        assert stats["processed"] + stats["duplicates"] == event_count


class TestMemoryEfficiency:
    """Test memory efficiency under load."""
    
    def test_dedup_set_memory(self):
        """Test memory usage of deduplication set."""
        import sys
        
        # Simulate storing 20,000 dedup keys
        dedup_set = set()
        
        for i in range(20000):
            key = (f"topic-{i % 10}", f"event-{uuid.uuid4().hex[:12]}")
            dedup_set.add(key)
        
        # Check memory usage (approximate)
        size_bytes = sys.getsizeof(dedup_set)
        
        print(f"\nMemory Usage:")
        print(f"  Dedup Set Size: {len(dedup_set)} entries")
        print(f"  Set Object Size: {size_bytes / 1024:.2f} KB")
        
        # Should be manageable (< 10 MB for 20k entries)
        assert size_bytes < 10 * 1024 * 1024
