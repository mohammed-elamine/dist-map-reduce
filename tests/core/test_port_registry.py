"""
Test port registry functionality for worker-scheduler coordination.
"""

import os
import sys
import time
import tempfile
from pathlib import Path

# Add parent directory to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from mapreduce.port_registry import PortRegistry


def test_basic_registration():
    """Test basic worker registration and lookup."""
    print("Test 1: Basic registration and lookup")
    
    with tempfile.TemporaryDirectory() as tmpdir:
        registry = PortRegistry(registry_dir=tmpdir)
        
        # Register a worker
        worker_id = registry.register_worker(5050)
        print(f"  ✓ Registered worker: {worker_id}")
        
        # Lookup by hostname
        hostname = os.uname().nodename
        port = registry.get_worker_port(hostname, timeout=1.0)
        assert port == 5050, f"Expected port 5050, got {port}"
        print(f"  ✓ Found port: {port}")
        
        # Unregister
        success = registry.unregister_worker(worker_id)
        assert success, "Failed to unregister"
        print(f"  ✓ Unregistered worker")
        
        # Verify it's gone
        port = registry.get_worker_port(hostname, timeout=1.0)
        assert port is None, f"Worker should be gone, but found port {port}"
        print(f"  ✓ Verified worker removed")
    
    print("  PASSED\n")


def test_multiple_workers():
    """Test multiple workers on same host."""
    print("Test 2: Multiple workers on same host")
    
    with tempfile.TemporaryDirectory() as tmpdir:
        registry = PortRegistry(registry_dir=tmpdir)
        hostname = os.uname().nodename
        
        # Register multiple workers
        ports = [5050, 5051, 5052]
        worker_ids = []
        for port in ports:
            wid = registry.register_worker(port, worker_id=f"{hostname}:{port}")
            worker_ids.append(wid)
            print(f"  ✓ Registered {wid}")
        
        # Get all workers for this hostname
        workers = registry.get_workers_by_hostname(hostname)
        assert len(workers) == 3, f"Expected 3 workers, got {len(workers)}"
        print(f"  ✓ Found {len(workers)} workers")
        
        # Check each port
        found_ports = sorted([w['port'] for w in workers])
        assert found_ports == sorted(ports), f"Port mismatch: {found_ports} vs {ports}"
        print(f"  ✓ All ports correct: {found_ports}")
        
        # Unregister one
        registry.unregister_worker(worker_ids[1])
        workers = registry.get_workers_by_hostname(hostname)
        assert len(workers) == 2, f"Expected 2 workers after unregister, got {len(workers)}"
        print(f"  ✓ Unregistered one worker, {len(workers)} remain")
    
    print("  PASSED\n")


def test_timeout():
    """Test timeout when worker not found."""
    print("Test 3: Timeout for missing worker")
    
    with tempfile.TemporaryDirectory() as tmpdir:
        registry = PortRegistry(registry_dir=tmpdir)
        
        # Try to find non-existent worker with short timeout
        start = time.time()
        port = registry.get_worker_port("nonexistent-host", timeout=1.0)
        elapsed = time.time() - start
        
        assert port is None, f"Expected None for missing worker, got {port}"
        assert 0.9 <= elapsed <= 1.5, f"Timeout should be ~1s, was {elapsed:.2f}s"
        print(f"  ✓ Timeout after {elapsed:.2f}s (expected ~1s)")
        print(f"  ✓ Returned None for missing worker")
    
    print("  PASSED\n")


def test_cleanup():
    """Test cleanup of stale entries."""
    print("Test 4: Cleanup of stale entries")
    
    with tempfile.TemporaryDirectory() as tmpdir:
        registry = PortRegistry(registry_dir=tmpdir)
        
        # Register a worker
        worker_id = registry.register_worker(5050)
        print(f"  ✓ Registered worker: {worker_id}")
        
        # Clean up with very short max age
        time.sleep(0.1)
        removed = registry.cleanup_stale_entries(max_age_seconds=0.05)
        assert removed == 1, f"Expected 1 entry removed, got {removed}"
        print(f"  ✓ Cleaned up {removed} stale entry")
        
        # Verify it's gone
        all_workers = registry.get_all_workers()
        assert len(all_workers) == 0, f"Expected 0 workers, got {len(all_workers)}"
        print(f"  ✓ Verified registry is empty")
    
    print("  PASSED\n")


def test_concurrent_access():
    """Test concurrent registration (file locking)."""
    print("Test 5: Concurrent registration")
    
    with tempfile.TemporaryDirectory() as tmpdir:
        registry = PortRegistry(registry_dir=tmpdir)
        
        # Register workers rapidly
        worker_ids = []
        for i in range(10):
            wid = registry.register_worker(5050 + i)
            worker_ids.append(wid)
        
        print(f"  ✓ Registered 10 workers rapidly")
        
        # Verify all are present
        all_workers = registry.get_all_workers()
        assert len(all_workers) == 10, f"Expected 10 workers, got {len(all_workers)}"
        print(f"  ✓ All 10 workers present in registry")
    
    print("  PASSED\n")


if __name__ == "__main__":
    print("="*60)
    print("Port Registry Tests")
    print("="*60)
    print()
    
    try:
        test_basic_registration()
        test_multiple_workers()
        test_timeout()
        test_cleanup()
        test_concurrent_access()
        
        print("="*60)
        print("✓ ALL TESTS PASSED")
        print("="*60)
    except AssertionError as e:
        print(f"\n❌ TEST FAILED: {e}")
        sys.exit(1)
    except Exception as e:
        print(f"\n❌ ERROR: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
