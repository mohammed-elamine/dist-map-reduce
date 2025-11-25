"""
Test remote port registry access through workers.
"""

import os
import sys
import json
import time
import threading
import socket
from pathlib import Path

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from mapreduce.port_registry import PortRegistry
from mapreduce.worker import MapReduceWorker


def test_remote_registry_access():
    """
    Test that scheduler can read remote registry by querying a worker.
    
    Simulates:
    1. Worker registers in local registry
    2. Scheduler (remote) queries worker for registry contents
    3. Scheduler gets full registry data
    """
    print("\n" + "="*70)
    print("TEST: Remote Port Registry Access")
    print("="*70)
    
    # Setup test directory
    test_dir = Path("test_temp_registry")
    test_dir.mkdir(exist_ok=True)
    registry_dir = test_dir / "port_registry"
    
    try:
        # Step 1: Create worker with local registry (simulating remote worker)
        print("\n[1] Starting worker with local registry...")
        worker_registry = PortRegistry(registry_dir=str(registry_dir), is_remote=False)
        
        # Start worker in background thread
        worker = MapReduceWorker(port=0, auto_port=True, registry_dir=str(registry_dir))
        
        def run_worker():
            worker.run()
        
        worker_thread = threading.Thread(target=run_worker, daemon=True)
        worker_thread.start()
        
        # Wait for worker to start and register
        time.sleep(1)
        
        # Verify worker registered
        local_registry = worker_registry.get_all_workers()
        print(f"✓ Worker registered locally: {len(local_registry)} worker(s)")
        for worker_id, info in local_registry.items():
            print(f"  - {worker_id}: {info['hostname']}:{info['port']}")
        
        assert len(local_registry) > 0, "Worker should be registered"
        
        # Get worker's actual port
        worker_info = next(iter(local_registry.values()))
        worker_host = worker_info['hostname']
        worker_port = worker_info['port']
        
        # Step 2: Create remote registry (simulating scheduler on different machine)
        print(f"\n[2] Creating remote registry (simulating scheduler)...")
        # Remote registry will query the worker for registry contents
        remote_registry = PortRegistry(registry_dir=str(registry_dir), is_remote=True)
        
        # Step 3: Query remote registry - should get data from worker
        print(f"\n[3] Querying remote registry via worker at {worker_host}:{worker_port}...")
        remote_workers = remote_registry.get_all_workers()
        
        print(f"✓ Remote query successful: {len(remote_workers)} worker(s) found")
        for worker_id, info in remote_workers.items():
            print(f"  - {worker_id}: {info['hostname']}:{info['port']}")
        
        # Verify remote and local registries match
        assert len(remote_workers) == len(local_registry), "Remote should see same workers as local"
        assert remote_workers == local_registry, "Remote and local registry contents should match"
        
        # Step 4: Test get_workers_by_hostname through remote registry
        print(f"\n[4] Testing get_workers_by_hostname on remote registry...")
        hostname_workers = remote_registry.get_workers_by_hostname(worker_host)
        print(f"✓ Found {len(hostname_workers)} worker(s) on {worker_host}")
        
        assert len(hostname_workers) > 0, "Should find workers by hostname"
        
        print("\n" + "="*70)
        print("✓ ALL TESTS PASSED")
        print("="*70)
        
    finally:
        # Cleanup
        print("\n[Cleanup] Removing test directory...")
        import shutil
        if test_dir.exists():
            shutil.rmtree(test_dir)
        print("✓ Cleanup complete")


if __name__ == "__main__":
    test_remote_registry_access()
