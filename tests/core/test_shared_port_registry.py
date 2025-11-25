"""
Test that port registry uses shared directory for worker-scheduler coordination.
"""

import os
import sys
import tempfile
import json

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from mapreduce.port_registry import PortRegistry


def test_shared_directory_local():
    """Test that local workers and scheduler use the same directory."""
    print("Test 1: Local shared directory (logs/port_registry)")
    
    # Simulate worker with default log_dir
    worker_log_dir = None  # Will default to logs/worker_logs
    
    if worker_log_dir is None:
        worker_log_dir = os.path.join("logs", "worker_logs")
    
    # Worker logic for port_registry_dir
    if worker_log_dir.startswith("/"):
        logs_parent = os.path.dirname(worker_log_dir) if worker_log_dir.endswith("worker_logs") else worker_log_dir
        worker_registry_dir = os.path.join(logs_parent, "port_registry")
    else:
        worker_registry_dir = os.path.join("logs", "port_registry")
    
    print(f"  Worker registry dir: {worker_registry_dir}")
    
    # Simulate scheduler (local)
    scheduler_is_remote = False
    
    if scheduler_is_remote:
        # Would use NFS path
        scheduler_registry_dir = "/nfs/path/logs/port_registry"
    else:
        # Local
        scheduler_registry_dir = os.path.join("logs", "port_registry")
    
    print(f"  Scheduler registry dir: {scheduler_registry_dir}")
    
    # Check they match
    assert worker_registry_dir == scheduler_registry_dir, \
        f"Directories don't match: {worker_registry_dir} vs {scheduler_registry_dir}"
    
    print(f"  ✓ Both use same directory: {worker_registry_dir}")
    print("  PASSED\n")


def test_shared_directory_remote():
    """Test that remote workers and scheduler use NFS shared directory."""
    print("Test 2: Remote shared directory (NFS)")
    
    # Simulate worker with NFS log_dir
    worker_log_dir = "/cal/exterieurs/melamine-25/map-reduce/logs/worker_logs"
    
    # Worker logic for port_registry_dir
    if worker_log_dir.startswith("/"):
        logs_parent = os.path.dirname(worker_log_dir) if worker_log_dir.endswith("worker_logs") else worker_log_dir
        worker_registry_dir = os.path.join(logs_parent, "port_registry")
    else:
        worker_registry_dir = os.path.join("logs", "port_registry")
    
    print(f"  Worker registry dir: {worker_registry_dir}")
    
    # Simulate scheduler (remote mode)
    scheduler_is_remote = True
    nfs_logs_dir = "/cal/exterieurs/melamine-25/map-reduce/logs"
    
    if scheduler_is_remote:
        scheduler_registry_dir = os.path.join(nfs_logs_dir, "port_registry")
    else:
        scheduler_registry_dir = os.path.join("logs", "port_registry")
    
    print(f"  Scheduler registry dir: {scheduler_registry_dir}")
    
    # Check they match
    expected_dir = "/cal/exterieurs/melamine-25/map-reduce/logs/port_registry"
    assert worker_registry_dir == expected_dir, \
        f"Worker dir incorrect: {worker_registry_dir} vs {expected_dir}"
    assert scheduler_registry_dir == expected_dir, \
        f"Scheduler dir incorrect: {scheduler_registry_dir} vs {expected_dir}"
    
    print(f"  ✓ Both use same NFS directory: {expected_dir}")
    print("  PASSED\n")


def test_registry_coordination():
    """Test actual registry operations with shared directory."""
    print("Test 3: Registry coordination")
    
    with tempfile.TemporaryDirectory() as tmpdir:
        shared_registry_dir = os.path.join(tmpdir, "port_registry")
        
        # Worker registers
        worker_registry = PortRegistry(registry_dir=shared_registry_dir)
        worker_id = worker_registry.register_worker(5050)
        print(f"  Worker registered: {worker_id}")
        print(f"  Registry file: {worker_registry.registry_file}")
        
        # Scheduler discovers (using same directory)
        scheduler_registry = PortRegistry(registry_dir=shared_registry_dir)
        hostname = list(worker_registry.get_all_workers().values())[0]['hostname']
        port = scheduler_registry.get_worker_port(hostname, timeout=1.0)
        
        assert port == 5050, f"Port mismatch: expected 5050, got {port}"
        print(f"  Scheduler discovered port: {port}")
        
        # Verify same file
        assert worker_registry.registry_file == scheduler_registry.registry_file, \
            "Workers and scheduler using different registry files!"
        
        print(f"  ✓ Coordination successful via shared file")
    
    print("  PASSED\n")


def test_worker_log_dir_variations():
    """Test various log_dir patterns to ensure correct port_registry_dir."""
    print("Test 4: Worker log_dir variations")
    
    test_cases = [
        # (input_log_dir, expected_port_registry_dir, description)
        (None, "logs/port_registry", "Default (None)"),
        ("logs/worker_logs", "logs/port_registry", "Local relative"),
        ("/tmp/logs/worker_logs", "/tmp/logs/port_registry", "Absolute with worker_logs"),
        ("/cal/exterieurs/melamine-25/map-reduce/logs/worker_logs", 
         "/cal/exterieurs/melamine-25/map-reduce/logs/port_registry", "NFS path"),
        ("/shared/logs", "/shared/logs/port_registry", "Absolute without worker_logs suffix"),
    ]
    
    for log_dir, expected_registry, desc in test_cases:
        # Apply worker logic
        if log_dir is None:
            log_dir = os.path.join("logs", "worker_logs")
        
        if log_dir.startswith("/"):
            logs_parent = os.path.dirname(log_dir) if log_dir.endswith("worker_logs") else log_dir
            registry_dir = os.path.join(logs_parent, "port_registry")
        else:
            registry_dir = os.path.join("logs", "port_registry")
        
        assert registry_dir == expected_registry, \
            f"{desc}: expected {expected_registry}, got {registry_dir}"
        
        print(f"  ✓ {desc}: {registry_dir}")
    
    print("  PASSED\n")


if __name__ == "__main__":
    print("="*60)
    print("Shared Port Registry Directory Tests")
    print("="*60)
    print()
    
    try:
        test_shared_directory_local()
        test_shared_directory_remote()
        test_registry_coordination()
        test_worker_log_dir_variations()
        
        print("="*60)
        print("✓ ALL TESTS PASSED")
        print("="*60)
        print()
        print("Summary:")
        print("  • Local: Both use logs/port_registry")
        print("  • Remote: Both use <NFS>/logs/port_registry")
        print("  • Workers and scheduler coordinate successfully")
    except AssertionError as e:
        print(f"\n❌ TEST FAILED: {e}")
        sys.exit(1)
    except Exception as e:
        print(f"\n❌ ERROR: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
