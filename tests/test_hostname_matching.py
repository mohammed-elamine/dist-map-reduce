"""
Test hostname normalization and matching for port registry.
"""

import os
import sys
import socket
import tempfile

# Add parent directory to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from mapreduce.port_registry import PortRegistry


def test_normalize_hostname():
    """Test hostname normalization."""
    print("Test 1: Hostname normalization")
    
    # Get actual hostname
    actual_hostname = socket.gethostname()
    short_hostname = actual_hostname.split('.')[0]
    
    # Test localhost aliases normalize to actual hostname
    assert PortRegistry._normalize_hostname("localhost") == actual_hostname
    assert PortRegistry._normalize_hostname("127.0.0.1") == actual_hostname
    assert PortRegistry._normalize_hostname("0.0.0.0") == actual_hostname
    print(f"  ✓ localhost/127.0.0.1/0.0.0.0 → {actual_hostname}")
    
    # Test FQDN normalization (remove domain)
    assert PortRegistry._normalize_hostname("tp-1a201-00.enst.fr") == "tp-1a201-00"
    assert PortRegistry._normalize_hostname("worker1.example.com") == "worker1"
    print(f"  ✓ FQDN normalized to short name")
    
    # Test short hostname stays as-is
    assert PortRegistry._normalize_hostname("tp-1a201-00") == "tp-1a201-00"
    assert PortRegistry._normalize_hostname("worker1") == "worker1"
    print(f"  ✓ Short hostnames preserved")
    
    print("  PASSED\n")


def test_hostname_matching():
    """Test hostname matching logic."""
    print("Test 2: Hostname matching")
    
    # Get actual hostname
    actual_hostname = socket.gethostname()
    short_hostname = actual_hostname.split('.')[0]
    
    # Test localhost matches actual hostname
    assert PortRegistry._hostnames_match("localhost", actual_hostname)
    assert PortRegistry._hostnames_match("127.0.0.1", actual_hostname)
    assert PortRegistry._hostnames_match("0.0.0.0", actual_hostname)
    print(f"  ✓ localhost matches {actual_hostname}")
    
    # Test FQDN matches short hostname
    assert PortRegistry._hostnames_match("tp-1a201-00", "tp-1a201-00.enst.fr")
    assert PortRegistry._hostnames_match("tp-1a201-00.enst.fr", "tp-1a201-00")
    assert PortRegistry._hostnames_match("worker1", "worker1.example.com")
    print(f"  ✓ Short hostname matches FQDN")
    
    # Test exact matches
    assert PortRegistry._hostnames_match("tp-1a201-00", "tp-1a201-00")
    assert PortRegistry._hostnames_match(actual_hostname, actual_hostname)
    print(f"  ✓ Exact matches work")
    
    # Test non-matches
    assert not PortRegistry._hostnames_match("tp-1a201-00", "tp-1a201-01")
    assert not PortRegistry._hostnames_match("worker1", "worker2")
    print(f"  ✓ Different hostnames don't match")
    
    # Test case insensitivity
    assert PortRegistry._hostnames_match("Worker1", "worker1")
    assert PortRegistry._hostnames_match("TP-1A201-00", "tp-1a201-00")
    print(f"  ✓ Case insensitive matching")
    
    print("  PASSED\n")


def test_localhost_discovery():
    """Test worker discovery with localhost."""
    print("Test 3: Localhost worker discovery")
    
    with tempfile.TemporaryDirectory() as tmpdir:
        registry = PortRegistry(registry_dir=tmpdir)
        
        # Worker registers with actual hostname
        actual_hostname = socket.gethostname()
        worker_id = registry.register_worker(5050)
        print(f"  Worker registered as: {worker_id}")
        
        # Scheduler looks up with "localhost"
        port = registry.get_worker_port("localhost", timeout=1.0)
        assert port == 5050, f"Expected port 5050, got {port}"
        print(f"  ✓ Scheduler found worker via 'localhost' → port {port}")
        
        # Also test with 127.0.0.1
        port = registry.get_worker_port("127.0.0.1", timeout=1.0)
        assert port == 5050, f"Expected port 5050, got {port}"
        print(f"  ✓ Scheduler found worker via '127.0.0.1' → port {port}")
        
        # Also test with actual hostname
        port = registry.get_worker_port(actual_hostname, timeout=1.0)
        assert port == 5050, f"Expected port 5050, got {port}"
        print(f"  ✓ Scheduler found worker via '{actual_hostname}' → port {port}")
    
    print("  PASSED\n")


def test_fqdn_discovery():
    """Test worker discovery with FQDN vs short hostname."""
    print("Test 4: FQDN worker discovery")
    
    with tempfile.TemporaryDirectory() as tmpdir:
        registry = PortRegistry(registry_dir=tmpdir)
        
        # Simulate worker on TP machine registering with FQDN
        worker_id = registry.register_worker(5050, worker_id="tp-1a201-00.enst.fr:5050")
        
        # Manually set the hostname in registry (simulating remote worker)
        registry_data = registry._read_registry()
        registry_data["tp-1a201-00.enst.fr:5050"]["hostname"] = "tp-1a201-00.enst.fr"
        registry._write_registry(registry_data)
        
        print(f"  Worker registered as: tp-1a201-00.enst.fr:5050")
        
        # Scheduler looks up with short hostname
        port = registry.get_worker_port("tp-1a201-00", timeout=1.0)
        assert port == 5050, f"Expected port 5050, got {port}"
        print(f"  ✓ Scheduler found worker via 'tp-1a201-00' → port {port}")
        
        # Also test with FQDN
        port = registry.get_worker_port("tp-1a201-00.enst.fr", timeout=1.0)
        assert port == 5050, f"Expected port 5050, got {port}"
        print(f"  ✓ Scheduler found worker via 'tp-1a201-00.enst.fr' → port {port}")
    
    print("  PASSED\n")


def test_multiple_workers_localhost():
    """Test multiple workers on localhost."""
    print("Test 5: Multiple workers on localhost")
    
    with tempfile.TemporaryDirectory() as tmpdir:
        registry = PortRegistry(registry_dir=tmpdir)
        actual_hostname = socket.gethostname()
        
        # Register multiple workers
        registry.register_worker(5050)
        registry.register_worker(5051)
        registry.register_worker(5052)
        print(f"  Registered 3 workers on {actual_hostname}")
        
        # Get all workers by localhost
        workers = registry.get_workers_by_hostname("localhost")
        assert len(workers) == 3, f"Expected 3 workers, got {len(workers)}"
        print(f"  ✓ Found {len(workers)} workers via 'localhost'")
        
        # Check ports
        ports = sorted([w['port'] for w in workers])
        assert ports == [5050, 5051, 5052]
        print(f"  ✓ All ports correct: {ports}")
        
        # Also test with actual hostname
        workers = registry.get_workers_by_hostname(actual_hostname)
        assert len(workers) == 3
        print(f"  ✓ Found {len(workers)} workers via '{actual_hostname}'")
    
    print("  PASSED\n")


def test_mixed_hostnames():
    """Test mixed local and remote hostnames."""
    print("Test 6: Mixed local and remote hostnames")
    
    with tempfile.TemporaryDirectory() as tmpdir:
        registry = PortRegistry(registry_dir=tmpdir)
        actual_hostname = socket.gethostname()
        
        # Register local worker
        registry.register_worker(5050)
        print(f"  Registered local worker: {actual_hostname}:5050")
        
        # Manually add remote workers
        registry_data = registry._read_registry()
        registry_data["tp-1a201-00.enst.fr:5050"] = {
            "hostname": "tp-1a201-00.enst.fr",
            "port": 5050,
            "registered_at": 1234567890.0,
            "pid": 99999
        }
        registry_data["tp-1a201-01.enst.fr:5050"] = {
            "hostname": "tp-1a201-01.enst.fr",
            "port": 5050,
            "registered_at": 1234567890.0,
            "pid": 99998
        }
        registry._write_registry(registry_data)
        print(f"  Added 2 remote workers: tp-1a201-00, tp-1a201-01")
        
        # Find local worker
        port = registry.get_worker_port("localhost", timeout=1.0)
        assert port == 5050
        print(f"  ✓ Found local worker via 'localhost'")
        
        # Find remote workers
        port = registry.get_worker_port("tp-1a201-00", timeout=1.0)
        assert port == 5050
        print(f"  ✓ Found remote worker 'tp-1a201-00'")
        
        port = registry.get_worker_port("tp-1a201-01.enst.fr", timeout=1.0)
        assert port == 5050
        print(f"  ✓ Found remote worker 'tp-1a201-01.enst.fr'")
        
        # Get all workers
        all_workers = registry.get_all_workers()
        assert len(all_workers) == 3
        print(f"  ✓ Total workers: {len(all_workers)}")
    
    print("  PASSED\n")


if __name__ == "__main__":
    print("="*60)
    print("Hostname Normalization and Matching Tests")
    print("="*60)
    print()
    
    try:
        test_normalize_hostname()
        test_hostname_matching()
        test_localhost_discovery()
        test_fqdn_discovery()
        test_multiple_workers_localhost()
        test_mixed_hostnames()
        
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
