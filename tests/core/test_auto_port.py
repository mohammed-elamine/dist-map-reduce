"""
Test auto-port functionality for MapReduce workers.
"""

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from mapreduce.utils import find_available_port, is_port_available
import json
import tempfile


def test_find_available_port():
    """Test finding available ports."""
    print("Testing find_available_port...")
    
    # Test finding a port starting from 5050
    port1 = find_available_port(5050)
    assert port1 is not None, "Should find an available port"
    assert port1 >= 5050, f"Port should be >= 5050, got {port1}"
    print(f"  ✓ Found port: {port1}")
    
    # Test finding multiple sequential ports
    ports = []
    for i in range(5):
        port = find_available_port(5050 + i)
        if port:
            ports.append(port)
    
    assert len(ports) == 5, f"Should find 5 ports, found {len(ports)}"
    print(f"  ✓ Found 5 sequential ports: {ports}")
    
    # Test with custom start port
    port2 = find_available_port(6000)
    assert port2 is not None, "Should find port starting from 6000"
    assert port2 >= 6000, f"Port should be >= 6000, got {port2}"
    print(f"  ✓ Found port starting from 6000: {port2}")


def test_is_port_available():
    """Test checking if a port is available."""
    print("\nTesting is_port_available...")
    
    # Find an available port
    port = find_available_port(5050)
    assert port is not None, "Should find an available port"
    
    # Check if it's available
    available = is_port_available(port)
    assert available, f"Port {port} should be available"
    print(f"  ✓ Port {port} is available: {available}")


def test_config_auto_port():
    """Test config file with auto port."""
    print("\nTesting config with auto port...")
    
    config = {
        "job_name": "TestJob",
        "job_module": "jobs/wordcount_job.py",
        "mapper_function": "mapper",
        "reducer_function": "reducer",
        "input_dir": "data/test",
        "workers": [
            {"host": "localhost", "port": "auto"},
            {"host": "localhost", "port": "auto"},
            {"host": "localhost", "port": 5055}
        ]
    }
    
    # Verify config structure
    assert len(config["workers"]) == 3, "Should have 3 workers"
    assert config["workers"][0]["port"] == "auto", "First worker should use auto port"
    assert config["workers"][1]["port"] == "auto", "Second worker should use auto port"
    assert config["workers"][2]["port"] == 5055, "Third worker should use port 5055"
    print(f"  ✓ Config structure valid")
    
    # Test that auto ports can be resolved
    for worker in config["workers"]:
        if worker["port"] == "auto":
            port = find_available_port(5050)
            assert port is not None, "Should be able to find auto port"
            print(f"  ✓ Auto port for {worker['host']} would be: {port}")


def test_sequential_port_allocation():
    """Test that we can allocate multiple ports sequentially."""
    print("\nTesting sequential port allocation...")
    
    allocated_ports = []
    start_port = 5050
    
    for i in range(10):
        port = find_available_port(start_port)
        if port is None:
            break
        allocated_ports.append(port)
        start_port = port + 1
    
    assert len(allocated_ports) >= 5, f"Should allocate at least 5 ports, got {len(allocated_ports)}"
    
    # Check they are sequential or close
    for i in range(1, len(allocated_ports)):
        diff = allocated_ports[i] - allocated_ports[i-1]
        assert diff >= 1, f"Ports should be sequential, got diff={diff}"
    
    print(f"  ✓ Allocated {len(allocated_ports)} sequential ports: {allocated_ports[:5]}...")


def test_port_exhaustion():
    """Test behavior when ports are exhausted."""
    print("\nTesting port exhaustion handling...")
    
    # Try to find port with very limited range (should return None if exhausted)
    port = find_available_port(start_port=65530, max_tries=10)
    
    # We expect either a valid port or None
    if port is not None:
        assert 65530 <= port <= 65535, f"Port should be in range, got {port}"
        print(f"  ✓ Found high port: {port}")
    else:
        print(f"  ✓ Correctly returned None when ports exhausted")


def run_all_tests():
    """Run all auto-port tests."""
    print("="*60)
    print("Auto-Port Functionality Tests")
    print("="*60)
    
    try:
        test_find_available_port()
        test_is_port_available()
        test_config_auto_port()
        test_sequential_port_allocation()
        test_port_exhaustion()
        
        print("\n" + "="*60)
        print("✅ All tests passed!")
        print("="*60)
        return True
        
    except AssertionError as e:
        print(f"\n❌ Test failed: {e}")
        return False
    except Exception as e:
        print(f"\n❌ Unexpected error: {e}")
        import traceback
        traceback.print_exc()
        return False


if __name__ == "__main__":
    success = run_all_tests()
    sys.exit(0 if success else 1)
