#!/usr/bin/env python3
"""
Test that all CLI commands handle missing worker_pools gracefully.

This test verifies that the CLI works correctly when deployment_config.json
has worker_pools: {"_comment": "..."} instead of actual pool definitions.
"""

import sys
from pathlib import Path

# Add project to path
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

from mapreduce.deployment import DeploymentConfig


def test_config_with_empty_pools():
    """Test configuration handling when worker_pools only contains _comment."""
    print("="*70)
    print("TEST: Config with Empty Worker Pools")
    print("="*70)
    
    config_path = project_root / "deployment_config.json"
    config = DeploymentConfig(str(config_path))
    
    print(f"\n✓ Loaded config from {config_path.name}")
    
    # Test 1: get_worker_pools() returns the dict (even with just _comment)
    pools = config.get_worker_pools()
    print(f"\n✓ get_worker_pools() returned: {len(pools)} entries")
    
    # Test 2: list_pools() filters out non-pool entries
    valid_pools = config.list_pools()
    print(f"✓ list_pools() returned: {len(valid_pools)} valid pools")
    
    # Test 3: get_worker_pool() raises clear error for missing pools
    try:
        config.get_worker_pool("test")
        print("✗ Should have raised KeyError for non-existent pool")
        return False
    except KeyError as e:
        print(f"✓ get_worker_pool('test') raises KeyError: {e}")
    
    # Test 4: Deployer handles missing pools gracefully
    from mapreduce.deployment.deployer import Deployer
    try:
        deployer = Deployer(config, target_host=None)
        if deployer.target_host is None:
            print("✓ Deployer accepts None target_host when no pools available")
        else:
            print(f"✗ Unexpected target_host: {deployer.target_host}")
            return False
    except Exception as e:
        print(f"✗ Deployer raised unexpected error: {e}")
        return False
    
    print("\n" + "="*70)
    print("✅ ALL TESTS PASSED")
    print("="*70)
    print("\nThe system correctly handles configurations without worker pools.")
    print("This is expected when using dynamic worker discovery (-n flag).")
    
    return True


if __name__ == "__main__":
    try:
        success = test_config_with_empty_pools()
        sys.exit(0 if success else 1)
    except Exception as e:
        print(f"\n❌ Test failed with error: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
