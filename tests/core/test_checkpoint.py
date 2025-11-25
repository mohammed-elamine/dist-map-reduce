#!/usr/bin/env python3
"""
Test script for experiment checkpoint system.
"""

import os
import sys
import tempfile
import shutil
from mapreduce.checkpoint import ExperimentCheckpoint, create_checkpoint_for_run

def test_checkpoint_creation():
    """Test creating a checkpoint."""
    print("Test 1: Creating checkpoint...")
    
    # Use job_config_local.json for testing
    config_path = "job_config_local.json"
    
    if not os.path.exists(config_path):
        print(f"✗ Config file not found: {config_path}")
        return False
    
    try:
        checkpoint_path = create_checkpoint_for_run(
            config_path,
            notes="Test checkpoint creation"
        )
        print(f"✓ Checkpoint created: {checkpoint_path}")
        
        # Verify files exist
        required_files = ["config.json", "job_module.py", "metadata.json", "README.md"]
        for fname in required_files:
            fpath = os.path.join(checkpoint_path, fname)
            if not os.path.exists(fpath):
                print(f"✗ Missing file: {fname}")
                return False
        
        print(f"✓ All required files present")
        return True
    except Exception as e:
        print(f"✗ Failed: {e}")
        return False

def test_checkpoint_verification():
    """Test checkpoint verification."""
    print("\nTest 2: Verifying checkpoint...")
    
    checkpoint = ExperimentCheckpoint()
    checkpoints = checkpoint.list_checkpoints()
    
    if not checkpoints:
        print("✗ No checkpoints found")
        return False
    
    checkpoint_id = checkpoints[0]['checkpoint_id']
    print(f"  Verifying: {checkpoint_id}")
    
    valid = checkpoint.verify_checkpoint(checkpoint_id)
    if valid:
        print(f"✓ Checkpoint is valid")
        return True
    else:
        print(f"✗ Checkpoint verification failed")
        return False

def test_checkpoint_restoration():
    """Test checkpoint restoration."""
    print("\nTest 3: Restoring checkpoint...")
    
    checkpoint = ExperimentCheckpoint()
    checkpoints = checkpoint.list_checkpoints()
    
    if not checkpoints:
        print("✗ No checkpoints found")
        return False
    
    checkpoint_id = checkpoints[0]['checkpoint_id']
    print(f"  Restoring: {checkpoint_id}")
    
    # Create temp directory for restoration
    temp_dir = tempfile.mkdtemp()
    
    try:
        restored = checkpoint.restore_checkpoint(checkpoint_id, temp_dir)
        print(f"✓ Restored to {temp_dir}")
        print(f"  Config: {os.path.basename(restored['config'])}")
        print(f"  Job Module: {os.path.basename(restored['job_module'])}")
        
        # Cleanup
        shutil.rmtree(temp_dir)
        return True
    except Exception as e:
        print(f"✗ Failed: {e}")
        if os.path.exists(temp_dir):
            shutil.rmtree(temp_dir)
        return False

def test_checkpoint_listing():
    """Test listing checkpoints."""
    print("\nTest 4: Listing checkpoints...")
    
    checkpoint = ExperimentCheckpoint()
    checkpoints = checkpoint.list_checkpoints()
    
    if not checkpoints:
        print("⚠ No checkpoints found (this is OK if first run)")
        return True
    
    print(f"✓ Found {len(checkpoints)} checkpoint(s):")
    for cp in checkpoints[:3]:  # Show first 3
        print(f"  • {cp['checkpoint_id']}")
        print(f"    Job: {cp['job_name']}, Created: {cp['created_at']}")
    
    return True

def main():
    """Run all tests."""
    print("="*60)
    print("Experiment Checkpoint System - Test Suite")
    print("="*60)
    
    tests = [
        test_checkpoint_creation,
        test_checkpoint_verification,
        test_checkpoint_restoration,
        test_checkpoint_listing
    ]
    
    passed = 0
    failed = 0
    
    for test_func in tests:
        try:
            if test_func():
                passed += 1
            else:
                failed += 1
        except Exception as e:
            print(f"✗ Test crashed: {e}")
            failed += 1
    
    print("\n" + "="*60)
    print(f"Results: {passed} passed, {failed} failed")
    print("="*60)
    
    return failed == 0

if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)
