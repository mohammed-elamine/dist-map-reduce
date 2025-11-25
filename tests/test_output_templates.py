#!/usr/bin/env python3
"""
Test script for output directory template resolution.

This script validates the template system without running a full MapReduce job.
"""

import sys
import os
import json
from datetime import datetime

# Add parent directory to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from mapreduce.scheduler import MapReduceScheduler

def test_template_resolution():
    """Test various template patterns."""
    
    print("="*70)
    print("OUTPUT DIRECTORY TEMPLATE TESTS")
    print("="*70)
    
    test_cases = [
        {
            "name": "Basic timestamp",
            "template": "outputs/${job_name}/${timestamp}",
            "expected_pattern": r"outputs/TestJob/\d{8}_\d{6}$"
        },
        {
            "name": "Custom date format",
            "template": "results/${job_name}/${timestamp:%Y-%m-%d_%H%M%S}",
            "expected_pattern": r"results/TestJob/\d{4}-\d{2}-\d{2}_\d{6}$"
        },
        {
            "name": "Hierarchical date",
            "template": "archive/${timestamp:%Y}/${timestamp:%B}/${job_name}",
            "expected_pattern": r"archive/\d{4}/\w+/TestJob$"
        },
        {
            "name": "Config file variable",
            "template": "outputs/${config_file}/${job_name}/${timestamp}",
            "expected_pattern": r"outputs/test_config/TestJob/\d{8}_\d{6}$"
        },
        {
            "name": "Input dir variable",
            "template": "results/${input_dir}/${job_name}/${timestamp:%Y%m%d}",
            "expected_pattern": r"results/test_input/TestJob/\d{8}$"
        },
    ]
    
    # Create a minimal test config
    test_config = {
        "job_name": "TestJob",
        "job_module": "jobs/wordcount_job.py",
        "input_dir": "test_input",
        "is_remote": False,
        "workers": [
            {"host": "localhost", "port": 5050}
        ]
    }
    
    # Save test config temporarily
    config_path = "/tmp/test_config.json"
    with open(config_path, 'w') as f:
        json.dump(test_config, f)
    
    print()
    passed = 0
    failed = 0
    
    for i, test in enumerate(test_cases, 1):
        print(f"\nTest {i}: {test['name']}")
        print(f"  Template: {test['template']}")
        
        # Update config with template
        test_config["output_dir"] = test['template']
        with open(config_path, 'w') as f:
            json.dump(test_config, f)
        
        try:
            # Create minimal scheduler (will fail on validation but template should resolve)
            scheduler = MapReduceScheduler.__new__(MapReduceScheduler)
            scheduler.config_file = config_path
            scheduler.config = test_config
            scheduler.job_name = test_config["job_name"]
            scheduler.input_dir = test_config["input_dir"]
            scheduler.is_remote = test_config["is_remote"]
            
            # Resolve template
            workspace_dir = os.path.dirname(os.path.abspath(__file__))
            resolved = scheduler._resolve_output_dir_template(test['template'], workspace_dir)
            
            print(f"  ✓ Resolved: {resolved}")
            
            # Check if pattern matches (handle both absolute and relative paths)
            # Extract the relative part if it's an absolute path
            import re
            if os.path.isabs(resolved):
                # Get the relative part from workspace_dir
                workspace_dir_path = os.path.dirname(os.path.abspath(__file__))
                if resolved.startswith(workspace_dir_path):
                    relative_part = os.path.relpath(resolved, workspace_dir_path)
                else:
                    relative_part = resolved
            else:
                relative_part = resolved
            
            if re.match(test['expected_pattern'], relative_part):
                print(f"  ✓ Matches expected pattern")
                passed += 1
            else:
                print(f"  ✗ Does not match pattern: {test['expected_pattern']}")
                print(f"     Got relative path: {relative_part}")
                failed += 1
                
        except Exception as e:
            print(f"  ✗ Error: {e}")
            failed += 1
    
    # Test error cases
    print("\n" + "="*70)
    print("ERROR HANDLING TESTS")
    print("="*70)
    
    error_cases = [
        {
            "name": "Unresolved variable",
            "template": "outputs/${unknown_var}/${timestamp}",
            "expected_error": "Unresolved template variables"
        },
        {
            "name": "Invalid datetime format (causes strftime error)",
            "template": "outputs/${job_name}/${timestamp:%}",
            "expected_error": "Invalid datetime format"
        },
        {
            "name": "Command substitution (forbidden)",
            "template": "outputs/$(whoami)/data",
            "expected_error": "Invalid template syntax"
        },
        {
            "name": "Dunder access (forbidden)",
            "template": "outputs/${__import__}",
            "expected_error": "Invalid template syntax"
        },
    ]
    
    for i, test in enumerate(error_cases, 1):
        print(f"\nError Test {i}: {test['name']}")
        print(f"  Template: {test['template']}")
        
        try:
            scheduler = MapReduceScheduler.__new__(MapReduceScheduler)
            scheduler.config_file = config_path
            scheduler.config = test_config
            scheduler.job_name = test_config["job_name"]
            scheduler.input_dir = test_config["input_dir"]
            scheduler.is_remote = test_config["is_remote"]
            
            workspace_dir = os.path.dirname(os.path.abspath(__file__))
            resolved = scheduler._resolve_output_dir_template(test['template'], workspace_dir)
            
            print(f"  ✗ Expected error but got: {resolved}")
            failed += 1
            
        except ValueError as e:
            error_msg = str(e)
            if test['expected_error'] in error_msg:
                print(f"  ✓ Correctly raised error: {error_msg}")
                passed += 1
            else:
                print(f"  ✗ Wrong error message: {error_msg}")
                failed += 1
        except Exception as e:
            print(f"  ✗ Unexpected exception: {e}")
            failed += 1
    
    # Cleanup
    try:
        os.remove(config_path)
    except:
        pass
    
    # Summary
    print("\n" + "="*70)
    print(f"RESULTS: {passed} passed, {failed} failed")
    print("="*70)
    
    return failed == 0

if __name__ == "__main__":
    success = test_template_resolution()
    sys.exit(0 if success else 1)
