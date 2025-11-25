# MapReduce Tests

Organized test suite for the distributed MapReduce framework.

## Structure

```
tests/
├── core/                   # Core functionality tests
│   ├── test_checkpoint.py          # Experiment checkpointing
│   ├── test_port_registry.py       # Port registry (single worker)
│   ├── test_shared_port_registry.py # Port registry (shared/NFS)
│   ├── test_auto_port.py           # Auto port binding
│   └── test_remote_registry.py     # Remote registry access
│
├── deployment/             # Deployment system tests
│   ├── test_empty_pools_handling.py  # Empty pool handling
│   └── test_fault_tolerant_launch.py # Fault-tolerant worker launch
│
├── jobs/                   # Job-specific tests
│   └── test_multilang_wordcount.py  # Multi-language wordcount
│
└── Root-level tests        # System-level functionality
    ├── test_partitioning.py         # Key partitioning (MD5-based)
    ├── test_file_partitioning.py    # File distribution
    ├── test_hostname_matching.py    # Hostname resolution
    └── test_output_templates.py     # Output path templates
```

## Running Tests

### All Tests
```bash
# Using Python directly
python tests/core/test_checkpoint.py
python tests/test_partitioning.py

# Or with pytest (if installed)
pip install pytest
pytest tests/
```

### By Category
```bash
# Core functionality
python tests/core/test_port_registry.py
python tests/core/test_checkpoint.py

# Deployment
python tests/deployment/test_empty_pools_handling.py

# Jobs
python tests/jobs/test_multilang_wordcount.py

# System tests
python tests/test_partitioning.py
python tests/test_file_partitioning.py
```

## Test Categories

### Core Tests (`core/`)

**Port Registry & Worker Coordination:**
- `test_port_registry.py` - Basic worker registration/lookup
- `test_shared_port_registry.py` - NFS-shared registry
- `test_auto_port.py` - Automatic port selection
- `test_remote_registry.py` - Remote worker registry access

**Experiment Management:**
- `test_checkpoint.py` - Checkpoint creation/verification

### Deployment Tests (`deployment/`)

**Configuration:**
- `test_empty_pools_handling.py` - Handle missing worker pools gracefully

**Worker Management:**
- `test_fault_tolerant_launch.py` - Fault-tolerant worker startup

### Job Tests (`jobs/`)

**WordCount Variations:**
- `test_multilang_wordcount.py` - Multi-language support (Russian, mixed text)

### System Tests (Root Level)

**Data Distribution:**
- `test_partitioning.py` - MD5-based key partitioning for reducers
- `test_file_partitioning.py` - Size-aware file distribution to workers

**Configuration:**
- `test_hostname_matching.py` - Hostname resolution (FQDN, short names, localhost)
- `test_output_templates.py` - Dynamic output path generation

## Test Coverage

**Core Functionality:** ✅
- Port registry and service discovery
- Experiment checkpointing
- Worker coordination

**Deployment:** ✅
- Configuration handling
- Worker pool management

**Data Distribution:** ✅
- File partitioning
- Key partitioning
- Load balancing

**Configuration:** ✅
- Hostname resolution
- Template processing
- Error handling

## Adding New Tests

### Test Structure
```python
"""
Test description
"""

import sys
import os

# Add project to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from mapreduce.module import Class


def test_feature():
    """Test specific feature."""
    print("Test: Feature name")
    
    # Setup
    # ...
    
    # Test
    # ...
    
    # Verify
    assert result == expected
    print("✓ Test passed")


if __name__ == "__main__":
    test_feature()
```

### Categories

**Add to `core/`:** Tests for scheduler, worker, port registry, checkpoints

**Add to `deployment/`:** Tests for deployer, worker manager, orchestrator

**Add to `jobs/`:** Tests for specific job implementations

**Add to root:** Tests for system-wide features (partitioning, config, etc.)

## See Also

- [Architecture](../docs/ARCHITECTURE.md) - System design
- [Installation](../docs/INSTALLATION.md) - Setup guide
- [Quickstart](../docs/QUICKSTART.md) - Running the system
