# Performance-Based Worker Discovery

## Overview

The dynamic worker discovery system automatically selects the best-performing machines from the Telecom Paris infrastructure (596 machines). Instead of simply picking machines with zero active sessions, the system evaluates hardware capabilities and current load to optimize MapReduce job performance.

## How It Works

### 1. Machine Performance Metrics

When discovering workers, the system collects three key metrics via a single SSH call:

```bash
echo $(who | wc -l);nproc;grep MemTotal /proc/meminfo | awk '{print $2}'
```

- **CPU Cores**: Number of CPU cores (`nproc`)
- **RAM**: Total memory in GB (`/proc/meminfo`)
- **Active Sessions**: Number of logged-in users (`who | wc -l`)

### 2. Scoring Algorithm

Each machine receives a priority score based on weighted criteria:

```python
cpu_score = 100 / max(cpu_cores, 1)       # Lower = more powerful
ram_score = 100 / max(ram_gb, 1)          # Lower = more memory
session_score = sessions * sessions * 10  # Quadratic penalty for active users

priority_score = (cpu_score * 0.4) + (ram_score * 0.4) + (session_score * 0.2)
```

**Weight Distribution**:
- **40% CPU**: Cores matter most for parallel MapReduce tasks
- **40% RAM**: Memory-intensive operations benefit from more RAM
- **20% Sessions**: Active users impact performance but less critical

**Lower score = higher priority**

### 3. Selection Strategy

Machines are sorted by priority score, combining:
1. **Availability**: Machines with no active sessions naturally score lower
2. **Performance**: High-spec machines (64 cores, 128GB RAM) score lower than weak ones
3. **Load**: Active sessions add quadratic penalty to discourage overloaded machines

**Example**: A powerful machine (64c/128GB) with 1 session may still outperform a weak machine (4c/8GB) with 0 sessions for compute-heavy MapReduce jobs.

## Usage

### Basic Discovery

```bash
# Discover 10 best machines
python mapreduce_cli.py discover -n 10
```

**Output Example**:
```
Selected workers (sorted by: performance + session count):
#    Machine            CPU      RAM      Sessions   Score   
──────────────────────────────────────────────────────────────
1    🟢 tp-1a201-31       64c      128GB    0          1.34
2    🟢 tp-1a203-14       64c      128GB    0          1.34
3    🟢 tp-2a216-22       32c      64GB     0          2.69
4    🟢 tp-3a308-05       16c      32GB     0          5.39
5    🟢 tp-1a201-08       8c       16GB     0          10.78

Backup workers:
6    🟡 tp-4a412-11       64c      128GB    1          11.34
7    🟡 tp-5a509-18       32c      64GB     1          12.69

Note: Scoring combines CPU (40%), RAM (40%), sessions (20%) - Lower score = higher priority
```

### Integrated Workflow

```bash
# Launch workers on best machines
python mapreduce_cli.py launch -n 5

# Run complete job with automatic discovery
python mapreduce_cli.py run -n 8 configs/job_config.json
```

## Technical Details

### Efficiency
- **Single SSH Call**: All metrics collected in one command per machine
- **Parallel Verification**: Checks multiple machines concurrently
- **Fast Discovery**: ~1-2 seconds per machine for performance checks

### Machine Specifications (TP Infrastructure)

Typical configurations found:
- **High-end**: 64 cores, 128GB RAM (tp-1a201, tp-1a203)
- **Mid-range**: 32 cores, 64GB RAM (tp-2a216, tp-3a308)
- **Low-end**: 8-16 cores, 16-32GB RAM (various labs)

### Session Penalty Calculation

The quadratic penalty (`sessions²`) ensures:
- 0 sessions = 0 penalty
- 1 session = 10 points penalty
- 2 sessions = 40 points penalty
- 3 sessions = 90 points penalty

This strongly discourages heavily-loaded machines while allowing minor usage on powerful hardware.

## Comparison: Old vs New System

### Before (Session-Only)
```
Priority:
1. Machines with 0 sessions (any specs)
2. Machines with 1+ sessions (any specs)

Result: Might select weak machine with 0 sessions over powerful machine with 1 session
```

### After (Performance-Based)
```
Priority: Unified score considering:
1. CPU cores (40%)
2. RAM capacity (40%)
3. Active sessions (20%)

Result: Intelligent tradeoffs - powerful machines with light load preferred over weak idle machines
```

## Configuration

The scoring weights can be adjusted in `mapreduce/deployment/worker_discovery.py`:

```python
def _calculate_machine_score(self, machine):
    cpu_score = 100 / max(machine['cpu_cores'], 1)
    ram_score = 100 / max(machine['ram_gb'], 1)
    session_score = machine['sessions'] * machine['sessions'] * 10
    
    # Adjust these weights based on your workload
    return (cpu_score * 0.4) + (ram_score * 0.4) + (session_score * 0.2)
```

**Tuning Guidelines**:
- **CPU-intensive jobs**: Increase CPU weight to 0.5-0.6
- **Memory-intensive jobs**: Increase RAM weight to 0.5-0.6
- **Avoid disruption**: Increase session weight to 0.3-0.4
- **Light jobs**: All weights equal (0.33 each) for pure availability priority

## Troubleshooting

### Discovery Shows No Machines

Check SSH connectivity:
```bash
ssh tp-1a201-31.enst.fr "echo test"
```

### Slow Discovery

- Normal: ~1-2 seconds per machine for SSH + metrics
- Slow network or timeouts can increase to 5-10 seconds
- Use `-n` to limit concurrent checks

### Unexpected Machine Selection

View detailed metrics:
```bash
python mapreduce_cli.py discover -n 20  # Shows scores and specs
```

## Related Documentation

- [**WORKER_AUTO_DISCOVERY.md**](WORKER_AUTO_DISCOVERY.md) - Dynamic discovery system overview
- [**PYTHON_CLI.md**](PYTHON_CLI.md) - CLI commands and usage
- [**REMOTE_DEPLOYMENT.md**](REMOTE_DEPLOYMENT.md) - Remote cluster deployment
