# Data Partitioning

## Overview

DistMapReduce uses two types of partitioning:

1. **File Partitioning** - Distribute input files to workers (MAP phase)
2. **Key Partitioning** - Distribute intermediate data to reducers (SHUFFLE phase)

## File Partitioning (Load Balancing)

**Algorithm:** Size-aware greedy assignment

```python
# Workers sorted by current load (ascending)
# Files sorted by size (descending)
for file in sorted_files:
    assign file to least_loaded_worker
    update worker load
```

**Example:**
```
Files: [100MB, 80MB, 60MB, 40MB]
Workers: [W1, W2]

Assignment:
W1: 100MB, 60MB = 160MB total
W2: 80MB, 40MB = 120MB total

Balance: ±16% (good!)
```

**Advantages:**
- Near-optimal load distribution
- Handles heterogeneous file sizes
- O(N log N) complexity
- No network overhead

## Key Partitioning (Shuffle)

**Algorithm:** Hash-based modulo partitioning

```python
partition_id = hash(key) % num_reducers
```

**Example:**
```
Keys: ["apple", "banana", "cherry"]
Reducers: 3

hash("apple") % 3 = 1 → Worker 1
hash("banana") % 3 = 0 → Worker 0
hash("cherry") % 3 = 2 → Worker 2
```

**Advantages:**
- Deterministic: same key → same reducer
- Uniform distribution (good hash function)
- No coordination needed
- Supports combiners (local aggregation)

## Shuffle Phase (Pull-Based)

Workers **pull** data from peers (not pushed by scheduler).

**Process:**
1. Each worker exposes HTTP endpoint: `/fetch/<partition_id>`
2. Scheduler assigns partitions to workers
3. Workers request their partitions from all other workers
4. Data grouped by key before reduce

**Example:**
```
Worker 0 needs partition 1:
  GET http://worker1:5050/fetch/1
  GET http://worker2:5051/fetch/1
  → Merge and group by key
  → Apply reducer
```

**Advantages:**
- Scheduler doesn't handle intermediate data
- Workers coordinate directly (parallel transfers)
- Network-efficient (only needed data transferred)

## Combiner Optimization

Optional local aggregation before shuffle:

```python
# Without combiner:
MAP: ("apple", 1), ("apple", 1) → send 2 pairs

# With combiner:
MAP: ("apple", 1), ("apple", 1) → combine → send ("apple", 2)
```

Reduces network traffic and shuffle time.

## Configuration

```json
{
  "num_reducers": 4,          // Key partitioning
  "enable_combiner": true     // Optional optimization
}
```

## Performance Tips

- **More reducers** = better parallelism (but more overhead)
- **Enable combiner** if reducer is associative (sum, count, max)
- **Balance file sizes** if possible (preprocessing)
- **Use more workers** for large datasets

## See Also

- [Architecture](ARCHITECTURE.md) - System overview
- [Writing Jobs](MODULAR_JOB_FRAMEWORK.md) - Implement mapper/reducer/combiner
