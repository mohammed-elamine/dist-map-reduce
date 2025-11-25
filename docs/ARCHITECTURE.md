# Architecture Overview

## System Components

```
User (CLI) → Orchestrator → Scheduler + Workers → Results
                ↓
         WorkerManager (SSH deployment)
                ↓
         Port Registry (service discovery)
```

### Core Components

**1. Scheduler** (`scheduler.py`)
- Coordinates MapReduce phases (MAP → SHUFFLE → REDUCE)
- Distributes input files to workers
- Handles worker failures and retries
- Collects final results

**2. Worker** (`worker.py`)
- Executes map/reduce/combiner functions
- Auto-binds to available port
- Registers in shared port registry
- Stores intermediate results
- Serves shuffle data via HTTP

**3. Port Registry** (`port_registry.py`)
- JSON file on NFS: `logs/port_registry/worker_ports.json`
- Workers register: `{hostname, port, pid, timestamp}`
- Scheduler discovers workers automatically
- File-based locking prevents conflicts

**4. Orchestrator** (`orchestrator.py`)
- Deploys code to NFS via SSH/rsync
- Launches workers on remote machines
- Starts scheduler with job config
- Monitors execution and cleanup

## Execution Workflow

### Phase 1: Deployment
```bash
python mapreduce_cli.py run -n 10 config.json
```
1. Discover available machines (dynamic or configured)
2. Deploy code to NFS via rsync
3. Launch N workers via SSH (auto-port binding)
4. Workers register in port registry

### Phase 2: MAP
1. Scheduler reads port registry → discovers workers
2. Distributes input files (load-balanced by size)
3. Workers load job module and execute mapper
4. Intermediate results: `{partition_id: [(k,v), ...]}`

### Phase 3: SHUFFLE
1. Workers expose HTTP endpoint `/fetch/<partition>`
2. Scheduler assigns partitions to workers (hash-based)
3. Workers pull data from peers
4. Group by key: `{key: [v1, v2, ...]}`

### Phase 4: REDUCE
1. Workers execute reducer on grouped data
2. Apply optional combiner
3. Write results to output directory
4. Notify scheduler of completion

### Phase 5: Cleanup
1. Collect results from all workers
2. Merge outputs if needed
3. Stop workers, clean port registry
4. Save checkpoint (config + results + metadata)

## Data Flow

```
Input Files (NFS)
    ↓
[MAP] Worker 1: file_1.txt → [(k1,v1), (k2,v2)]
[MAP] Worker 2: file_2.txt → [(k1,v3), (k3,v4)]
    ↓
[SHUFFLE] Partition by hash(key) % N
    ↓
Worker 1: {k1: [v1,v3]} ← Pull from peers
Worker 2: {k2: [v2], k3: [v4]}
    ↓
[REDUCE] Apply reducer function
    ↓
Output Files (NFS)
```

## Key Features

**Load Balancing**
- Files distributed by size (greedy algorithm)
- Workers get equal workload

**Fault Tolerance**
- Worker failures detected via TCP timeout
- Tasks reassigned to healthy workers
- Port registry cleaned of dead workers

**Checkpointing**
- Saves: config, job code, results, metadata
- Enables reproducibility and analysis
- Structure: `experiments/{job_name}_{timestamp}/`

**Flexible Deployment**
- Local: manual worker launch
- Remote: automatic SSH deployment
- Dynamic worker discovery from TP machines

## Directory Structure

```
dist-map-reduce/
├── mapreduce/
│   ├── scheduler.py       # Job coordinator
│   ├── worker.py          # Task executor
│   ├── port_registry.py   # Service discovery
│   ├── checkpoint.py      # Experiment management
│   └── deployment/        # Remote deployment
├── jobs/                  # MapReduce jobs (mapper/reducer)
├── configs/               # Job configurations
└── experiments/           # Checkpoint results
```

## Configuration

**Job Config** (`configs/job_config.json`):
```json
{
  "job_name": "WordCount",
  "job_module": "jobs.wordcount_job",
  "input_files": ["/path/to/input/*.txt"],
  "output_dir": "/path/to/output",
  "num_reducers": 4,
  "is_remote": true
}
```

**Deployment Config** (`deployment_config.json`):
```json
{
  "nfs_base_path": "/cal/exterieurs/user/map-reduce",
  "scheduler_logs": "logs/scheduler_logs",
  "worker_logs": "logs/worker_logs",
  "port_registry_file": "logs/port_registry/worker_ports.json"
}
```

## See Also

- [Installation](INSTALLATION.md) - Setup instructions
- [Quickstart](QUICKSTART.md) - Basic usage
- [Writing Jobs](MODULAR_JOB_FRAMEWORK.md) - Custom jobs
- [Remote Deployment](REMOTE_DEPLOYMENT.md) - Cluster deployment
