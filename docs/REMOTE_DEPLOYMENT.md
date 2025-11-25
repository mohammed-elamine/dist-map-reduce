# Remote Deployment

## Overview

Deploy and run MapReduce jobs on TP Telecom Paris cluster automatically.

## Quick Start

```bash
# Run job with 10 workers (auto-discovered machines)
python mapreduce_cli.py run -n 10 configs/job_config.json

# Specify machines manually
python mapreduce_cli.py run -n 5 --hosts tp-1a201-01,tp-1a201-02,tp-1a201-03 configs/job_config.json

# Check worker status
python mapreduce_cli.py status -n 10
```

## How It Works

**1. Code Deployment**
- Code copied to NFS: `/cal/exterieurs/melamine-25/map-reduce/`
- Uses rsync over SSH
- Only changed files transferred

**2. Worker Launch**
- SSH to each machine
- Launch worker: `python -m mapreduce.worker --auto-port`
- Workers register in port registry

**3. Job Execution**
- Scheduler discovers workers from port registry
- Distributes work via TCP
- Results saved to NFS output directory

**4. Cleanup**
- Stop workers via SSH
- Clean port registry
- Archive results

## Configuration

**Deployment Config** (`deployment_config.json`):
```json
{
  "nfs_base_path": "/cal/exterieurs/melamine-25/map-reduce",
  "scheduler_logs": "logs/scheduler_logs",
  "worker_logs": "logs/worker_logs",
  "port_registry_file": "logs/port_registry/worker_ports.json",
  "worker_discovery": {
    "mode": "dynamic",
    "performance_filter": {
      "min_cpu_score": 2000,
      "min_freq_ghz": 2.0
    }
  }
}
```

**Job Config** (`configs/job_config.json`):
```json
{
  "job_name": "WordCount",
  "job_module": "jobs.wordcount_job",
  "input_files": ["/cal/commoncrawl/CC-MAIN-20240906094551-20240906124551-00000.warc.wet"],
  "output_dir": "outputs/wordcount",
  "num_reducers": 4,
  "is_remote": true
}
```

## Worker Discovery

**Dynamic Mode** (default):
- Scrapes TP machines list from website
- Filters by CPU performance
- Selects N best available machines

**Manual Mode**:
- Specify machines in `deployment_config.json`
- Or via `--hosts` CLI flag

## Troubleshooting

**Workers not starting:**
```bash
# Check SSH access
ssh tp-1a201-01.enst.fr "echo hello"

# Check NFS mount
ssh tp-1a201-01.enst.fr "ls /cal/exterieurs/melamine-25"

# Check port registry
cat /cal/exterieurs/melamine-25/map-reduce/logs/port_registry/worker_ports.json
```

**Job fails:**
```bash
# Check scheduler logs
cat logs/scheduler_logs/scheduler_*.log

# Check worker logs
cat logs/worker_logs/worker_*.log

# Verify input files exist
ls /cal/commoncrawl/CC-MAIN-*.warc.wet
```

**Port conflicts:**
- Workers use auto-port binding (5050-5099)
- Port registry prevents conflicts
- Clean stale entries: `rm worker_ports.json`

## SSH Setup

**Generate SSH key** (if needed):
```bash
ssh-keygen -t rsa -b 4096
```

**Add to authorized_keys on NFS:**
```bash
cat ~/.ssh/id_rsa.pub >> /cal/homes/melamine/.ssh/authorized_keys
chmod 600 /cal/homes/melamine/.ssh/authorized_keys
```

**Test passwordless SSH:**
```bash
ssh tp-1a201-01.enst.fr "hostname"
# Should not ask for password
```

## Performance Tips

- Use **dynamic discovery** with performance filter
- Increase **num_reducers** for better parallelism
- Enable **combiner** to reduce shuffle data
- Use **more workers** for large datasets

## See Also

- [Installation](INSTALLATION.md) - Initial setup
- [Worker Discovery](WORKER_AUTO_DISCOVERY.md) - Discovery details
- [Architecture](ARCHITECTURE.md) - System design
- [Port Registry](PORT_REGISTRY.md) - Service discovery
