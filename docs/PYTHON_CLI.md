# MapReduce CLI Reference

## Commands

### Run Complete Workflow

```bash
# Run job with N workers
python mapreduce_cli.py run -n 10 configs/job.json

# Or use predefined pool
python mapreduce_cli.py run -p medium configs/job.json
```

### Deploy Code

```bash
python mapreduce_cli.py deploy
```

### Launch Workers

```bash
# Launch N workers (auto-selects machines)
python mapreduce_cli.py launch -n 10

# Launch specific pool
python mapreduce_cli.py launch -p test
```

### Stop Workers

```bash
python mapreduce_cli.py stop -n 10
# Or
python mapreduce_cli.py stop -p all
```

### Check Status

```bash
python mapreduce_cli.py status -n 10
```

## Command Reference

### `run` - Complete Workflow

```bash
python mapreduce_cli.py run [OPTIONS] JOB_CONFIG
```

Options:
- `-n, --num-workers N` - Number of workers
- `-p, --pool POOL` - Worker pool name
- `--hosts HOST1,HOST2` - Specific hosts
- `--skip-deploy` - Skip deployment
- `--skip-launch` - Skip worker launch
- `--keep-workers` - Keep workers after job

### `deploy` - Deploy Code

```bash
python mapreduce_cli.py deploy
```

Copies code to NFS directory.

### `launch` - Start Workers

```bash
python mapreduce_cli.py launch -n N
```

Options:
- `-n, --num-workers N` - Number of workers
- `-p, --pool POOL` - Worker pool name
- `--hosts HOST1,HOST2` - Specific hosts

### `stop` - Stop Workers

```bash
python mapreduce_cli.py stop -n N
```

Options:
- `-n, --num-workers N` - Number of workers
- `-p, --pool POOL` - Worker pool name

### `status` - Check Workers

```bash
python mapreduce_cli.py status -n N
```

Shows which workers are running.

## Configuration

Edit `deployment_config.json`:

```json
{
  "nfs_base_path": "/cal/exterieurs/user/map-reduce",
  "worker_discovery": {
    "mode": "dynamic",
    "performance_filter": {
      "min_cpu_score": 2000
    }
  }
}
```

## Examples

```bash
# Quick test (2 workers)
python mapreduce_cli.py run -n 2 configs/job.json

# Production (20 workers)
python mapreduce_cli.py run -n 20 configs/job.json

# Specific machines
python mapreduce_cli.py run --hosts tp-1a201-01,tp-1a201-02 configs/job.json

# Keep workers for multiple jobs
python mapreduce_cli.py run -n 10 configs/job1.json --keep-workers
python mapreduce_cli.py run -n 10 configs/job2.json --skip-deploy --skip-launch --keep-workers
python mapreduce_cli.py stop -n 10
```

## Troubleshooting

**Workers not starting:**
```bash
# Check SSH access
ssh tp-1a201-01.enst.fr "echo hello"

# Check NFS mount
ls /cal/exterieurs/user/map-reduce
```

**Port registry empty:**
```bash
# Check registry file
cat logs/port_registry/worker_ports.json
```

## See Also

- [Remote Deployment](REMOTE_DEPLOYMENT.md) - Deployment details
- [Quickstart](QUICKSTART.md) - Quick examples
