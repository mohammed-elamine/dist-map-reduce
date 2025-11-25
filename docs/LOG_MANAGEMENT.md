# Log Management CLI

Unified tool for viewing and managing MapReduce experiment logs (local and remote).

## Commands

### List Experiments

```bash
# List all experiments
python mapreduce_logs.py list
```

Shows: experiment ID, status, worker count, duration, start time.

### Show Experiment Status

```bash
# Detailed experiment info
python mapreduce_logs.py status <experiment_id>
```

Shows: job details, timing breakdown, worker info, errors.

### View Errors

```bash
# Show only errors for an experiment
python mapreduce_logs.py errors <experiment_id>
```

### View Logs

```bash
# Show experiment log
python mapreduce_logs.py show <experiment_id>

# Show last 50 lines
python mapreduce_logs.py show <experiment_id> --lines 50

# Show scheduler log
python mapreduce_logs.py show <experiment_id> --type scheduler
```

### List Worker Logs

```bash
# List all worker log files
python mapreduce_logs.py workers <experiment_id>
```

### Check Active Workers

```bash
# Show port registry (active workers)
python mapreduce_logs.py registry
```

Shows which workers are currently registered and their ports.

## Cleanup Commands

### Delete Specific Experiments

```bash
# Delete one or more experiments
python mapreduce_logs.py clean experiment <exp_id1> <exp_id2>

# Force delete without confirmation
python mapreduce_logs.py clean experiment <exp_id> --force
```

Deletes both logs and checkpoints.

### Delete Old Experiments

```bash
# Delete experiments older than N days
python mapreduce_logs.py clean old 7

# Force delete without confirmation
python mapreduce_logs.py clean old 7 --force
```

### Delete Failed Experiments

```bash
# Delete all failed experiments
python mapreduce_logs.py clean failed

# Force delete
python mapreduce_logs.py clean failed --force
```

### Delete All Experiments

```bash
# Delete ALL experiments (careful!)
python mapreduce_logs.py clean all-experiments

# Force delete
python mapreduce_logs.py clean all-experiments --force
```

### Clean Worker Logs

```bash
# Delete worker startup logs
python mapreduce_logs.py clean worker-logs

# Force delete
python mapreduce_logs.py clean worker-logs --force
```

## Remote Log Access

Access logs on remote machines via SSH:

```bash
# List remote experiments (auto-config from deployment_config.json)
python mapreduce_logs.py --remote tp-1a201-01 list

# Show remote experiment status
python mapreduce_logs.py --remote tp-1a201-01 status <exp_id>

# Clean old remote experiments
python mapreduce_logs.py --remote tp-1a201-01 clean old 7
```

### Manual Remote Configuration

```bash
# Specify remote directory and SSH user manually
python mapreduce_logs.py --remote tp-1a201-01 \
  --remote-dir /cal/exterieurs/user/map-reduce/logs \
  --ssh-user username \
  list
```

## Options

**Global:**
- `--log-dir DIR` - Local log directory (default: `logs`)
- `--remote HOST` - Remote SSH host
- `--remote-dir DIR` - Remote log directory (auto-detected)
- `--ssh-user USER` - SSH username (auto-detected)
- `--deployment-config FILE` - Deployment config file (default: `deployment_config.json`)

**Show command:**
- `--type {summary,scheduler}` - Log type (default: summary)
- `--lines N` - Show last N lines

**Clean commands:**
- `--force, -f` - Skip confirmation prompts

## Examples

```bash
# Check recent experiments
python mapreduce_logs.py list

# View specific experiment details
python mapreduce_logs.py status WordCount_20251120_150703

# Check for errors
python mapreduce_logs.py errors WordCount_20251120_150703

# View last 100 lines of scheduler log
python mapreduce_logs.py show WordCount_20251120_150703 --type scheduler --lines 100

# Clean up experiments older than 30 days
python mapreduce_logs.py clean old 30

# Delete failed experiments
python mapreduce_logs.py clean failed

# Check active workers
python mapreduce_logs.py registry

# Remote log management
python mapreduce_logs.py --remote tp-1a201-01 list
python mapreduce_logs.py --remote tp-1a201-01 clean old 7
```

## Workflow Integration

```bash
# After running jobs, check results
python mapreduce_cli.py run -n 10 configs/job.json
python mapreduce_logs.py list

# View experiment details
python mapreduce_logs.py status <latest_experiment_id>

# Clean up after experiments
python mapreduce_logs.py clean old 7
python mapreduce_logs.py clean failed
```

## See Also

- [Python CLI](PYTHON_CLI.md) - Main CLI commands
- [Checkpoint System](CHECKPOINT_SYSTEM.md) - Experiment tracking
- [Remote Deployment](REMOTE_DEPLOYMENT.md) - Remote execution
