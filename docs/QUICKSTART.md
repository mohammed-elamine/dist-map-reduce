# MapReduce Quick Reference

## Installation

```bash
# Clone and setup
git clone <repo-url>
cd map-reduce-many

# Create virtual environment
python3 -m venv venv
source venv/bin/activate

# Install dependencies
pip install -r requirements.txt

# Verify
python mapreduce_cli.py --help
```

## Common Commands

### Remote Execution (Dynamic Discovery)

```bash
# Discover available machines
python mapreduce_cli.py discover
python mapreduce_cli.py discover -n 10

# Launch workers dynamically
python mapreduce_cli.py launch -n 10

# Run complete job
python mapreduce_cli.py run -n 10 configs/job_config.json

# Stop workers
python mapreduce_cli.py stop -n 10
```

### Remote Execution (Predefined Pool)

```bash
# View available pools
python mapreduce_cli.py pools

# Run complete workflow
python mapreduce_cli.py run -p medium configs/job_config.json

# Deploy code only
python mapreduce_cli.py deploy

# Launch workers
python mapreduce_cli.py launch -p test

# Check status
python mapreduce_cli.py status -p test

# Stop workers
python mapreduce_cli.py stop -p test
```

### Local Execution

```bash
# Start workers with auto-port selection (recommended)
python -m mapreduce.worker --auto-port &
python -m mapreduce.worker --auto-port &
python -m mapreduce.worker --auto-port &

# Or manually specify ports
python -m mapreduce.worker --port 5051 &
python -m mapreduce.worker --port 5052 &
python -m mapreduce.worker --port 5053 &

# Run job (use config with "port": "auto" for automatic selection)
python -m mapreduce.scheduler configs/job_config_auto_port.json "Test run"

# Kill workers
pkill -f "mapreduce.worker"
```

### Experiment Management

```bash
# List all experiments
python -m mapreduce.checkpoint list

# Show experiment details
python -m mapreduce.checkpoint show <checkpoint_id>

# Verify experiment integrity
python -m mapreduce.checkpoint verify <checkpoint_id>

# Restore experiment
python -m mapreduce.checkpoint restore <checkpoint_id>

# Rerun restored experiment
python -m mapreduce.scheduler restored_config_<checkpoint_id>.json
```

### Testing

```bash
# Run all tests
python -m pytest tests/

# Run specific test
python tests/test_checkpoint.py
python tests/test_partitioning.py
python tests/test_file_partitioning.py
python tests/test_output_templates.py
```

## Configuration

### Job Config (`configs/job_config.json`)

```json
{
  "job_name": "WordCount",
  "job_module": "jobs/wordcount_job.py",
  "mapper_function": "mapper",
  "reducer_function": "reducer",
  "combiner_function": "combiner",
  "input_dir": "data/input",
  "output_dir": "outputs/{{job_name}}_{{timestamp}}",
  "num_threads": 3,
  "workers": [
    {"host": "localhost", "port": "auto"},
    {"host": "localhost", "port": "auto"}
  ]
}
```

**Auto-Port Selection**: Use `"port": "auto"` to automatically select available ports.

### Deployment Config (`deployment_config.json`)

```json
{
  "nfs_base_path": "/tmp_user/sdia/melamine-25",
  "remote_project_dir": "map-reduce-many",
  "ssh_user": "melamine-25",
  "worker_pools": {
    "test": ["tp-1a201-01.enst.fr:5050"],
    "medium": ["tp-1a201-01.enst.fr:5050", "..."]
  }
}
```

## File Structure

```
map-reduce-many/
├── mapreduce/           # Core package
│   ├── scheduler.py     # Job coordinator
│   ├── worker.py        # Worker process
│   ├── checkpoint.py    # Experiment management
│   └── deployment/      # Remote deployment
├── jobs/                # User job modules
├── configs/             # Job configs
├── tests/               # Test suite
├── docs/                # Documentation
└── scripts/             # Utility scripts
```

## Writing Custom Jobs

Create `jobs/my_job.py`:

```python
def mapper(key, value):
    """Process one input line."""
    # Your logic here
    yield (out_key, out_value)

def reducer(key, values):
    """Aggregate values for a key."""
    # Your logic here
    yield (final_key, final_value)

def combiner(key, values):
    """Optional: Pre-aggregate on map side."""
    yield (out_key, out_value)
```

Create `configs/my_job_config.json`:

```json
{
  "job_name": "MyJob",
  "job_module": "jobs/my_job.py",
  "mapper_function": "mapper",
  "reducer_function": "reducer",
  "input_dir": "data/input",
  "output_dir": "outputs/{{job_name}}_{{timestamp}}",
  "servers": [...]
}
```

Run your job:

```bash
python mapreduce_cli.py run -n 10 configs/my_job_config.json
```

## Template Variables

Available in `output_dir`:

- `{{job_name}}` - Job name from config
- `{{timestamp}}` - Current timestamp (YYYYMMDDHHmmss)
- `{{date}}` - Current date (YYYYMMDD)
- `{{time}}` - Current time (HHmmss)
- `{{config_file}}` - Config filename without extension
- `{{input_dir}}` - Input directory basename

Example:
```json
"output_dir": "outputs/{{job_name}}_{{date}}_run"
```

## Troubleshooting

### Workers not connecting
```bash
# Check workers are running
python mapreduce_cli.py status -p test

# Check logs
tail -f logs/worker_logs/worker_*.log
```

### Port already in use
```bash
# Find and kill process
lsof -ti:5051 | xargs kill -9

# Or use different port
python -m mapreduce.worker --port 5055
```

### Module import errors
```bash
# Ensure in project root
cd /path/to/map-reduce-many

# Activate virtual environment
source venv/bin/activate

# Check Python path
python -c "import sys; print(sys.path)"
```

### Checkpoint not found
```bash
# List all checkpoints
python -m mapreduce.checkpoint list

# Verify checkpoint exists
ls -la experiments/
```

## Performance Tips

1. **Use combiners** to reduce shuffle data
2. **Increase threads** (`num_threads`) for I/O-heavy jobs
3. **Use templates** for organized outputs
4. **Enable checkpointing** for reproducibility
5. **Monitor load** with status commands

## Documentation

- [INSTALLATION.md](docs/INSTALLATION.md) - Setup guide
- [PYTHON_CLI.md](docs/PYTHON_CLI.md) - Complete CLI reference
- [MODULAR_JOB_FRAMEWORK.md](docs/MODULAR_JOB_FRAMEWORK.md) - Writing custom jobs
- [CHECKPOINT_SYSTEM.md](docs/CHECKPOINT_SYSTEM.md) - Experiment management
- [LOAD_BALANCING_SUMMARY.md](docs/LOAD_BALANCING_SUMMARY.md) - Performance optimization

## Getting Help

```bash
# Main CLI help
python mapreduce_cli.py --help

# Subcommand help
python mapreduce_cli.py run --help
python mapreduce_cli.py discover --help

# Module help
python -m mapreduce.scheduler --help
python -m mapreduce.worker --help
python -m mapreduce.checkpoint --help
```
