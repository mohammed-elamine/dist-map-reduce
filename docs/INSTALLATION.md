# Installation & Setup Guide

## Quick Install

### 1. Clone the Repository
```bash
git clone <repository-url>
cd dist-map-reduce
```

### 2. Create Virtual Environment (Recommended)
```bash
# Create virtual environment
python3 -m venv venv

# Activate it
source venv/bin/activate  # On macOS/Linux
# OR
venv\Scripts\activate     # On Windows
```

### 3. Install Dependencies (Required)
```bash
# Install required packages
pip install -r requirements.txt

# This installs:
# - requests (dynamic worker discovery)
# - tqdm (progress tracking)
# - numpy (experiment analysis)
# - matplotlib (visualization)
```

### 4. Install as Package (Optional)
```bash
# Install in development mode
pip install -e .

# Now you can run:
mapreduce --help
```

### 5. Verify Installation
```bash
# Verify dependencies
python -c "import requests, tqdm, numpy, matplotlib; print('✓ Dependencies installed')"

# Test CLI
python mapreduce_cli.py --help

# Test imports
python -c "from mapreduce.scheduler import MapReduceScheduler; print('✓ Installation successful')"
```

## Configuration

### Local Development

For local testing, no configuration needed. Just run:
```bash
python -m mapreduce.scheduler configs/job_config.json
```

### Remote Deployment

1. **Edit `deployment_config.json`:**
```json
{
  "nfs_root": "/path/to/your/nfs/mount",
  "paths": {
    "deployment_dir": "/path/to/nfs/deployment",
    "logs_dir": "/path/to/nfs/logs",
    "experiments_dir": "/path/to/nfs/experiments"
  },
  "ssh_settings": {
    "user": "your-username",
    "ssh_opts": "-o StrictHostKeyChecking=accept-new"
  },
  "worker_pools": {
    "test": {
      "description": "Test pool",
      "workers": ["worker1.example.com", "worker2.example.com"]
    }
  }
}
```

2. **Set up SSH keys:**
```bash
# Generate SSH key if you don't have one
ssh-keygen -t rsa -b 4096

# Copy to all worker machines
ssh-copy-id user@worker1.example.com
ssh-copy-id user@worker2.example.com
```

3. **Test SSH access:**
```bash
ssh user@worker1.example.com "echo 'SSH working'"
```

4. **Test deployment:**
```bash
python mapreduce_cli.py pools
python mapreduce_cli.py deploy
```

## Directory Structure

The framework expects this structure:
```
dist-map-reduce/
├── mapreduce/         # Core package (required)
├── jobs/              # Your job modules (required)
├── configs/           # Job configs (required)
├── data/              # Input data (auto-created)
├── logs/              # Logs (auto-created)
├── outputs/           # Results (auto-created)
├── experiments/       # Checkpoints (auto-created)
└── deployment_config.json  # For remote execution
```

## First Job

### 1. Create a Job Module
Create `jobs/my_job.py`:
```python
def mapper(key, value):
    """Process one line of input."""
    for word in value.split():
        yield (word.lower(), 1)

def reducer(key, values):
    """Aggregate counts for one key."""
    yield (key, sum(values))
```

### 2. Create Job Config
Create `configs/my_job_config.json`:
```json
{
  "job_name": "MyJob",
  "job_module": "jobs/my_job.py",
  "mapper_function": "mapper",
  "reducer_function": "reducer",
  "input_dir": "data/input",
  "output_dir": "outputs/my_job",
  "num_threads": 2,
  "workers": [
    {"host": "localhost", "port": 5050},
    {"host": "localhost", "port": 5051}
  ]
}
```

### 3. Prepare Data
```bash
mkdir -p data/input
echo "hello world" > data/input/test.txt
```

### 4. Run Locally
```bash
# Terminal 1 - Start workers
python -m mapreduce.worker --port 5050 &
python -m mapreduce.worker --port 5051 &

# Terminal 2 - Run scheduler
python -m mapreduce.scheduler configs/my_job_config.json "My first job"
```

### 5. Check Results
```bash
cat outputs/my_job/part-*
```

## Running Tests

```bash
# Run all tests
python -m pytest tests/

# Run specific test
python -m pytest tests/test_checkpoint.py

# Run with coverage
python -m pytest tests/ --cov=mapreduce
```

## Troubleshooting

### Workers won't start
```bash
# Check if port is in use
lsof -i :5050

# Kill existing process
pkill -f "mapreduce.worker"
```

### SSH connection fails
```bash
# Test SSH manually
ssh -v user@worker.example.com

# Check SSH config
cat ~/.ssh/config
```

### Import errors
```bash
# Ensure you're in the right directory
cd dist-map-reduce

# Check Python path
python -c "import sys; print('\n'.join(sys.path))"

# Try adding to PYTHONPATH
export PYTHONPATH="${PYTHONPATH}:$(pwd)"
```

### NFS mount issues
```bash
# Check if NFS is mounted
df -h | grep nfs

# Test write access
touch /path/to/nfs/test_file
```

## Next Steps

- Read [README.md](../README.md) for overview
- Read [QUICKSTART.md](QUICKSTART.md) for quick commands
- Read [WRITING_JOBS.md](WRITING_JOBS.md) for job development
- Read [PYTHON_CLI.md](PYTHON_CLI.md) for CLI reference
- Read [REMOTE_DEPLOYMENT.md](REMOTE_DEPLOYMENT.md) for cluster deployment
- Check [jobs/](../jobs/) for example jobs
- Explore [tests/](../tests/) for test examples
