# DistMapReduce

A production-ready distributed MapReduce framework with dynamic worker discovery, automatic experiment checkpointing, and intelligent load balancing.

📄 **Technical Reports**: [Full Report](docs/TECHNICAL_REPORT.md) | [Compact Version](docs/TECHNICAL_REPORT_COMPACT.md)

## 📁 Project Structure

```
dist-map-reduce/
├── mapreduce/                 # Core MapReduce package
│   ├── scheduler.py           # Job coordinator
│   ├── worker.py              # Worker process
│   ├── checkpoint.py          # Experiment management
│   └── deployment/            # Remote deployment system
│       ├── config.py          # Configuration management
│       ├── deployer.py        # NFS deployment
│       ├── worker_manager.py  # SSH worker control
│       ├── worker_discovery.py # Dynamic worker discovery
│       └── orchestrator.py    # Workflow orchestration
├── jobs/                      # MapReduce job modules
├── configs/                   # Job configurations
├── tests/                     # Test suite
├── docs/                      # Documentation (including technical reports)
├── scripts/                   # Utility scripts (cluster, logs, testing)
├── experiments/               # Experiment results and analysis
│   ├── amdahl/                # Amdahl's Law experiments
│   └── analysis/              # Experiment analysis tools
├── mapreduce_cli.py           # Main CLI entry point
└── deployment_config.json     # Deployment settings
```

## 🔧 Quick Setup

```bash
# Create virtual environment (recommended)
python3 -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies (for dynamic worker discovery)
pip install -r requirements.txt

# Verify installation
python mapreduce_cli.py --help
```

📖 See [INSTALLATION.md](docs/INSTALLATION.md) for detailed setup instructions.

## 🎯 Getting Started - Complete Guide

### Step 1: Configure Your Environment

#### Update `deployment_config.json` (Required for Remote Execution)

**Before running any remote jobs or experiments, update these paths:**

```json
{
  "nfs_root": "/cal/exterieurs/<YOUR_USERNAME>/map-reduce",
  
  "paths": {
    "deployment_dir": "/cal/exterieurs/<YOUR_USERNAME>/map-reduce/deployment",
    "logs_dir": "/cal/exterieurs/<YOUR_USERNAME>/map-reduce/logs",
    "experiments_dir": "/cal/exterieurs/<YOUR_USERNAME>/map-reduce/experiments"
  },
  
  "local_workspace": "<ABSOLUTE_PATH_TO_THIS_PROJECT>",
  
  "ssh_settings": {
    "user": "<YOUR_USERNAME>",
    "ssh_opts": "-o StrictHostKeyChecking=accept-new -o ConnectTimeout=10"
  }
}
```

**Replace:**
- `<YOUR_USERNAME>` → Your actual username (e.g., `melamine-25`)
- `<ABSOLUTE_PATH_TO_THIS_PROJECT>` → Full path to your local project directory

#### Update Job Configuration Files (e.g., `configs/job_config.json`)

**Update these paths in your job configs:**

```json
{
  "job_module": "/cal/exterieurs/<YOUR_USERNAME>/map-reduce/jobs/wordcount_job.py",
  "input_dir": "/cal/exterieurs/<YOUR_USERNAME>/map-reduce/data/test_input",
  "output_dir": "/cal/exterieurs/<YOUR_USERNAME>/map-reduce/outputs/${job_name}/${timestamp:%Y%m%d_%H%M%S}"
}
```

**Important Notes:**
- Use `"workers"` (not `"servers"`) in job configuration
- Use `"port": "auto"` for automatic port selection
- Output directory supports templates: `${job_name}`, `${timestamp:%Y%m%d_%H%M%S}`

### Step 2: Run Your First Job

#### Option A: Local Execution (Testing)

```bash
# 1. Start local workers
python -m mapreduce.worker --port 5051 &
python -m mapreduce.worker --port 5052 &
python -m mapreduce.worker --port 5053 &

# 2. Run job with local config
python -m mapreduce.scheduler configs/job_config_local.json "My first job"

# 3. Check results
ls outputs/
```

#### Option B: Remote Execution (Production)

```bash
# One-command execution with dynamic discovery
python mapreduce_cli.py run -n 10 configs/job_config.json

# Or step-by-step:
python mapreduce_cli.py deploy              # Deploy code to NFS
python mapreduce_cli.py launch -n 10        # Launch 10 workers
python mapreduce_cli.py status              # Check workers
# Job runs automatically
python mapreduce_cli.py stop                # Stop workers when done
```

### Step 3: Run Scalability Experiments

**Test how your system scales with different worker counts using Amdahl's Law experiments.**

```bash
# Quick test (1, 2, 5 workers)
python experiments/amdahl/amdahl_experiment.py --quick

# Full progressive test (1, 2, 3, 5, 10 workers)
python experiments/amdahl/amdahl_experiment.py --progressive

# Custom worker counts
python experiments/amdahl/amdahl_experiment.py --workers 1 2 4 8 16
```

**What happens during an experiment:**
1. ✅ Validates your configuration files
2. 🚀 Deploys code to NFS (if needed)
3. 🔄 For each worker count:
   - Launches N workers on remote machines
   - Runs your MapReduce job
   - Collects execution time
   - Stops workers
4. 📊 Generates analysis:
   - Speedup calculations
   - Efficiency metrics
   - Parallel fraction (P) estimation
   - Plots (if matplotlib available)
   - Text report
5. 💾 Saves everything to `experiments/amdahl_experiments/<experiment_id>/`

**View experiment results:**
```bash
# List all experiments
python experiments/amdahl/amdahl_experiment.py --list

# Analyze specific experiment
python experiments/amdahl/amdahl_experiment.py --analyze experiments/amdahl_experiments/<id>

# Clean up old experiments
python experiments/amdahl/amdahl_experiment.py --clean <experiment_id>
python experiments/amdahl/amdahl_experiment.py --clean --all
```

### Step 4: Running Tests

```bash
# Run all tests
python -m pytest tests/

# Run by category
python tests/core/test_checkpoint.py          # Checkpointing tests
python tests/deployment/test_empty_pools_handling.py  # Deployment tests
python tests/test_partitioning.py              # Data distribution tests
```

**Test Structure:**
- `tests/core/` - 5 tests (checkpoint, port registry, shared registry, auto port, remote registry)
- `tests/deployment/` - 2 tests (empty pools, fault-tolerant launch)
- `tests/jobs/` - 1 test (multilang wordcount)
- `tests/` (root) - 4 tests (partitioning, file partitioning, hostname matching, output templates)

See [tests/README.md](tests/README.md) for complete test documentation.

### Step 5: Managing Logs and Experiments

```bash
# View all experiments
python mapreduce_logs.py list

# View specific experiment details
python mapreduce_logs.py status <experiment_id>

# View only errors
python mapreduce_logs.py errors <experiment_id>

# View log content
python mapreduce_logs.py show <experiment_id> --type scheduler --lines 100

# Clean old experiments (older than 7 days)
python mapreduce_logs.py clean old 7

# Clean failed experiments
python mapreduce_logs.py clean failed

# Clean all experiments (careful!)
python mapreduce_logs.py clean all-experiments --force
```

See [LOG_MANAGEMENT.md](docs/LOG_MANAGEMENT.md) for complete log management guide.

### Troubleshooting

**❌ "SSH connection failed"**
```bash
# Test SSH manually
ssh <your_username>@tp-1a201-01.enst.fr "echo 'Works'"

# Update deployment_config.json with correct username
```

**❌ "Port already in use"**
```bash
# Use automatic port selection in job config:
"port": "auto"

# Or use port registry:
python scripts/demo_port_registry.py
```

**❌ "Module not found"**
```bash
# Ensure virtual environment is active
source venv/bin/activate

# Reinstall dependencies
pip install -r requirements.txt
```

**❌ "NFS path not accessible"**
```bash
# Verify NFS mount
ls /cal/exterieurs/<your_username>/

# Update all paths in deployment_config.json to match your NFS structure
```

**❌ "Worker discovery finds no machines"**
```bash
# Use predefined pools instead
python mapreduce_cli.py launch -p test

# Or specify machines manually in deployment_configs/
```

### Quick Reference Commands

```bash
# Run job locally
python -m mapreduce.scheduler configs/job_config_local.json

# Run job remotely (full workflow)
python mapreduce_cli.py run -n 10 configs/job_config.json

# Run scalability experiment
python experiments/amdahl/amdahl_experiment.py --progressive

# List experiments
python experiments/amdahl/amdahl_experiment.py --list

# Manage logs
python mapreduce_logs.py list
python mapreduce_logs.py clean old 7

# Run tests
python tests/core/test_checkpoint.py
```

---

## 🚀 Quick Start

### Option 1: Remote Execution with Dynamic Worker Discovery (Recommended)

Automatically discover and use available machines from TP Telecom Paris:

```bash
# Discover available machines
python mapreduce_cli.py discover -n 10

# Launch 10 workers on available machines
python mapreduce_cli.py launch -n 10

# Run complete job (discover + deploy + execute)
python mapreduce_cli.py run -n 10 configs/job_config.json
```

### Option 2: Remote Execution with Predefined Pools

Use configured worker pools:

```bash
# Run complete workflow
python mapreduce_cli.py run -p medium configs/job_config.json

# Or control each step
python mapreduce_cli.py deploy
python mapreduce_cli.py launch -p test
python mapreduce_cli.py status -p test
python mapreduce_cli.py stop -p test
```

### Option 3: Local Execution

```bash
# Start workers (auto-assigns indexes and ports)
python -m mapreduce.worker --auto-port &
python -m mapreduce.worker --auto-port &

# Or explicitly specify indexes if needed
python -m mapreduce.worker --auto-port -i 0 &
python -m mapreduce.worker --auto-port -i 1 &

# Or specify ports manually
python -m mapreduce.worker --port 5051 &
python -m mapreduce.worker --port 5052 &

# Run job (config can use "port": "auto" for automatic selection)
python -m mapreduce.scheduler configs/job_config_auto_port.json "Test run"
```

📖 See [PYTHON_CLI.md](docs/PYTHON_CLI.md) for CLI and [LOG_MANAGEMENT.md](docs/LOG_MANAGEMENT.md) for log management.

## ✨ Key Features

- **🔍 Dynamic Worker Discovery**: Auto-discover available machines from TP Telecom Paris (596 machines) with performance-based selection (CPU, RAM, load)
- **📦 Experiment Checkpointing**: Complete reproducibility with automatic checkpoint creation
- **⚖️ Load Balancing**: Size-aware file distribution and MD5-based key partitioning
- **🚀 Remote Deployment**: One-command deployment to NFS clusters via SSH
- **🔧 Modular Jobs**: Write custom MapReduce jobs with simple Python functions
- **📊 Template Outputs**: Dynamic output paths with variables (timestamp, job name, etc.)
- **🔌 Auto-Port Selection**: Automatically find available ports with worker-scheduler coordination
- **📡 Port Registry**: Service discovery for seamless worker-scheduler communication
- **🧪 Test Coverage**: Comprehensive test suite for all components

## 📚 Documentation

**[Complete Documentation Index →](docs/README.md)**

### 🚀 Getting Started
- **[Installation Guide](docs/INSTALLATION.md)** - Setup and first job tutorial
- **[Quickstart Reference](docs/QUICKSTART.md)** - Command cheatsheet and examples
- **[Python CLI Guide](docs/PYTHON_CLI.md)** - Complete CLI documentation
- **[Log Management](docs/LOG_MANAGEMENT.md)** - View and manage experiment logs

### 📖 Essential Reading
- **[Architecture Overview](docs/ARCHITECTURE_AND_WORKFLOW.md)** - System design and workflow
- **[Project Structure](docs/STRUCTURE.md)** - Directory organization and modules
- **[Writing Custom Jobs](docs/MODULAR_JOB_FRAMEWORK.md)** - Job development guide

### ⚙️ Key Features
- **[Worker Discovery](docs/WORKER_AUTO_DISCOVERY.md)** - Dynamic machine discovery from 596 TP machines
- **[Load Balancing](docs/LOAD_BALANCING_SUMMARY.md)** - Intelligent file distribution
- **[Checkpoint System](docs/CHECKPOINT_SYSTEM.md)** - Complete experiment reproducibility
- **[Port Registry](docs/PORT_REGISTRY.md)** - Automatic worker-scheduler coordination
- **[Remote Deployment](docs/REMOTE_DEPLOYMENT.md)** - One-command cluster deployment

### 📂 Documentation by Use Case

**I want to run my first job:**
→ [Installation](docs/INSTALLATION.md) → [Quickstart](docs/QUICKSTART.md)

**I want to deploy to remote machines:**
→ [Remote Deployment](docs/REMOTE_DEPLOYMENT.md) → [CLI Guide](docs/PYTHON_CLI.md)

**I want to understand the architecture:**
→ [Architecture](docs/ARCHITECTURE_AND_WORKFLOW.md) → [Structure](docs/STRUCTURE.md)

**I want to write custom jobs:**
→ [Job Framework](docs/MODULAR_JOB_FRAMEWORK.md) → [Job Specification](docs/JOB_MODULE_SPECIFICATION.md)

**I want to run scalability experiments:**
→ [Amdahl Experiments](experiments/amdahl/README.md) - Scalability testing with automated analysis

**Browse all documentation:** **[docs/README.md](docs/README.md)** (Complete documentation index)

## 🧪 Testing

Organized test suite with 12 tests across 3 categories:

```bash
# Run specific test
python tests/core/test_checkpoint.py
python tests/test_partitioning.py

# Test categories: core/, deployment/, jobs/
```

See **[tests/README.md](tests/README.md)** for complete test documentation.

## 📊 Scalability Experiments

Run Amdahl's Law scalability experiments to analyze performance:

```bash
# Run progressive experiment (1, 2, 3, 5, 10 workers)
python experiments/amdahl/amdahl_experiment.py --progressive

# Quick test (1, 2, 5 workers)
python experiments/amdahl/amdahl_experiment.py --quick

# List all experiments
python experiments/amdahl/amdahl_experiment.py --list

# Analyze existing experiment
python experiments/amdahl/amdahl_experiment.py --analyze experiments/amdahl_experiments/<id>

# Delete old experiments
python experiments/amdahl/amdahl_experiment.py --clean <experiment_id>
python experiments/amdahl/amdahl_experiment.py --clean --all  # Delete all
```

**Demonstrated Results:**

![Amdahl's Law Scalability](docs/images/amdahl_analysis_plot.png)

Our experiments demonstrate **exceptional scalability** with **118.94× speedup** using 15 workers:
- **Superlinear speedup** (989% efficiency at 10 workers) due to distributed caching and parallel I/O
- **99.3% parallelizable** workload (only 0.7% sequential overhead)
- **Execution time**: 1414s → 11.89s (23.6 minutes → 12 seconds)
- **Sweet spot**: 15 workers for optimal performance on I/O-bound tasks

**Features:**
- 📈 Automatic speedup and efficiency calculations
- 📊 Generates plots (with matplotlib) and text reports
- 💾 Organizes all results in dedicated experiment directories
- 🔄 Resume support - continues from last completed test
- 🧹 Built-in cleanup commands for experiment management

See **[experiments/amdahl/README.md](experiments/amdahl/README.md)** for complete guide.

## 🧑‍💻 Writing Custom Jobs

Create a Python module with mapper and reducer functions:

```python
# jobs/my_job.py
def mapper(key, value):
    """Process one input line."""
    # Your map logic here
    yield (out_key, out_value)

def reducer(key, values):
    """Aggregate values for one key."""
    # Your reduce logic here
    yield (final_key, final_value)

def combiner(key, values):
    """Optional: Pre-aggregate during map phase."""
    yield (out_key, out_value)
```

Configure your job:

```json
{
  "job_name": "MyJob",
  "job_module": "jobs/my_job.py",
  "mapper_function": "mapper",
  "reducer_function": "reducer",
  "input_dir": "data/input",
  "output_dir": "outputs/{{job_name}}_{{timestamp}}",
  "num_threads": 3,
  "workers": [
    {"host": "localhost", "port": "auto"},
    {"host": "localhost", "port": "auto"},
    {"host": "localhost", "port": 5053}
  ]
}
```

**Note**: Use `"port": "auto"` for automatic port selection, or specify a port number.

📖 See example jobs: [`wordcount_job.py`](jobs/wordcount_job.py), [`log_analysis_job.py`](jobs/log_analysis_job.py)

### Single File Processing

Process a single large file with multiple workers:

```json
{
  "job_name": "ProcessLargeFile",
  "job_module": "jobs/my_job.py",
  "input_file": "data/large_log_file.txt",
  "workers": [
    {"host": "localhost", "port": 5051},
    {"host": "localhost", "port": 5052},
    {"host": "localhost", "port": 5053}
  ]
}
```

**Automatic file chunking**: When `files < workers`, the system automatically splits files into chunks to utilize all workers. Workers read specific byte ranges concurrently without conflicts.

**Important**: For small files that can't be split effectively:
- Only workers with assigned chunks participate in MAP phase
- All workers participate in REDUCE phase (needed for data aggregation)
- Workers with no MAP work don't need to be running until REDUCE phase

Example with 1 small file + 4 workers:
```log
MAP phase: Only Worker 0 processes the file (Workers 1-3 skipped)
REDUCE phase: All 4 workers participate (aggregate partitioned data)
```

📖 See [`job_config_single_file.json`](configs/job_config_single_file.json) for example configuration.

## 📊 Experiment Checkpointing

Every experiment is **automatically checkpointed** for reproducibility:

```bash
# List all experiments
python -m mapreduce.checkpoint list

# View experiment details
python -m mapreduce.checkpoint show WordCount_20251118_143022

# Verify integrity
python -m mapreduce.checkpoint verify WordCount_20251118_143022

# Restore and rerun
python -m mapreduce.checkpoint restore WordCount_20251118_143022
```

Each checkpoint contains config, code, metadata, and results.  
📖 See [CHECKPOINT_SYSTEM.md](docs/CHECKPOINT_SYSTEM.md) for details.

## 📝 License

Educational project developed at Telecom Paris for the Distributed Systems course.
