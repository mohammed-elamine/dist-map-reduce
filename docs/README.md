# DistMapReduce Documentation

Production-ready distributed MapReduce framework with automatic worker discovery and experiment tracking.

---

## 🚀 Getting Started

**New users start here:**

1. [Installation](INSTALLATION.md) - Setup and dependencies
2. [Quickstart](QUICKSTART.md) - First job in 5 minutes
3. [Writing Jobs](WRITING_JOBS.md) - Create custom MapReduce jobs

---

## 📖 Core Documentation

### Essential Guides

| Document | Description |
|----------|-------------|
| [Installation](INSTALLATION.md) | Setup instructions |
| [Quickstart](QUICKSTART.md) | Common commands and examples |
| [Writing Jobs](WRITING_JOBS.md) | Create mapper/reducer functions |
| [Python CLI](PYTHON_CLI.md) | Complete CLI reference |
| [Log Management](LOG_MANAGEMENT.md) | View and manage logs |

### System Architecture

| Document | Description |
|----------|-------------|
| [Architecture](ARCHITECTURE.md) | System components and workflow |
| [Partitioning](PARTITIONING.md) | Data distribution (files + keys) |
| [Port Registry](PORT_REGISTRY.md) | Worker discovery mechanism |
| [Checkpoint System](CHECKPOINT_SYSTEM.md) | Experiment tracking |

### Deployment

| Document | Description |
|----------|-------------|
| [Remote Deployment](REMOTE_DEPLOYMENT.md) | Deploy to TP cluster |
| [Worker Discovery](WORKER_AUTO_DISCOVERY.md) | Automatic machine selection |
| [Performance Discovery](PERFORMANCE_BASED_DISCOVERY.md) | CPU-based filtering |

### Advanced Topics

| Document | Description |
|----------|-------------|
| [Job Specification](JOB_MODULE_SPECIFICATION.md) | Technical job interface |
| [Technical Report](TECHNICAL_REPORT.md) | Complete system documentation |

---

## 🎯 Quick Reference

### Run Local Job
```bash
python -m mapreduce.worker --auto-port &  # Start workers
python -m mapreduce.worker --auto-port &
python -m mapreduce.scheduler configs/job_config.json
```

### Run Remote Job
```bash
python mapreduce_cli.py run -n 10 configs/job_config.json
```

### Create Custom Job
```python
# jobs/my_job.py
def mapper(key, value):
    yield (out_key, out_value)

def reducer(key, values):
    yield (final_key, final_value)
```

### Analyze Experiments
```bash
python experiments/analysis/analyze_experiments.py
```

### Manage Logs
```bash
python mapreduce_logs.py list              # List experiments
python mapreduce_logs.py status <exp_id>   # View details
python mapreduce_logs.py clean old 7       # Clean old logs
```

---

## 📂 Document Index

**Getting Started** (5 docs):
- INSTALLATION.md - Setup guide
- QUICKSTART.md - Common commands
- WRITING_JOBS.md - Create custom jobs
- LOG_MANAGEMENT.md - View and manage logs
- PYTHON_CLI.md - CLI reference

**Core System** (4 docs):
- ARCHITECTURE.md - System design
- PARTITIONING.md - Data distribution
- PORT_REGISTRY.md - Service discovery  
- CHECKPOINT_SYSTEM.md - Experiment tracking

**Deployment** (3 docs):
- REMOTE_DEPLOYMENT.md - Cluster deployment
- WORKER_AUTO_DISCOVERY.md - Auto machine selection
- PERFORMANCE_BASED_DISCOVERY.md - CPU-based filtering

**Advanced** (2 docs):
- JOB_MODULE_SPECIFICATION.md - Job interface
- TECHNICAL_REPORT.md - Complete system docs
├── TECHNICAL_REPORT.md                # Complete report
└── archive/                           # Old verbose versions
```

---

## 🔍 Find What You Need

**I want to...**

- **Run my first job** → [Installation](INSTALLATION.md) + [Quickstart](QUICKSTART.md)
- **Write custom jobs** → [Writing Jobs](WRITING_JOBS.md)
- **Deploy to cluster** → [Remote Deployment](REMOTE_DEPLOYMENT.md)
- **Understand architecture** → [Architecture](ARCHITECTURE.md)
- **Track experiments** → [Checkpoint System](CHECKPOINT_SYSTEM.md)
- **Optimize performance** → [Partitioning](PARTITIONING.md) + [Performance Discovery](PERFORMANCE_BASED_DISCOVERY.md)
- **Debug issues** → Check scheduler/worker logs in `logs/`

---

**[← Back to Main README](../README.md)**
