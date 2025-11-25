# Checkpoint System

## Purpose

Saves complete experiment state for reproducibility and analysis.

## What's Saved

Each checkpoint captures:
- Job configuration (JSON)
- Job code (mapper/reducer/combiner)
- Execution results (timing, worker info)
- Metadata (workers used, input files, versions)

## Checkpoint Structure

```
experiments/WordCount_Remote_20251119_123456/
├── config.json           # Job configuration
├── job_module.py         # Job code snapshot
├── run_results.json      # Execution results
├── metadata.json         # System metadata
└── README.md             # Human-readable summary
```

## Results Format

`run_results.json`:
```json
{
  "job_name": "WordCount",
  "execution_time": 45.2,
  "num_workers": 10,
  "num_reducers": 4,
  "input_files": ["/path/to/input/*.txt"],
  "output_dir": "outputs/wordcount_20251119_123456",
  "workers": ["tp-1a201-02:5050", "tp-1a201-03:5050"],
  "phase_times": {
    "map": 12.3,
    "shuffle": 8.1,
    "reduce": 24.8
  },
  "status": "success"
}
```

## Automatic Checkpointing

Enabled by default for remote jobs:

```json
{
  "is_remote": true,
  "checkpoint_enabled": true  // Automatic
}
```

## Analysis

Use `analyze_experiments.py` to analyze checkpoints:

```bash
# Analyze all experiments
python experiments/analysis/analyze_experiments.py

# Results: timing analysis, Amdahl's law plots, speedup metrics
```

## CLI Commands

```bash
# List checkpoints
python -m mapreduce.checkpoint list

# Show specific checkpoint
python -m mapreduce.checkpoint show <experiment_id>

# Rerun from checkpoint
python -m mapreduce.checkpoint rerun <experiment_id>
```

## Use Cases

**Performance Analysis**
- Compare execution times across worker counts
- Identify bottlenecks (map vs shuffle vs reduce)
- Calculate speedup and efficiency

**Reproducibility**
- Re-run exact same job
- Verify results
- Debug issues

**Experimentation**
- A/B test different implementations
- Parameter tuning
- Scalability testing

## Configuration

**Custom experiment directory:**
```json
{
  "_experiment_config": {
    "experiment_dir": "experiments/my_analysis/{{experiment_id}}"
  }
}
```

**Disable checkpointing:**
```json
{
  "checkpoint_enabled": false
}
```

## See Also

- [Architecture](ARCHITECTURE.md) - System overview
- [Amdahl Experiments](../experiments/amdahl/README.md) - Scalability analysis
- [Experiment Analysis](../experiments/analysis/README.md) - Analysis tools
