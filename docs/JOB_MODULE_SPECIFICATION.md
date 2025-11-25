# Job Module Specification

## Configuration

Job modules are specified in job config files (`configs/*.json`):

```json
{
  "job_module": "jobs/wordcount_job.py",
  "mapper_function": "mapper",
  "reducer_function": "reducer",
  "combiner_function": "combiner"
}
```

## Module Structure

```python
# jobs/my_job.py

def mapper(key: str, value: str):
    """Process input and emit key-value pairs."""
    for word in value.split():
        yield (word, 1)

def reducer(key: str, values: list):
    """Aggregate values for each key."""
    yield (key, sum(values))

def combiner(key: str, values: list):
    """Optional: Pre-aggregate before shuffle."""
    yield (key, sum(values))
```

## How It Works

1. **Job config** specifies module path
2. **Scheduler** reads config and sends module path to workers
3. **Workers** dynamically load the module using `importlib`
4. **Functions** (mapper/reducer/combiner) executed on data

## Running Jobs

```bash
# Different jobs, same workers
python mapreduce_cli.py run -n 10 configs/wordcount_config.json
python mapreduce_cli.py run -n 10 configs/log_analysis_config.json
python mapreduce_cli.py run -n 10 configs/custom_job.json
```

Each config specifies its own `job_module` - workers load dynamically.

## Key Points

- Job module specified in **job config**, not deployment config
- Workers load modules **dynamically at runtime**
- Same workers can run **different jobs**
- No redeployment needed when adding new jobs

## See Also

- [Writing Jobs](WRITING_JOBS.md) - Create custom jobs
- [Quickstart](QUICKSTART.md) - Running examples
