# Writing MapReduce Jobs

## Job Structure

A MapReduce job is a Python module with three functions:

```python
# jobs/my_job.py

def mapper(key, value):
    """
    Process one input record.
    
    Args:
        key: line number (int)
        value: line content (str)
    
    Yields:
        (out_key, out_value) tuples
    """
    # Your logic here
    yield (out_key, out_value)

def reducer(key, values):
    """
    Aggregate values for one key.
    
    Args:
        key: intermediate key
        values: list of values for this key
    
    Yields:
        (final_key, final_value) tuples
    """
    # Your logic here
    yield (final_key, final_value)

def combiner(key, values):
    """
    Optional: local aggregation before shuffle.
    Same signature as reducer.
    """
    # Optimization logic (must be associative)
    yield (key, combined_value)
```

## Example: WordCount

```python
# jobs/wordcount_job.py

def mapper(key, value):
    """Emit (word, 1) for each word in line."""
    for word in value.split():
        word = word.strip().lower()
        if word:
            yield (word, 1)

def reducer(key, values):
    """Sum counts for each word."""
    total = sum(values)
    yield (key, total)

def combiner(key, values):
    """Local aggregation: sum counts on mapper side."""
    return reducer(key, values)  # Same logic
```

## Configuration

```json
{
  "job_name": "WordCount",
  "job_module": "jobs.wordcount_job",
  "input_files": ["/path/to/*.txt"],
  "output_dir": "outputs/wordcount",
  "num_reducers": 4,
  "is_remote": true
}
```

## More Examples

### Log Analysis

```python
# jobs/log_analysis_job.py

def mapper(key, value):
    """Parse log lines, emit (status_code, 1)."""
    parts = value.split()
    if len(parts) > 8:
        status_code = parts[8]
        yield (status_code, 1)

def reducer(key, values):
    """Count occurrences of each status code."""
    yield (key, sum(values))
```

### URL Domain Extraction

```python
# jobs/url_domain_job.py
from urllib.parse import urlparse

def mapper(key, value):
    """Extract domain from each URL."""
    try:
        domain = urlparse(value.strip()).netloc
        if domain:
            yield (domain, 1)
    except:
        pass

def reducer(key, values):
    """Count URLs per domain."""
    yield (key, sum(values))
```

## Best Practices

**Mapper:**
- Keep it simple and fast (called for every input line)
- Yield multiple (k,v) pairs if needed
- Handle errors gracefully (skip bad records)

**Reducer:**
- Must handle lists of values, not single values
- Be careful with memory (values can be large)
- Output format should match requirements

**Combiner:**
- Only use if operation is associative: `f(a, b) = f(f(a), b)`
- Good for: sum, count, max, min
- NOT for: average (non-associative)

## Testing Locally

```bash
# Start 2 local workers
python -m mapreduce.worker --auto-port &
python -m mapreduce.worker --auto-port &

# Run job
python -m mapreduce.scheduler configs/my_job_config.json

# Check results
cat outputs/my_job/part-*
```

## See Also

- [Job Specification](JOB_MODULE_SPECIFICATION.md) - Technical interface details
- [Quickstart](QUICKSTART.md) - Running jobs
- [Architecture](ARCHITECTURE.md) - System overview
