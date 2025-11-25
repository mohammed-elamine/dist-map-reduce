# Configuration Files

This directory contains job configuration files for MapReduce execution.

## Files

### Active Configurations

- **`job_config.json`** - Main remote job config with dynamic worker discovery
  - Used in README and documentation examples
  - Supports auto port selection
  - Use with: `python mapreduce_cli.py run -n 10 configs/job_config.json`

- **`job_config_local.json`** - Local testing configuration
  - For running jobs on localhost
  - Requires manually starting workers first
  - Use with: `python -m mapreduce.scheduler configs/job_config_local.json`

### Templates

- **`job_config.template.json`** - Template for creating new remote job configs
  - Copy and customize for your environment
  - Replace `<YOUR_USERNAME>` placeholders

- **`job_config_local.template.json`** - Template for local job configs
  - Copy and customize for local testing

## Quick Start

### Remote Execution

1. **Copy template to active config** (first time only):
   ```bash
   cp configs/job_config.template.json configs/job_config.json
   ```

2. **Update placeholders** in `job_config.json`:
   ```json
   {
     "job_module": "/cal/exterieurs/<YOUR_USERNAME>/map-reduce/jobs/wordcount_job.py",
     "input_dir": "/cal/exterieurs/<YOUR_USERNAME>/map-reduce/data/test_input",
     "output_dir": "/cal/exterieurs/<YOUR_USERNAME>/map-reduce/outputs/..."
   }
   ```

3. **Run job**:
   ```bash
   python mapreduce_cli.py run -n 10 configs/job_config.json
   ```

### Local Execution

1. **Start workers**:
   ```bash
   python -m mapreduce.worker --port 5051 &
   python -m mapreduce.worker --port 5052 &
   ```

2. **Run scheduler**:
   ```bash
   python -m mapreduce.scheduler configs/job_config_local.json
   ```

## Configuration Fields

### Required Fields

- **`job_name`** - Name of the job (used in output paths)
- **`job_module`** - Path to Python module containing mapper/reducer functions
- **`mapper_function`** - Name of mapper function in module
- **`reducer_function`** - Name of reducer function in module
- **`input_dir`** - Directory containing input files

### Optional Fields

- **`combiner_function`** - Name of combiner function (optional)
- **`input_files`** - Specific files (alternative to input_dir)
- **`output_dir`** - Output directory (default: outputs/${job_name}/${timestamp})
- **`num_threads`** - Number of threads per worker (default: 2)
- **`workers`** - List of workers (only if not using -n flag for auto-discovery)

### Remote vs Local

- **Remote** (`is_remote: true`):
  - Requires deployment_config.json
  - Uses absolute NFS paths
  - Supports dynamic worker discovery with `-n` flag
  - Workers launched automatically via SSH

- **Local** (`is_remote: false`):
  - Uses relative paths
  - Requires manually starting workers
  - No deployment needed
  - Good for testing

## Template Variables

Output paths support template variables:

- **`${job_name}`** - Replaced with job_name field
- **`${timestamp:%Y%m%d_%H%M%S}`** - Replaced with current timestamp

Example:
```json
{
  "output_dir": "/path/outputs/${job_name}/${timestamp:%Y%m%d_%H%M%S}"
}
```

Becomes: `/path/outputs/WordCount/20251122_133045`

## See Also

- [../deployment_config.json](../deployment_config.json) - Deployment configuration for remote execution
- [../docs/INSTALLATION.md](../docs/INSTALLATION.md) - Setup instructions
- [../docs/QUICKSTART.md](../docs/QUICKSTART.md) - Quick reference guide
