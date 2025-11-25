# Worker Auto-Discovery Feature

## Overview

The scheduler now supports **automatic worker discovery** from the port registry for remote deployments. This eliminates the need to specify workers in job configuration files when using deployment tools.

## When To Use

### ✅ Use Auto-Discovery (No Workers Field)

**For remote deployments with dynamic worker discovery:**
```bash
python mapreduce_cli.py run -n 10 configs/job_config_remote_auto.json
```

**Job config:**
```json
{
  "is_remote": true,
  "job_module": "jobs/wordcount_job.py",
  "input_dir": "/cal/exterieurs/user/data"
  // No workers field needed!
}
```

### 🔧 Use Explicit Workers

**For local experiments:**
```json
{
  "is_remote": false,
  "workers": [
    {"host": "localhost", "port": "auto"},
    {"host": "localhost", "port": "auto"}
  ]
}
```

**For manual remote setup (without deployment tools):**
```json
{
  "is_remote": true,
  "workers": [
    {"host": "tp-1a201-02.enst.fr", "port": "auto"},
    {"host": "tp-1a201-03.enst.fr", "port": "auto"}
  ]
}
```

## How It Works

### The Flow

```
1. Launch workers via deployment tools
   python mapreduce_cli.py run -n 10 configs/job.json
   
2. Orchestrator launches 10 workers on remote machines
   Each worker registers: hostname:port → port_registry
   
3. Orchestrator calls scheduler with job config
   Job config has: is_remote=true, workers field empty/missing
   
4. Scheduler detects auto-discovery mode
   Reads ALL workers from port_registry
   
5. Scheduler runs MapReduce with discovered workers
```

### Detection Logic

The scheduler enters auto-discovery mode when:
1. `workers` field is **empty array** `[]` OR **missing** from config
2. AND `is_remote: true`

Otherwise, it uses the explicit workers list (existing behavior).

## Configuration Examples

### Remote Auto-Discovery Config

```json
{
  "is_remote": true,
  "job_name": "MyRemoteJob",
  "job_module": "jobs/my_job.py",
  "mapper_function": "mapper",
  "reducer_function": "reducer",
  "input_dir": "/nfs/path/to/data",
  "num_threads": 4
}
```

**No workers field!** The scheduler will discover all registered workers.

### Local Explicit Config

```json
{
  "is_remote": false,
  "job_name": "MyLocalJob",
  "job_module": "jobs/my_job.py",
  "workers": [
    {"host": "localhost", "port": "auto"},
    {"host": "localhost", "port": "auto"}
  ],
  "input_dir": "data/local_input",
  "num_threads": 2
}
```

**Workers specified** because local workers aren't launched by deployment tools.

## Benefits

### 🎯 Separation of Concerns
- **Job config** = job logic (what to compute)
- **Deployment config** = infrastructure (where to compute)

### 🔄 Flexibility
- Same job config works with 2 workers or 100 workers
- No need to edit job config when scaling
- Deploy once, run many times with different cluster sizes

### 📝 Simpler Configs
```json
// Before: Must specify workers
{
  "is_remote": true,
  "job_module": "jobs/wordcount.py",
  "workers": [
    {"host": "tp-1a201-02.enst.fr", "port": "auto"},
    {"host": "tp-1a201-03.enst.fr", "port": "auto"},
    {"host": "tp-1a201-04.enst.fr", "port": "auto"},
    // ... must match deployment exactly
  ]
}

// After: Auto-discover
{
  "is_remote": true,
  "job_module": "jobs/wordcount.py"
}
```

## Usage Examples

### Basic Remote Execution

```bash
# Deploy code
python mapreduce_cli.py deploy

# Launch 10 workers dynamically
python mapreduce_cli.py launch -n 10

# Run job (auto-discovers the 10 workers)
python -m mapreduce.scheduler configs/job_config_remote_auto.json
```

### Complete Workflow (One Command)

```bash
# Deploy, launch, run, cleanup - all in one
python mapreduce_cli.py run -n 10 configs/job_config_remote_auto.json
```

### With Predefined Pool

```bash
# Use predefined pool from deployment config
python mapreduce_cli.py run -p medium configs/job_config_remote_auto.json
```

## Troubleshooting

### Error: "Port registry is empty"

**Cause:** Scheduler started before workers were launched.

**Solution:** Ensure workers are running:
```bash
# Check port registry
cat logs/port_registry/worker_ports.json

# Or for remote
cat /cal/exterieurs/user/map-reduce/logs/port_registry/worker_ports.json
```

### Error: "Worker auto-discovery failed"

**Cause:** No workers registered in port registry.

**Solution:**
1. Launch workers first: `python mapreduce_cli.py launch -n 5`
2. Or use complete workflow: `python mapreduce_cli.py run -n 5 config.json`

### Using Explicit Workers By Mistake

If you specify workers in a remote config, auto-discovery won't activate:

```json
{
  "is_remote": true,
  "workers": [...]  // ← This disables auto-discovery
}
```

Remove the workers field or set to empty array: `"workers": []`

## Backward Compatibility

✅ **Fully backward compatible!**

Existing configs with explicit workers continue to work exactly as before. The auto-discovery feature only activates when:
- Workers field is empty/missing
- AND is_remote is true

## Implementation Details

### Scheduler Code

```python
# Detection (scheduler.__init__)
if (not workers_config or len(workers_config) == 0) and self.is_remote:
    self.auto_discovery_mode = True
else:
    self.auto_discovery_mode = False
    # Use explicit workers

# Discovery (scheduler.run())
if self.auto_discovery_mode:
    self._discover_all_workers()  # Read from port registry
```

### Port Registry Method

```python
def _discover_all_workers(self) -> bool:
    all_registered = self.port_registry.get_all_workers()
    
    for worker_id, info in all_registered.items():
        hostname = info['hostname']
        port = info['port']
        self.workers.append((hostname, port))
    
    return True
```

## Migration Guide

### Converting Existing Remote Configs

**Old style:**
```json
{
  "is_remote": true,
  "job_module": "jobs/my_job.py",
  "workers": [
    {"host": "machine1.example.com", "port": "auto"},
    {"host": "machine2.example.com", "port": "auto"}
  ],
  "input_dir": "/nfs/data"
}
```

**New style (recommended for remote):**
```json
{
  "is_remote": true,
  "job_module": "jobs/my_job.py",
  "input_dir": "/nfs/data"
}
```

Simply remove the `workers` field!

## See Also

- [Port Registry Documentation](PORT_REGISTRY.md)
- [Job Module Specification](JOB_MODULE_SPECIFICATION.md)
- [Deployment Configuration Guide](../deployment_configs/README.md)
