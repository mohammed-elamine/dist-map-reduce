# Port Registry

## Purpose

Service discovery system for worker-scheduler communication in distributed environments.

## How It Works

**Registration:**
```python
# Worker starts and registers
worker_info = {
    "hostname": "tp-1a201-02.enst.fr",
    "port": 5050,
    "pid": 12345,
    "registered_at": "2025-11-19T10:30:00"
}
registry.register("tp-1a201-02.enst.fr:5050", worker_info)
```

**Discovery:**
```python
# Scheduler discovers workers
workers = registry.list_workers()
# → [("tp-1a201-02.enst.fr", 5050), ...]
```

## Storage

**File:** `logs/port_registry/worker_ports.json` (on NFS)

```json
{
  "tp-1a201-02.enst.fr:5050": {
    "hostname": "tp-1a201-02.enst.fr",
    "port": 5050,
    "pid": 12345,
    "registered_at": "2025-11-19T10:30:00.123456"
  }
}
```

## Features

**Auto-Port Binding**
- Workers use `--auto-port` to bind to available port
- Tries ports 5050-5099
- Registers chosen port in registry

**Hostname Matching**
- Handles localhost, FQDN, short names, IPs
- Automatic normalization
- Cross-machine compatibility

**Cleanup**
- Dead workers removed on scheduler start
- Stale entries cleaned periodically
- Manual cleanup: scheduler sends CLEANUP command

**File Locking**
- Prevents concurrent write conflicts
- Safe for NFS environments
- Retry logic on lock contention

## Usage

**Worker:**
```bash
python -m mapreduce.worker --auto-port
```

**Scheduler:**
```bash
# Automatically discovers workers from registry
python -m mapreduce.scheduler config.json
```

**CLI:**
```bash
# Check worker status
python mapreduce_cli.py status -n 10
```

## Troubleshooting

**Workers not discovered:**
- Check NFS mount: `ls logs/port_registry/worker_ports.json`
- Verify workers running: `ps aux | grep worker`
- Check registry file permissions

**Port conflicts:**
- Use `--auto-port` instead of fixed ports
- Increase port range if needed (5050-5099)

**Stale entries:**
- Scheduler auto-cleans on start
- Manual: delete `worker_ports.json` and restart workers

## See Also

- [Architecture](ARCHITECTURE.md) - System overview
- [Remote Deployment](REMOTE_DEPLOYMENT.md) - Cluster setup
- [Hostname Resolution](HOSTNAME_RESOLUTION.md) - Name matching details
